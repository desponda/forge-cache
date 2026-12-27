//! Measure filesystem writeback while one upload is paused before its tail.
//! The reported prefix counts bytes yielded by the client request stream.

use crate::{
    Result,
    block::Block,
    wire::google::bytestream::{WriteRequest, WriteResponse},
    workload::{self, Blob, Client, RPC_LIMIT},
};
use serde_json::{Value, json};
use std::{
    future::Future,
    iter::Peekable,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep_until},
};
use tokio_stream::Stream;
use tonic::{Response, Status};

const OBJECT_BYTES: usize = 128 << 20;
const PAUSE_OFFSET: i64 = 96 << 20;

struct Paused<I: Iterator> {
    frames: Peekable<I>,
    pause_offset: i64,
    yielded: usize,
    reached: Option<oneshot::Sender<usize>>,
    resume: Option<oneshot::Receiver<()>>,
    exhausted: Option<oneshot::Sender<usize>>,
}

fn pause<I: Iterator<Item = WriteRequest>>(
    frames: I,
    pause_offset: i64,
) -> (
    Paused<I>,
    oneshot::Receiver<usize>,
    oneshot::Sender<()>,
    oneshot::Receiver<usize>,
) {
    let (reached, prefix) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let (exhausted, end) = oneshot::channel();
    (
        Paused {
            frames: frames.peekable(),
            pause_offset,
            yielded: 0,
            reached: Some(reached),
            resume: Some(resume),
            exhausted: Some(exhausted),
        },
        prefix,
        release,
        end,
    )
}

impl<I: Iterator<Item = WriteRequest> + Unpin> Stream for Paused<I> {
    type Item = WriteRequest;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<WriteRequest>> {
        let this = self.get_mut();
        if this.exhausted.is_none() {
            return Poll::Ready(None);
        }
        let Some(frame) = this.frames.peek() else {
            let _ = this.exhausted.take().unwrap().send(this.yielded);
            return Poll::Ready(None);
        };
        if frame.write_offset >= this.pause_offset {
            if let Some(reached) = this.reached.take() {
                let _ = reached.send(this.yielded);
            }
            if let Some(resume) = &mut this.resume {
                match Pin::new(resume).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(())) => this.resume = None,
                    Poll::Ready(Err(_)) => {
                        this.exhausted = None;
                        return Poll::Ready(None);
                    }
                }
            }
        }
        let frame = this.frames.next().unwrap();
        this.yielded += frame.data.len();
        Poll::Ready(Some(frame))
    }
}

type Reply = std::result::Result<Response<WriteResponse>, Status>;

async fn while_paused<T>(
    write: Pin<&mut impl Future<Output = Reply>>,
    deadline: Instant,
    step: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        _ = sleep_until(deadline) => Err("paused upload exceeded its RPC deadline".into()),
        reply = write => {
            let committed = reply?.into_inner().committed_size;
            Err(format!("owner acknowledged {committed} bytes before the upload resumed").into())
        }
        result = step => result,
    }
}

pub(super) async fn upload(
    blob: &Blob,
    client: &mut Client,
    writeback: impl Future<Output = Result<u64>>,
    block: &Block,
) -> Result<Value> {
    if blob.size != OBJECT_BYTES {
        return Err("paused writeback requires the 128 MiB workload".into());
    }
    let deadline = Instant::now() + RPC_LIMIT;
    let (body, prefix, release, mut exhausted) = pause(blob.frames("pause"), PAUSE_OFFSET);
    let mut write = Box::pin(client.write(workload::request(body)));
    let prefix_yielded = while_paused(write.as_mut(), deadline, async {
        prefix
            .await
            .map_err(|_| "upload ended before the pause gate".into())
    })
    .await?;
    if !(PAUSE_OFFSET as usize..blob.size).contains(&prefix_yielded) {
        return Err("upload paused outside the expected prefix".into());
    }

    let before = block.capture()?;
    if Instant::now() >= deadline {
        return Err("paused upload timed out before syncfs".into());
    }
    let flush_ns = while_paused(write.as_mut(), deadline, writeback).await?;
    let writeback = block.finish(before)?;
    if Instant::now() >= deadline {
        return Err("paused upload timed out before release".into());
    }
    release
        .send(())
        .map_err(|_| "owner stopped consuming the paused upload")?;
    let committed = tokio::select! {
        biased;
        _ = sleep_until(deadline) => return Err("paused upload exceeded its RPC deadline".into()),
        reply = &mut write => reply?.into_inner().committed_size,
    };
    let yielded = exhausted
        .try_recv()
        .map_err(|_| "owner replied before upload EOF")?;
    if committed != blob.size as i64 || yielded != blob.size {
        return Err(format!(
            "wrong paused upload length, committed {committed}, yielded {yielded}"
        )
        .into());
    }
    Ok(json!({ "prefix_yielded": prefix_yielded, "sync_ns": flush_ns, "writeback": writeback }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use tokio_stream::StreamExt;

    fn frames() -> impl Iterator<Item = WriteRequest> {
        [(0, 3), (3, 2), (5, 3), (8, 1)]
            .into_iter()
            .map(|(write_offset, len)| WriteRequest {
                write_offset,
                data: vec![0; len],
                finish_write: write_offset == 8,
                ..Default::default()
            })
    }

    #[tokio::test]
    async fn gates_before_the_first_frame_at_or_above_the_offset_once() {
        for offset in [4, 5] {
            let (mut body, prefix, release, mut exhausted) = pause(frames(), offset);
            assert_eq!(body.next().await.unwrap().write_offset, 0);
            assert_eq!(body.next().await.unwrap().write_offset, 3);
            assert!(
                poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_next(cx)))
                    .await
                    .is_pending()
            );
            assert_eq!(prefix.await.unwrap(), 5);
            assert!(
                poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_next(cx)))
                    .await
                    .is_pending()
            );
            assert_eq!(
                exhausted.try_recv().unwrap_err(),
                oneshot::error::TryRecvError::Empty
            );

            release.send(()).unwrap();
            assert_eq!(body.next().await.unwrap().write_offset, 5);
            assert_eq!(body.next().await.unwrap().write_offset, 8);
            assert!(body.next().await.is_none());
            assert!(body.next().await.is_none());
            assert_eq!(exhausted.try_recv().unwrap(), 9);
        }
    }

    #[tokio::test]
    async fn an_early_acknowledgement_cannot_advance_the_monitor() {
        let reply = std::future::ready(Ok(Response::new(WriteResponse {
            committed_size: OBJECT_BYTES as i64,
        })));
        tokio::pin!(reply);
        let mut advanced = false;
        let error = while_paused(reply.as_mut(), Instant::now() + RPC_LIMIT, async {
            advanced = true;
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(!advanced);
        assert!(error.to_string().contains("before the upload resumed"));
    }

    #[tokio::test]
    async fn cancelled_gate_never_yields_tail_or_signals_complete_eof() {
        let (mut body, prefix, release, mut exhausted) = pause(frames(), 3);
        assert_eq!(body.next().await.unwrap().write_offset, 0);
        assert!(
            poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_next(cx)))
                .await
                .is_pending()
        );
        assert_eq!(prefix.await.unwrap(), 3);
        drop(release);
        assert!(body.next().await.is_none());
        assert!(body.next().await.is_none());
        assert_eq!(
            exhausted.try_recv().unwrap_err(),
            oneshot::error::TryRecvError::Closed
        );
    }
}
