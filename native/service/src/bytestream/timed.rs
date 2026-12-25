use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::{sync::OwnedSemaphorePermit, task::JoinHandle, time::Instant};
use tokio_stream::Stream;
use tonic::{Status, codegen::BoxStream};

struct Source<T> {
    frames: BoxStream<T>,
    _permit: Arc<OwnedSemaphorePermit>,
}

struct Timed<T> {
    input: Arc<Mutex<Option<Source<T>>>>,
    deadline: Instant,
    watchdog: JoinHandle<()>,
    done: bool,
}

// HTTP/2 send credit can run out indefinitely. Release the upstream body,
// payload and transfer permit even when the transport stops polling us.
pub(crate) fn timed<T: Send + 'static>(
    frames: BoxStream<T>,
    permit: impl Into<Arc<OwnedSemaphorePermit>>,
    deadline: Instant,
) -> BoxStream<T> {
    let input = Arc::new(Mutex::new(Some(Source {
        frames,
        _permit: permit.into(),
    })));
    let weak = Arc::downgrade(&input);
    let watchdog = tokio::spawn(async move {
        tokio::time::sleep_until(deadline).await;
        if let Some(input) = weak.upgrade() {
            let _expired = input.lock().unwrap().take();
        }
    });
    Box::pin(Timed {
        input,
        deadline,
        watchdog,
        done: false,
    })
}

impl<T> Drop for Timed<T> {
    fn drop(&mut self) {
        self.watchdog.abort();
    }
}

impl<T> Stream for Timed<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        // Poll the task to wake an outstanding read even if the source is silent.
        let expired = Pin::new(&mut self.watchdog).poll(cx).is_ready();
        let mut input = self.input.lock().unwrap();
        let result = match input.as_mut() {
            Some(source) if !expired && Instant::now() < self.deadline => {
                source.frames.as_mut().poll_next(cx)
            }
            _ => Poll::Ready(Some(Err(Status::deadline_exceeded("read timed out")))),
        };
        if matches!(result, Poll::Ready(None | Some(Err(_)))) {
            let inner = input.take();
            drop(input);
            drop(inner);
            self.done = true;
            self.watchdog.abort();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::google::bytestream::ReadResponse;
    use std::time::Duration;
    use tokio::{sync::Semaphore, time::timeout};
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn stalled_readers_release_payload_and_permits_without_another_poll() {
        let slots = Arc::new(Semaphore::new(4));
        let payload = Arc::new(());
        let weak = Arc::downgrade(&payload);
        let mut streams = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(1);
        for _ in 0..4 {
            let permit = slots.clone().try_acquire_owned().unwrap();
            let pin = payload.clone();
            let source = tokio_stream::iter(std::iter::repeat_with(move || {
                let _hold = &pin;
                Ok(ReadResponse {
                    data: b"prefix".as_slice().into(),
                })
            }));
            streams.push(timed(Box::pin(source), permit, deadline));
        }
        drop(payload);
        assert_eq!(
            &streams[0].next().await.unwrap().unwrap().data[..],
            b"prefix"
        );
        assert_eq!(slots.available_permits(), 0);

        // A consumer can stop polling after a prefix or even before the first frame.
        let mut pending = timed::<ReadResponse>(
            Box::pin(tokio_stream::pending()),
            Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            deadline,
        );
        // Semaphore recovery must not supply the wakeup for the silent stream.
        let silent = tokio::spawn(async move { pending.next().await });
        let (slots_result, wake) = timeout(Duration::from_secs(4), async {
            tokio::join!(slots.acquire_many(4), silent)
        })
        .await
        .expect("stalled readers pinned slots or failed to wake");
        let _permits = slots_result.unwrap();
        assert_eq!(
            wake.unwrap().unwrap().unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
        assert!(weak.upgrade().is_none());
        for mut stream in streams {
            assert_eq!(
                stream.next().await.unwrap().unwrap_err().code(),
                tonic::Code::DeadlineExceeded
            );
            assert!(stream.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn cancellation_releases_input_immediately_and_expired_reads_never_start() {
        let slots = Arc::new(Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let mut stream = timed::<ReadResponse>(
            Box::pin(tokio_stream::pending()),
            permit,
            Instant::now() + Duration::from_secs(60),
        );
        tokio::select! {
            biased;
            _ = stream.next() => panic!("pending input unexpectedly completed"),
            _ = std::future::ready(()) => {}
        }
        drop(stream);
        assert_eq!(slots.available_permits(), 1);

        let input = tokio_stream::once(Ok(ReadResponse::default()));
        let mut stream = timed(
            Box::pin(input),
            slots.clone().try_acquire_owned().unwrap(),
            Instant::now(),
        );
        assert_eq!(
            stream.next().await.unwrap().unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
        assert!(stream.next().await.is_none());
    }
}
