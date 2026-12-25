use super::{Frontend, RequestChannel, forward_until, ram};
use crate::bytestream::{FRAME, ReadRange, timed, transfer, upload, validate_read};
use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse, byte_stream_client::ByteStreamClient, byte_stream_server::ByteStream,
};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};

pub(super) struct Upload {
    pub(super) bytes: Vec<u8>,
    pub(super) _transfer: OwnedSemaphorePermit,
}

// A response can finish before HTTP/2 accepts the request body. Only the
// handler owns the upload between polls. Bound queued bodies independently.
pub(super) fn frames(
    mut name: String,
    upload: &Arc<Upload>,
) -> impl Iterator<Item = WriteRequest> + use<> {
    let len = upload.bytes.len();
    let source = Arc::downgrade(upload);
    (0..len.max(1)).step_by(FRAME).map_while(move |start| {
        let upload = source.upgrade()?;
        let end = (start + FRAME).min(len);
        Some(WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: start as i64,
            finish_write: end == len,
            data: upload.bytes[start..end].to_vec(),
        })
    })
}

struct Relay {
    input: Streaming<ReadResponse>,
    remaining: u64,
}

impl Stream for Relay {
    type Item = Result<ReadResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.input).poll_next(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                let len = frame.data.len() as u64;
                if len == 0 || len > self.remaining {
                    return Poll::Ready(Some(Err(Status::data_loss("invalid owner frame"))));
                }
                self.remaining -= len;
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(None) if self.remaining != 0 => {
                Poll::Ready(Some(Err(Status::data_loss("short owner read"))))
            }
            other => other,
        }
    }
}

impl Frontend {
    async fn read_frames(
        &self,
        request: ReadRequest,
        range: &ReadRange,
        deadline: Instant,
    ) -> Result<BoxStream<ReadResponse>, Status> {
        if let Some(cache) = &self.ram {
            if let Some(bytes) = cache.get(range) {
                return Ok(ram::frames(bytes, range));
            }
            if cache.can_fill(range) {
                let bytes = if cache.coalesces() {
                    let frontend = self.clone();
                    let fill_cache = cache.clone();
                    cache
                        .coalesce(range, deadline, move |range| async move {
                            fill_cache
                                .fill(frontend.owner_read(request, deadline), &range, deadline)
                                .await
                        })
                        .await?
                } else {
                    cache
                        .fill(self.owner_read(request, deadline), range, deadline)
                        .await?
                };
                return Ok(ram::frames(bytes, range));
            }
        }
        Ok(Box::pin(Relay {
            input: self.owner_read(request, deadline).await?,
            remaining: range.end - range.start,
        }))
    }

    async fn owner_read(
        &self,
        request: ReadRequest,
        deadline: Instant,
    ) -> Result<Streaming<ReadResponse>, Status> {
        // The owner can finish its reply before accepting this ReadRequest.
        // Keep queued request bytes independent of the response transfer slot.
        let channel = self.request_channel(&self.read_bodies, "owner read queue full")?;
        let mut client = ByteStreamClient::new(channel).max_decoding_message_size(FRAME + 16);
        let open =
            async { super::completion::body(client.read(request).await?).map(Response::new) };
        Ok(forward_until(open, deadline).await?.into_inner())
    }
}

pub(super) async fn owner_write_status(
    channel: RequestChannel,
    request: QueryWriteStatusRequest,
) -> Result<Response<QueryWriteStatusResponse>, Status> {
    super::completion::unary(
        channel,
        request,
        "/google.bytestream.ByteStream/QueryWriteStatus",
        tonic_prost::ProstCodec::<QueryWriteStatusRequest, QueryWriteStatusResponse>::default(),
        128,
        // A refusal before any reply can be genuine. After an observation,
        // any failure contradicts that observation and cannot be omitted.
        |_| Status::data_loss("invalid owner upload status completion"),
    )
    .await
    .map(Response::new)
}

#[tonic::async_trait]
impl ByteStream for Frontend {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let r = request.into_inner();
        let range = validate_read(&r)?;
        let permit = transfer(&self.transfers, &self.transfer_waiters).await?;
        let deadline = Instant::now() + self.upstream_timeout;
        let stream = self.read_frames(r, &range, deadline).await?;
        Ok(Response::new(timed(stream, permit, deadline)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let permit = transfer(&self.transfers, &self.transfer_waiters).await?;
        let slot = self
            .upload_bodies
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("owner upload queue full"))?;
        // A generated client stream cannot express decode errors. Validate
        // through clean EOF before forwarding a potentially committing frame.
        let (_, name, bytes) = upload(request.into_inner()).await?;
        let payload = Arc::new(Upload {
            bytes,
            _transfer: permit,
        });
        // Charge the body and every encoded DATA slice, including a final
        // frame that may outlive the source iterator.
        let channel = self.dispatch(slot)?;
        let body = tokio_stream::iter(frames(name, &payload));
        let response = self
            .forward(super::completion::write(channel, body))
            .await?;
        if response.get_ref().committed_size != payload.bytes.len() as i64 {
            return Err(Status::data_loss("unexpected owner acknowledgement"));
        }
        Ok(response)
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.forward(owner_write_status(
            self.unary_channel()?,
            request.into_inner(),
        ))
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn permit() -> OwnedSemaphorePermit {
        Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap()
    }

    #[test]
    fn queued_body_cannot_pin_or_resume_an_abandoned_upload() {
        let active = Arc::new(tokio::sync::Semaphore::new(1));
        for started in [false, true] {
            let payload = Arc::new(Upload {
                bytes: vec![0; FRAME + 1],
                _transfer: active.clone().try_acquire_owned().unwrap(),
            });
            let mut body = frames("name".into(), &payload);
            if started {
                assert!(!body.next().unwrap().finish_write);
            }
            drop(payload);
            assert_eq!(active.available_permits(), 1);
            assert!(body.next().is_none());
        }
    }

    #[tokio::test]
    async fn upload_slot_follows_encoded_bytes_after_source_drop() {
        use http_body_util::{BodyExt, Full};
        use prost::bytes::Bytes;
        let bodies = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::new(bodies.clone().try_acquire_owned().unwrap());
        let data = Bytes::from_static(b"last upload frame");
        let body = tonic::body::Body::new(Full::new(data));
        let mut outbound = crate::incoming::charge_body(body, permit);
        assert_eq!(bodies.available_permits(), 0);
        let frame = outbound
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let last = frame.slice(1..);
        drop(frame);
        drop(outbound);
        assert_eq!(bodies.available_permits(), 0);
        drop(last);
        assert_eq!(bodies.available_permits(), 1);
    }

    #[test]
    fn reframing_finishes_exactly_once_even_when_empty() {
        for len in [0, 1, 65536, 65537, 131072] {
            let data: Vec<_> = (0..len).map(|n| n as u8).collect();
            let mut offset = 0;
            let mut finished = false;
            let payload = Arc::new(Upload {
                bytes: data.clone(),
                _transfer: permit(),
            });
            for frame in frames("name".into(), &payload) {
                assert!(!finished);
                assert_eq!(frame.resource_name, if offset == 0 { "name" } else { "" });
                assert_eq!(frame.write_offset, offset as i64);
                assert!(frame.data.len() <= 65536);
                assert_eq!(frame.data, data[offset..offset + frame.data.len()]);
                offset += frame.data.len();
                finished = frame.finish_write;
            }
            assert!(finished);
            assert_eq!(offset, len);
        }
    }
}
