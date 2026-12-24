use super::{Frontend, forward};
use crate::bytestream::{transfer, upload, validate_read};
use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse, byte_stream_client::ByteStreamClient, byte_stream_server::ByteStream,
};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::OwnedSemaphorePermit, time::Sleep};
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};

const FRAME: usize = 65536;

fn frames(mut name: String, bytes: Vec<u8>) -> impl Iterator<Item = WriteRequest> {
    (0..bytes.len().max(1)).step_by(FRAME).map(move |start| {
        let end = (start + FRAME).min(bytes.len());
        WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: start as i64,
            finish_write: end == bytes.len(),
            data: bytes[start..end].to_vec(),
        }
    })
}

struct Relay {
    input: Streaming<ReadResponse>,
    remaining: u64,
    deadline: Pin<Box<Sleep>>,
    _permit: OwnedSemaphorePermit,
}

impl Stream for Relay {
    type Item = Result<ReadResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(Status::deadline_exceeded("owner read timed out"))));
        }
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

#[tonic::async_trait]
impl ByteStream for Frontend {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let r = request.into_inner();
        let (_, size) = validate_read(&r)?;
        let mut remaining = size - r.read_offset as u64;
        if r.read_limit > 0 {
            remaining = remaining.min(r.read_limit as u64);
        }
        let permit = transfer(&self.transfers, &self.transfer_waiters).await?;
        let deadline = Box::pin(tokio::time::sleep(Duration::from_secs(25)));
        let mut client =
            ByteStreamClient::new(self.channel.clone()).max_decoding_message_size(FRAME + 16);
        let input = forward(client.read(r)).await?.into_inner();
        Ok(Response::new(Box::pin(Relay {
            input,
            remaining,
            deadline,
            _permit: permit,
        })))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let permit = Arc::new(transfer(&self.transfers, &self.transfer_waiters).await?);
        // A generated client stream cannot express decode errors. Validate
        // through clean EOF before forwarding a potentially committing frame.
        let (_, name, bytes) = upload(request.into_inner()).await?;
        let size = bytes.len() as i64;
        // A queued transport body can outlive cancellation of this handler.
        let body_permit = permit.clone();
        let body = tokio_stream::iter(frames(name, bytes)).map(move |frame| {
            let _hold = &body_permit;
            frame
        });
        let mut client = ByteStreamClient::new(self.channel.clone());
        let response = forward(client.write(body)).await?;
        if response.get_ref().committed_size != size {
            return Err(Status::data_loss("unexpected owner acknowledgement"));
        }
        Ok(response)
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let _permit = self.unary_permit()?;
        let mut client = ByteStreamClient::new(self.channel.clone());
        forward(client.query_write_status(request.into_inner())).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reframing_finishes_exactly_once_even_when_empty() {
        for len in [0, 1, 65536, 65537, 131072] {
            let data: Vec<_> = (0..len).map(|n| n as u8).collect();
            let mut offset = 0;
            let mut finished = false;
            for frame in frames("name".into(), data.clone()) {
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
