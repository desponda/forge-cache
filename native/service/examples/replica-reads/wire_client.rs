use super::{
    Result, check, elapsed, remaining,
    wire::{
        build::bazel::remote::execution::v2::{
            self as api, content_addressable_storage_client::ContentAddressableStorageClient,
        },
        google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
    },
};
use sha2::{Digest as _, Sha256};
use std::{
    future::Future,
    net::SocketAddrV4,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub(super) const OK: i32 = Code::Ok as i32;
pub(super) const NOT_FOUND: i32 = Code::NotFound as i32;
pub(super) const CANCELLED: i32 = Code::Cancelled as i32;
pub(super) const EXHAUSTED: i32 = Code::ResourceExhausted as i32;
pub(super) const RPC: Duration = Duration::from_secs(8);
const MESSAGE: usize = 256 << 10;

pub(super) fn transient(code: i32) -> bool {
    code == Code::Unavailable as i32 || code == Code::DeadlineExceeded as i32
}

#[derive(Clone)]
pub(super) struct Blob {
    pub id: api::Digest,
    pub data: Arc<[u8]>,
}

impl Blob {
    pub(super) fn new(bytes: impl Into<Arc<[u8]>>) -> Self {
        let data = bytes.into();
        Self {
            id: api::Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: data.len() as i64,
            },
            data,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Outcome {
    pub code: i32,
    pub source: &'static str,
}

fn rpc_status(status: Status) -> Result<Outcome> {
    let code = status.code() as i32;
    if transient(code) || code == NOT_FOUND {
        Ok(Outcome {
            code,
            source: "rpc",
        })
    } else {
        Err(status.into())
    }
}

fn request<T>(message: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(limit);
    request
}

async fn timed_rpc<T>(
    limit: Duration,
    call: impl Future<Output = std::result::Result<T, Status>>,
) -> std::result::Result<T, Status> {
    timeout(limit, call)
        .await
        .map_err(|_| Status::deadline_exceeded("client RPC deadline"))?
}

#[derive(Clone)]
pub(super) struct Client(Channel);

impl Client {
    pub(super) fn new(address: SocketAddrV4) -> Result<Self> {
        check!(address.ip().is_loopback(), "only loopback gRPC is accepted");
        Ok(Self(
            Endpoint::from_shared(format!("http://{address}"))?.connect_lazy(),
        ))
    }

    fn cas(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.0.clone())
            .max_encoding_message_size(MESSAGE)
            .max_decoding_message_size(MESSAGE)
    }

    pub(super) async fn write(&self, items: &[Blob], until: Instant) -> Result<Vec<Outcome>> {
        let limit = RPC.min(remaining(until)?);
        let mut client = self.cas();
        let reply = timed_rpc(
            limit,
            client.batch_update_blobs(request(
                api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: items
                        .iter()
                        .map(|blob| api::batch_update_blobs_request::Request {
                            digest: Some(blob.id.clone()),
                            data: blob.data.to_vec(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
                limit,
            )),
        )
        .await;
        let reply = match reply {
            Ok(reply) => reply.into_inner(),
            Err(error) => return Ok(vec![rpc_status(error)?; items.len()]),
        };
        check!(
            reply.responses.len() == items.len(),
            "BatchUpdateBlobs response count changed"
        );
        reply
            .responses
            .into_iter()
            .zip(items)
            .map(|(response, blob)| {
                check!(
                    response.digest.as_ref() == Some(&blob.id),
                    "wrong BatchUpdateBlobs digest"
                );
                Ok(Outcome {
                    code: response.status.map_or(OK, |s| s.code),
                    source: "item",
                })
            })
            .collect()
    }

    pub(super) async fn read(
        &self,
        items: &[Blob],
        limit: Duration,
        until: Instant,
    ) -> Result<Vec<Outcome>> {
        let limit = RPC.min(limit).min(remaining(until)?);
        let mut client = self.cas();
        let reply = timed_rpc(
            limit,
            client.batch_read_blobs(request(
                api::BatchReadBlobsRequest {
                    digest_function: 1,
                    digests: items.iter().map(|item| item.id.clone()).collect(),
                    ..Default::default()
                },
                limit,
            )),
        )
        .await;
        let reply = match reply {
            Ok(reply) => reply.into_inner(),
            Err(error) => return Ok(vec![rpc_status(error)?; items.len()]),
        };
        check!(
            reply.responses.len() == items.len(),
            "BatchReadBlobs response count changed"
        );
        reply
            .responses
            .into_iter()
            .zip(items)
            .map(|(response, blob)| {
                check!(
                    response.digest.as_ref() == Some(&blob.id),
                    "wrong BatchReadBlobs digest"
                );
                check!(
                    response.compressor == 0,
                    "unexpected BatchReadBlobs compressor"
                );
                let code = response.status.map_or(OK, |s| s.code);
                let expected = if code == OK { &blob.data[..] } else { &[] };
                check!(
                    response.data == expected,
                    "wrong payload for BatchReadBlobs status {code}"
                );
                Ok(Outcome {
                    code,
                    source: "item",
                })
            })
            .collect()
    }

    pub(super) fn stream(&self, blob: &Blob, offset: usize, count: usize) -> Read {
        let (cancel, signal) = oneshot::channel();
        let blob = blob.clone();
        let mut stream = ByteStreamClient::new(self.0.clone()).max_decoding_message_size(MESSAGE);
        let start = Instant::now();
        let task = tokio::spawn(async move {
            let end = offset
                .checked_add(count)
                .filter(|&end| end <= blob.data.len())
                .ok_or("invalid fixture read range")?;
            let mut progress = ReadProgress::default();
            let mut response = None;
            let observed: Result<i32> = timeout(RPC, async {
                tokio::select! {
                    biased;
                    code = async {
                        let opened = stream.read(request(ReadRequest {
                            resource_name: format!("blobs/{}/{}", blob.id.hash, blob.id.size_bytes),
                            read_offset: offset as i64,
                            read_limit: count as i64,
                        }, RPC)).await;
                        let body = match opened {
                            Ok(opened) => response.insert(opened.into_inner()),
                            Err(status) => return Ok(status.code() as i32),
                        };
                        loop {
                            match body.message().await {
                                Ok(Some(frame)) => progress.frame(&frame.data, &blob.data[offset..end], start)?,
                                Ok(None) => {
                                    check!(progress.bytes == count, "successful stream ended before all bytes");
                                    return Ok(OK);
                                }
                                Err(status) => return Ok(status.code() as i32),
                            }
                        }
                    } => code,
                    _ = signal => Ok(CANCELLED),
                }
            }).await.unwrap_or(Ok(Code::DeadlineExceeded as i32));
            // Dropping the response cancels the actual HTTP/2 stream before
            // the caller starts the next transfer-pool assertion.
            drop(response);
            Ok(ReadResult {
                code: observed?,
                first_ms: progress.first_ms,
                bytes: progress.bytes,
                ms: elapsed(start),
            })
        });
        Read {
            cancel: Some(cancel),
            task,
        }
    }
}

#[derive(Default)]
struct ReadProgress {
    first_ms: Option<f64>,
    bytes: usize,
}

impl ReadProgress {
    fn frame(&mut self, bytes: &[u8], expected: &[u8], start: Instant) -> Result<()> {
        self.first_ms.get_or_insert_with(|| elapsed(start));
        check!(
            !bytes.is_empty() && expected[self.bytes..].starts_with(bytes),
            "wrong replica bytes or stream length"
        );
        self.bytes += bytes.len();
        Ok(())
    }
}

pub(super) struct Read {
    cancel: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<ReadResult>>,
}

impl Read {
    pub(super) fn cancel(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
    }

    pub(super) async fn done(mut self) -> Result<ReadResult> {
        (&mut self.task).await?
    }

    pub(super) async fn verified(self) -> Result<ReadResult> {
        let result = self.done().await?;
        check!(
            result.code == OK && result.first_ms.is_some(),
            "stream was not verified: {result:?}"
        );
        Ok(result)
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Debug)]
pub(super) struct ReadResult {
    pub code: i32,
    pub first_ms: Option<f64>,
    pub bytes: usize,
    pub ms: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_observations_reject_empty_excess_and_wrong_bytes() {
        let start = Instant::now();
        let mut progress = ReadProgress::default();
        assert!(progress.frame(b"", b"abcdef", start).is_err());
        progress.frame(b"abc", b"abcdef", start).unwrap();
        assert!(progress.frame(b"dez", b"abcdef", start).is_err());
        assert!(progress.frame(b"defg", b"abcdef", start).is_err());
        progress.frame(b"def", b"abcdef", start).unwrap();
        assert_eq!(progress.bytes, 6);
    }
}
