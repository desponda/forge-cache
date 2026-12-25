use super::{Result, remaining};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::{Duration, Instant},
};
use tonic::{
    Code, Request, Response, Status,
    transport::{Channel, Endpoint},
};

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod generated {
    tonic::include_proto!("api");
}
use api::{
    action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
pub(super) use generated::build::bazel::remote::execution::v2 as api;

pub(super) const OK: i32 = Code::Ok as i32;
pub(super) const NOT_FOUND: i32 = Code::NotFound as i32;
pub(super) const EXHAUSTED: i32 = Code::ResourceExhausted as i32;
pub(super) const AUDIT_BATCH: usize = 16;
pub(super) const RPC: Duration = Duration::from_secs(8);
const MESSAGE: usize = 256 << 10;
const MAX_DIGESTS: usize = 962;

pub(super) fn transient(code: i32) -> bool {
    code == Code::Unavailable as i32 || code == Code::DeadlineExceeded as i32
}

pub(super) fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

#[derive(Clone)]
pub(super) struct Blob {
    pub id: api::Digest,
    bytes: Arc<[u8]>,
}

impl Blob {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        Self {
            id: digest(&bytes),
            bytes: bytes.into(),
        }
    }
}

pub(super) struct Action {
    key: api::Digest,
    expected: api::ActionResult,
}

impl Action {
    pub(super) fn new(key: &[u8], file: &Blob, stdout: Option<&Blob>, exit_code: i32) -> Self {
        Self {
            key: digest(key),
            expected: api::ActionResult {
                output_files: vec![api::OutputFile {
                    path: "output.o".into(),
                    digest: Some(file.id.clone()),
                    ..Default::default()
                }],
                stdout_digest: stdout.map(|blob| blob.id.clone()),
                exit_code,
                ..Default::default()
            },
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Outcome {
    pub code: i32,
    pub source: &'static str,
}

impl Outcome {
    fn item(code: i32) -> Self {
        Self {
            code,
            source: "item",
        }
    }

    fn rpc(code: i32) -> Self {
        Self {
            code,
            source: "rpc",
        }
    }

    pub(super) fn expect(self, label: &str) -> Result<()> {
        check!(
            self.code == OK,
            "{label} failed with {} status {}",
            self.source,
            self.code
        );
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Client {
    address: SocketAddrV4,
    channel: Channel,
}

impl Client {
    pub(super) fn new(address: SocketAddrV4) -> Result<Self> {
        check!(
            *address.ip() == Ipv4Addr::LOCALHOST && address.port() != 0,
            "expected bound loopback gRPC"
        );
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC)
            .connect_lazy();
        Ok(Self { address, channel })
    }

    pub(super) fn independent(&self) -> Result<Self> {
        Self::new(self.address)
    }

    fn cas(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.channel.clone())
            .max_encoding_message_size(MESSAGE)
            .max_decoding_message_size(MESSAGE)
    }

    fn actions(&self) -> ActionCacheClient<Channel> {
        ActionCacheClient::new(self.channel.clone())
            .max_encoding_message_size(MESSAGE)
            .max_decoding_message_size(MESSAGE)
    }

    pub(super) async fn write(&self, blob: &Blob, until: Instant) -> Result<Outcome> {
        let limit = RPC.min(remaining(until)?);
        match call(
            limit,
            self.cas().batch_update_blobs(request(
                api::BatchUpdateBlobsRequest {
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(blob.id.clone()),
                        data: blob.bytes.to_vec(),
                        ..Default::default()
                    }],
                    digest_function: 1,
                    ..Default::default()
                },
                limit,
            )),
        )
        .await
        {
            Ok(reply) => {
                let [item] = reply.responses.as_slice() else {
                    return Err("wrong BatchUpdateBlobs response count".into());
                };
                check!(
                    item.digest.as_ref() == Some(&blob.id),
                    "wrong BatchUpdateBlobs digest"
                );
                Ok(Outcome::item(
                    item.status.as_ref().map_or(OK, |status| status.code),
                ))
            }
            Err(code) => Ok(Outcome::rpc(code)),
        }
    }

    pub(super) async fn read(
        &self,
        blobs: &[Blob],
        cap: Duration,
        until: Instant,
    ) -> Result<Vec<Outcome>> {
        check!(
            (1..=AUDIT_BATCH).contains(&blobs.len()),
            "invalid replica read batch"
        );
        let limit = RPC.min(cap).min(remaining(until)?);
        match call(
            limit,
            self.cas().batch_read_blobs(request(
                api::BatchReadBlobsRequest {
                    digests: blobs.iter().map(|blob| blob.id.clone()).collect(),
                    digest_function: 1,
                    ..Default::default()
                },
                limit,
            )),
        )
        .await
        {
            Ok(reply) => read_outcomes(blobs, reply),
            Err(code) => Ok(vec![Outcome::rpc(code); blobs.len()]),
        }
    }

    pub(super) async fn presence(
        &self,
        digests: Vec<api::Digest>,
        cap: Duration,
        until: Instant,
    ) -> Result<(i32, Option<HashSet<String>>)> {
        check!(
            (1..=MAX_DIGESTS).contains(&digests.len()),
            "invalid presence batch"
        );
        let expected = digests
            .iter()
            .map(|key| (key.hash.clone(), key.size_bytes))
            .collect();
        let limit = RPC.min(cap).min(remaining(until)?);
        match call(
            limit,
            self.cas().find_missing_blobs(request(
                api::FindMissingBlobsRequest {
                    blob_digests: digests,
                    digest_function: 1,
                    ..Default::default()
                },
                limit,
            )),
        )
        .await
        {
            Ok(reply) => Ok((OK, Some(missing(&expected, reply)?))),
            Err(code) => Ok((code, None)),
        }
    }

    pub(super) async fn action(
        &self,
        action: &Action,
        update: bool,
        until: Instant,
    ) -> Result<Outcome> {
        let limit = RPC.min(remaining(until)?);
        let mut client = self.actions();
        let reply = if update {
            call(
                limit,
                client.update_action_result(request(
                    api::UpdateActionResultRequest {
                        action_digest: Some(action.key.clone()),
                        action_result: Some(action.expected.clone()),
                        digest_function: 1,
                        ..Default::default()
                    },
                    limit,
                )),
            )
            .await
        } else {
            call(
                limit,
                client.get_action_result(request(
                    api::GetActionResultRequest {
                        action_digest: Some(action.key.clone()),
                        digest_function: 1,
                        ..Default::default()
                    },
                    limit,
                )),
            )
            .await
        };
        match reply {
            Ok(reply) => {
                check!(
                    reply == action.expected,
                    "successful action RPC returned the wrong result"
                );
                Ok(Outcome::rpc(OK))
            }
            Err(code) if transient(code) || code == NOT_FOUND => Ok(Outcome::rpc(code)),
            Err(code) => Err(format!("action RPC failed with status {code}").into()),
        }
    }
}

fn request<T>(body: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(limit);
    request
}

async fn call<T>(
    limit: Duration,
    rpc: impl Future<Output = std::result::Result<Response<T>, Status>>,
) -> std::result::Result<T, i32> {
    let response = tokio::time::timeout(limit, rpc)
        .await
        .map_err(|_| Code::DeadlineExceeded as i32)?;
    response
        .map(Response::into_inner)
        .map_err(|status| status.code() as i32)
}

fn read_outcomes(blobs: &[Blob], reply: api::BatchReadBlobsResponse) -> Result<Vec<Outcome>> {
    check!(
        reply.responses.len() == blobs.len(),
        "wrong BatchReadBlobs response count"
    );
    blobs
        .iter()
        .zip(reply.responses)
        .map(|(blob, item)| {
            check!(
                item.digest.as_ref() == Some(&blob.id),
                "wrong BatchReadBlobs digest"
            );
            check!(item.compressor == 0, "unexpected BatchReadBlobs compressor");
            let code = item.status.map_or(OK, |status| status.code);
            let expected = if code == OK { blob.bytes.as_ref() } else { &[] };
            check!(
                item.data == expected,
                "wrong payload for BatchReadBlobs status {code}"
            );
            Ok(Outcome::item(code))
        })
        .collect()
}

fn missing(
    expected: &HashMap<String, i64>,
    reply: api::FindMissingBlobsResponse,
) -> Result<HashSet<String>> {
    let mut missing = HashSet::new();
    for key in reply.missing_blob_digests {
        check!(
            expected.get(&key.hash) == Some(&key.size_bytes) && missing.insert(key.hash),
            "unexpected, wrong-size or duplicate missing digest"
        );
    }
    Ok(missing)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_correct_item_digest_cannot_hide_wrong_bytes_or_missing_bytes() {
        let blob = Blob::new(vec![1, 2, 3]);
        let mut response = api::batch_read_blobs_response::Response {
            digest: Some(blob.id.clone()),
            data: vec![1, 2, 3].into(),
            ..Default::default()
        };
        assert_eq!(
            read_outcomes(
                std::slice::from_ref(&blob),
                api::BatchReadBlobsResponse {
                    responses: vec![response.clone()]
                }
            )
            .unwrap()[0]
                .code,
            OK
        );
        for data in [vec![1, 2, 4], vec![], vec![1, 2, 3, 4]] {
            response.data = data.into();
            assert!(
                read_outcomes(
                    std::slice::from_ref(&blob),
                    api::BatchReadBlobsResponse {
                        responses: vec![response.clone()]
                    }
                )
                .is_err()
            );
        }
        response.status = Some(generated::google::rpc::Status {
            code: NOT_FOUND,
            ..Default::default()
        });
        assert!(
            read_outcomes(
                std::slice::from_ref(&blob),
                api::BatchReadBlobsResponse {
                    responses: vec![response.clone()]
                }
            )
            .is_err()
        );
        response.data.clear();
        assert_eq!(
            read_outcomes(
                &[blob],
                api::BatchReadBlobsResponse {
                    responses: vec![response]
                }
            )
            .unwrap()[0]
                .code,
            NOT_FOUND
        );
    }

    #[test]
    fn presence_responses_must_be_a_unique_subset_of_exact_requests() {
        let key = digest(b"one");
        let expected = HashMap::from([(key.hash.clone(), key.size_bytes)]);
        let reply = |digests| api::FindMissingBlobsResponse {
            missing_blob_digests: digests,
        };
        assert_eq!(
            missing(&expected, reply(vec![key.clone()])).unwrap(),
            HashSet::from([key.hash.clone()])
        );
        assert!(missing(&expected, reply(vec![key.clone(), key.clone()])).is_err());
        assert!(missing(&expected, reply(vec![digest(b"two")])).is_err());
        assert!(
            missing(
                &expected,
                reply(vec![api::Digest {
                    size_bytes: 4,
                    ..key
                }])
            )
            .is_err()
        );
    }
}
