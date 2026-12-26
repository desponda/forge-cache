use crate::{Result, api};
use api::{
    ActionResult, Digest, GetActionResultRequest, OutputFile, UpdateActionResultRequest,
    action_cache_client::ActionCacheClient,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{collections::BTreeMap, net::SocketAddrV4, time::Duration};
use tokio::time::{Instant, timeout};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub const BYTES: usize = 8 << 20;
const TIMEOUT: Duration = Duration::from_secs(8);
pub type Client = ActionCacheClient<Channel>;

pub struct Blob {
    pub digest: Digest,
    pub key: [u8; 32],
    pub bytes: Vec<u8>,
}

impl Blob {
    pub fn new(seed: u64) -> Self {
        let mut bytes = Vec::with_capacity(BYTES);
        for i in 1..=BYTES as u64 / 8 {
            let mut word = seed.wrapping_add(i.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            bytes.extend((word ^ (word >> 31)).to_le_bytes());
        }
        let hash = Sha256::digest(&bytes);
        let key = hash.into();
        let digest = Digest {
            hash: format!("{hash:x}"),
            size_bytes: bytes.len() as i64,
        };
        Self { digest, key, bytes }
    }
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

pub struct Action {
    key: Digest,
    result: ActionResult,
}

impl Action {
    pub fn large_file(file: &Digest) -> Self {
        Self {
            key: digest(b"verify-load large file v1"),
            result: ActionResult {
                output_files: vec![OutputFile {
                    path: "out/large-file".into(),
                    digest: Some(file.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            },
        }
    }

    pub fn new(id: u32, file: &Digest, log: &Digest) -> Self {
        Self {
            key: digest(&id.to_le_bytes()),
            result: ActionResult {
                output_files: vec![OutputFile {
                    path: format!("out/result-{id}"),
                    digest: Some(file.clone()),
                    is_executable: true,
                    ..Default::default()
                }],
                stdout_digest: Some(file.clone()),
                stderr_digest: Some(log.clone()),
                exit_code: id as i32,
                ..Default::default()
            },
        }
    }
}

pub(super) fn require_ok(trailers: Option<&tonic::metadata::MetadataMap>) -> Result<()> {
    let trailers = trailers.ok_or("missing gRPC terminal status")?;
    let statuses = trailers.get_all("grpc-status");
    let mut values = statuses.iter();
    if values.next().map(|v| v.as_encoded_bytes()) != Some(b"0".as_slice())
        || values.next().is_some()
    {
        return Err("invalid gRPC terminal status".into());
    }
    Ok(())
}

impl Action {
    pub(super) fn digest(&self) -> &Digest {
        &self.key
    }

    pub(super) async fn lookup_strict(&self, channel: Channel, limit: Duration) -> Result<()> {
        let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(4096);
        let message = GetActionResultRequest {
            action_digest: Some(self.key.clone()),
            ..Default::default()
        };
        timeout(limit, async {
            client.ready().await?;
            let mut body: tonic::Streaming<ActionResult> = client
                .server_streaming(
                    request_with_timeout(message, limit),
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
                    ),
                    tonic_prost::ProstCodec::default(),
                )
                .await?
                .into_inner();
            if body.message().await?.as_ref() != Some(&self.result)
                || body.message().await?.is_some()
            {
                return Err("expected exactly one matching ActionResult".into());
            }
            require_ok(body.trailers().await?.as_ref())
        })
        .await?
    }
}

pub async fn connect(address: SocketAddrV4) -> Result<Client> {
    assert!(address.ip().is_loopback());
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?.connect_timeout(TIMEOUT);
    let channel = timeout(TIMEOUT, endpoint.connect()).await??;
    Ok(Client::new(channel).max_decoding_message_size(4096))
}

#[derive(Clone, Copy)]
pub enum Op {
    Publish,
    Lookup,
}

fn request_with_timeout<T>(value: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(limit);
    request
}

fn request<T>(value: T) -> Request<T> {
    request_with_timeout(value, TIMEOUT)
}

impl Op {
    async fn check(self, client: &mut Client, action: &Action) -> std::result::Result<(), Status> {
        self.check_with_timeout(client, action, TIMEOUT).await
    }

    pub async fn check_with_timeout(
        self,
        client: &mut Client,
        action: &Action,
        limit: Duration,
    ) -> std::result::Result<(), Status> {
        timeout(limit, async {
            let result = match self {
                Self::Publish => {
                    let message = UpdateActionResultRequest {
                        action_digest: Some(action.key.clone()),
                        action_result: Some(action.result.clone()),
                        ..Default::default()
                    };
                    client
                        .update_action_result(request_with_timeout(message, limit))
                        .await?
                }
                Self::Lookup => {
                    let message = GetActionResultRequest {
                        action_digest: Some(action.key.clone()),
                        ..Default::default()
                    };
                    client
                        .get_action_result(request_with_timeout(message, limit))
                        .await?
                }
            }
            .into_inner();
            if result != action.result {
                return Err(Status::data_loss("action result differs from fixture"));
            }
            Ok(())
        })
        .await
        .map_err(|_| Status::deadline_exceeded("benchmark client deadline"))?
    }
}

pub async fn warm(client: &mut Client, action: &Action) -> Result<()> {
    Op::Publish.check(client, action).await?;
    Op::Lookup.check(client, action).await?;
    Ok(())
}

pub async fn missing_probe(client: &mut Client, file: &Digest) -> Result<()> {
    let absent = digest(b"verify-load never seeded");
    let action = Action::new(65_535, file, &absent);
    for (op, code) in [
        (Op::Publish, Code::FailedPrecondition),
        (Op::Lookup, Code::NotFound),
    ] {
        let status = op
            .check(client, &action)
            .await
            .err()
            .map(|status| status.code());
        if status != Some(code) {
            return Err(
                format!("missing dependency probe expected {code:?}, observed {status:?}").into(),
            );
        }
    }
    Ok(())
}

pub struct Phase {
    pub report: Value,
    pub complete: bool,
}

pub async fn measure(client: &mut Client, actions: &[Action], op: Op) -> Phase {
    measure_actions(client, actions, op, false).await
}

pub async fn measure_until_error(client: &mut Client, actions: &[Action], op: Op) -> Phase {
    measure_actions(client, actions, op, true).await
}

async fn measure_actions(
    client: &mut Client,
    actions: &[Action],
    op: Op,
    stop_on_error: bool,
) -> Phase {
    let start = Instant::now();
    let mut latencies = Vec::with_capacity(actions.len());
    let mut errors = BTreeMap::new();
    let mut attempts = 0;
    for action in actions {
        attempts += 1;
        let begin = Instant::now();
        match op.check(client, action).await {
            Ok(()) => latencies.push(begin.elapsed().as_nanos() as u64),
            Err(error) => {
                *errors.entry(format!("{:?}", error.code())).or_insert(0) += 1;
                if stop_on_error {
                    break;
                }
            }
        }
    }
    let elapsed = start.elapsed();
    let complete = latencies.len() == actions.len();
    latencies.sort_unstable();
    let rank = |p: usize| {
        latencies
            .get((p * latencies.len()).div_ceil(100).saturating_sub(1))
            .copied()
    };
    let report = json!({
        "attempts": attempts, "verified": latencies.len(), "errors_by_code": errors,
        "elapsed_ns": elapsed.as_nanos() as u64, "verified_per_second": latencies.len() as f64 / elapsed.as_secs_f64(),
        "p50_ns": rank(50), "p95_ns": rank(95), "p99_ns": rank(99),
    });
    Phase { report, complete }
}

/// Shared catalogs require real CAS publication through the router before
/// action dependency checks. Never seed only the owner disks in that mode.
pub async fn publish_dependencies(address: SocketAddrV4, blobs: &[Blob; 2]) -> Result<()> {
    use crate::wire::google::bytestream::{
        ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    };
    const FRAME: usize = 64 << 10;
    const SEED_TIMEOUT: Duration = Duration::from_secs(8);

    let endpoint = Endpoint::from_shared(format!("http://{address}"))?.connect_timeout(TIMEOUT);
    let channel = timeout(TIMEOUT, endpoint.connect()).await??;
    let mut client = ByteStreamClient::new(channel).max_decoding_message_size((1 << 20) + 16);
    for (slot, blob) in blobs.iter().enumerate() {
        timeout(SEED_TIMEOUT, async {
            let resource = format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes);
            let mut upload = format!("uploads/00000000-0000-4000-8000-{slot:012x}/{resource}");
            let bytes = blob.bytes.clone();
            let frames = (0..bytes.len()).step_by(FRAME).map(move |offset| {
                let end = (offset + FRAME).min(bytes.len());
                WriteRequest {
                    resource_name: std::mem::take(&mut upload),
                    write_offset: offset as i64,
                    finish_write: end == bytes.len(),
                    data: bytes[offset..end].to_vec(),
                }
            });
            let committed = client
                .write(request(tokio_stream::iter(frames)))
                .await?
                .into_inner()
                .committed_size;
            if committed != blob.digest.size_bytes {
                return Err("dependency acknowledged the wrong length".into());
            }
            let mut reply = client
                .read(request(ReadRequest {
                    resource_name: resource,
                    read_offset: 0,
                    read_limit: 0,
                }))
                .await?
                .into_inner();
            let mut offset = 0;
            while let Some(frame) = reply.message().await? {
                let end = offset + frame.data.len();
                if frame.data.is_empty() || blob.bytes.get(offset..end) != Some(frame.data.as_ref())
                {
                    return Err("routed dependency readback differs from fixture".into());
                }
                offset = end;
            }
            if offset != blob.bytes.len() {
                return Err("truncated dependency readback".into());
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_completion_needs_one_success_trailer() {
        let mut trailers = tonic::metadata::MetadataMap::new();
        assert!(require_ok(None).is_err());
        assert!(require_ok(Some(&trailers)).is_err());
        trailers.insert("grpc-status", "14".parse().unwrap());
        assert!(require_ok(Some(&trailers)).is_err());
        trailers.insert("grpc-status", "0".parse().unwrap());
        assert!(require_ok(Some(&trailers)).is_ok());
        trailers.append("grpc-status", "0".parse().unwrap());
        assert!(require_ok(Some(&trailers)).is_err());
    }

    #[test]
    fn fixture_has_two_distinct_dependencies_and_distinct_action_keys() {
        let file = digest(b"file");
        let log = digest(b"log");
        let a = Action::new(1, &file, &log);
        let b = Action::new(2, &file, &log);
        assert_ne!(a.key, b.key);
        assert_ne!(a.result, b.result);
        assert_eq!(a.result.output_files[0].digest, a.result.stdout_digest);
        assert_ne!(a.result.stdout_digest, a.result.stderr_digest);
        assert!(a.result.stdout_raw.is_empty() && a.result.stderr_raw.is_empty());
    }
}
