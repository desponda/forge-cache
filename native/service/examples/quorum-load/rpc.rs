use super::{Blob, Result, api};
use std::{collections::HashSet, time::Duration};
use tonic::{
    Code, Request,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};

const RPC: Duration = Duration::from_secs(10);
const CONNECT: Duration = Duration::from_secs(4);
const MAX_MESSAGE: usize = 96 << 10;
const SHA256: i32 = 1;
const REPLICA: &str = "x-forge-static-replica-v1";
const WRONG_MEMBER: &str = "wrong storage member";

#[path = "rpc/action_hits.rs"]
pub(super) mod action_hits;

#[path = "rpc/strict.rs"]
mod strict;

const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const FIND_MISSING: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
const UPDATE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const READ: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";

pub(super) async fn channel(port: u16) -> Result<Channel> {
    let endpoint =
        Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(CONNECT);
    Ok(tokio::time::timeout(CONNECT, endpoint.connect()).await??)
}

pub(super) async fn connect(port: u16) -> Result<Channel> {
    async fn connect_and_probe(port: u16) -> Result<Channel> {
        let channel = channel(port).await?;
        let reply: api::ServerCapabilities = strict::unary(
            channel.clone(),
            CAPABILITIES,
            api::GetCapabilitiesRequest::default(),
            4096,
        )
        .await?;
        let caps = reply
            .cache_capabilities
            .ok_or("missing cache capabilities")?;
        if !caps.digest_functions.contains(&SHA256)
            || caps.max_batch_total_size_bytes < (super::BATCH * super::BYTES) as i64
        {
            return Err("router does not advertise the required SHA-256 batch capacity".into());
        }
        Ok(channel)
    }
    connect_and_probe(port)
        .await
        .map_err(|error| format!("router {port} capabilities: {error}").into())
}

pub(super) async fn require_routed_missing(channel: Channel, blobs: &[Blob]) -> Result<()> {
    for batch in blobs.chunks(64) {
        let reply: api::FindMissingBlobsResponse = strict::unary(
            channel.clone(),
            FIND_MISSING,
            api::FindMissingBlobsRequest {
                digest_function: SHA256,
                blob_digests: batch.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            },
            MAX_MESSAGE,
        )
        .await?;
        check_missing_set(batch, &reply.missing_blob_digests)?;
    }
    Ok(())
}

fn check_missing_set(blobs: &[Blob], missing: &[api::Digest]) -> Result<()> {
    let expected: HashSet<_> = blobs
        .iter()
        .map(|blob| (&blob.digest.hash, blob.digest.size_bytes))
        .collect();
    let observed: HashSet<_> = missing
        .iter()
        .map(|digest| (&digest.hash, digest.size_bytes))
        .collect();
    if missing.len() != blobs.len() || observed != expected {
        return Err(
            "routed FindMissingBlobs did not list every requested digest and size exactly once"
                .into(),
        );
    }
    Ok(())
}

pub(super) struct Observation {
    pub transport: Code,
    pub rpc_exhaustion: Option<&'static str>,
    pub items: Option<Vec<Code>>,
    pub fatal: Option<&'static str>,
}

fn pressure(code: Code) -> bool {
    matches!(
        code,
        Code::Aborted | Code::Unavailable | Code::DeadlineExceeded | Code::ResourceExhausted
    )
}

fn exhaustion_reason(message: &str) -> &'static str {
    match message {
        "metadata RPC limit" => "metadata_rpc_limit",
        "metadata capacity exhausted" => "metadata_capacity",
        "metadata transaction too large" => "metadata_transaction_size",
        // Both a router and an owner use this admission message. The
        // forwarded status cannot identify which listener issued it.
        "RPC capacity exhausted" => "grpc_admission",
        "owner unary queue full" => "owner_unary_queue",
        "catalog publication wait expired" => "catalog_publication_wait",
        "storage busy" => "storage_busy",
        "transfer capacity exhausted" => "transfer_capacity",
        "cache full" => "cache_quota",
        "catalog blob quota" => "catalog_blob_quota",
        "catalog repair backlog full" => "catalog_repair_backlog",
        "too many entries" => "batch_item_limit",
        _ => "other",
    }
}

fn failed(failure: strict::Failure, write: bool) -> Observation {
    let code = failure.code();
    let fatal = failure.protocol_reason().or_else(|| {
        let strict::Failure::Before(status) = &failure else {
            return None;
        };
        if status.message() == WRONG_MEMBER {
            Some("pinned storage member mismatch")
        } else if !write
            && code == Code::ResourceExhausted
            && status.message() == "RPC capacity exhausted"
        {
            Some("read RPC admission capacity exhausted")
        } else if !write && pressure(code) {
            Some("read RPC refused before verified payload")
        } else if !write || !pressure(code) {
            Some("unexpected RPC failure before response message")
        } else {
            None
        }
    });
    Observation {
        transport: code,
        rpc_exhaustion: match &failure {
            strict::Failure::Before(status) | strict::Failure::After(status)
                if code == Code::ResourceExhausted =>
            {
                Some(exhaustion_reason(status.message()))
            }
            _ => None,
        },
        items: None,
        fatal,
    }
}

fn malformed(reason: &'static str) -> Observation {
    Observation {
        transport: Code::Ok,
        rpc_exhaustion: None,
        items: None,
        fatal: Some(reason),
    }
}

// Replies may be reordered. Match a complete digest and size once, to
// retain exact partial acknowledgements without positional assumptions.
fn item(
    expected: &[&Blob],
    seen: &mut [Option<Code>],
    digest: Option<&api::Digest>,
    status: Option<&super::wire::google::rpc::Status>,
) -> std::result::Result<(usize, Code), &'static str> {
    let i = expected
        .iter()
        .position(|blob| Some(&blob.digest) == digest)
        .ok_or("unexpected digest or size in batch reply")?;
    let raw = status.map_or(0, |status| status.code);
    let code = Code::from_i32(raw);
    if code as i32 != raw {
        return Err("unknown numeric item status");
    }
    if seen[i].replace(code).is_some() {
        return Err("duplicate digest in batch reply");
    }
    Ok((i, code))
}

pub(super) async fn write(channel: Channel, blobs: &[&Blob]) -> Observation {
    let input = api::BatchUpdateBlobsRequest {
        digest_function: SHA256,
        requests: blobs
            .iter()
            .map(|blob| api::batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.data.clone(),
                compressor: 0,
            })
            .collect(),
        ..Default::default()
    };
    match strict::unary(channel, UPDATE, input, MAX_MESSAGE).await {
        Ok(response) => check_write(response, blobs),
        Err(failure) => failed(failure, true),
    }
}

fn check_write(response: api::BatchUpdateBlobsResponse, blobs: &[&Blob]) -> Observation {
    if response.responses.len() != blobs.len() {
        return malformed("wrong number of update results");
    }
    let mut slots = vec![None; blobs.len()];
    let mut fatal = None;
    for row in response.responses {
        let (_, code) = match item(blobs, &mut slots, row.digest.as_ref(), row.status.as_ref()) {
            Ok(item) => item,
            Err(error) => return malformed(error),
        };
        if row
            .status
            .as_ref()
            .is_some_and(|status| status.message == WRONG_MEMBER)
        {
            fatal = Some("pinned storage member mismatch");
        } else if code != Code::Ok && !pressure(code) {
            fatal.get_or_insert("unexpected item refusal");
        }
    }
    Observation {
        transport: Code::Ok,
        rpc_exhaustion: None,
        items: Some(slots.into_iter().map(Option::unwrap).collect()),
        fatal,
    }
}

pub(super) async fn read(channel: Channel, blobs: &[&Blob]) -> Observation {
    read_batch(channel, blobs, None).await
}

pub(super) async fn read_pinned(
    channel: Channel,
    blobs: &[&Blob],
    pin: &MetadataValue<Ascii>,
) -> Observation {
    read_batch(channel, blobs, Some(pin)).await
}

async fn read_batch(
    channel: Channel,
    blobs: &[&Blob],
    pin: Option<&MetadataValue<Ascii>>,
) -> Observation {
    match strict::unary_request(channel, READ, read_request(blobs, pin), MAX_MESSAGE).await {
        Ok(response) => check_read(response, blobs),
        Err(failure) => failed(failure, false),
    }
}

fn read_request(
    blobs: &[&Blob],
    pin: Option<&MetadataValue<Ascii>>,
) -> Request<api::BatchReadBlobsRequest> {
    let mut input = Request::new(api::BatchReadBlobsRequest {
        digest_function: SHA256,
        digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    if let Some(pin) = pin {
        // Owners only advertise their pin on GetCapabilities. BatchRead
        // uses the same strict completion checks as the routed read.
        input.metadata_mut().insert(REPLICA, pin.clone());
    }
    input
}

fn check_read(response: api::BatchReadBlobsResponse, blobs: &[&Blob]) -> Observation {
    if response.responses.len() != blobs.len() {
        return malformed("wrong number of read results");
    }
    let mut slots = vec![None; blobs.len()];
    let mut fatal = None;
    for row in response.responses {
        let (i, code) = match item(blobs, &mut slots, row.digest.as_ref(), row.status.as_ref()) {
            Ok(item) => item,
            Err(error) => return malformed(error),
        };
        if row.compressor != 0
            || (code != Code::Ok && !row.data.is_empty())
            || (code == Code::Ok && row.data.as_ref() != blobs[i].data)
        {
            return malformed("wrong bytes or encoding in read reply");
        }
        if row
            .status
            .as_ref()
            .is_some_and(|status| status.message == WRONG_MEMBER)
        {
            fatal = Some("pinned storage member mismatch");
        } else if code != Code::Ok {
            fatal.get_or_insert(if pressure(code) {
                "read item refused before verified payload"
            } else {
                "acknowledged item was not readable"
            });
        }
    }
    Observation {
        transport: Code::Ok,
        rpc_exhaustion: None,
        items: Some(slots.into_iter().map(Option::unwrap).collect()),
        fatal,
    }
}

#[cfg(test)]
mod tests {
    use super::super::wire::google::rpc;
    use super::*;
    use tonic::Status;

    #[tokio::test]
    async fn ledger_distinguishes_admission_refusals_from_contradictory_replies() {
        let [write, read, contradicted] = strict::tests::refused_then_contradicted().await;
        let write = failed(write, true);
        assert_eq!(write.transport, Code::ResourceExhausted);
        assert!(write.items.is_none() && write.fatal.is_none());

        let read = failed(read, false);
        assert_eq!(read.transport, Code::ResourceExhausted);
        assert!(read.items.is_none());
        assert_eq!(read.fatal, Some("read RPC admission capacity exhausted"));

        let contradicted = failed(contradicted, true);
        assert_eq!(contradicted.transport, Code::ResourceExhausted);
        assert!(contradicted.items.is_none());
        assert_eq!(
            contradicted.fatal,
            Some("gRPC failed after response message")
        );
    }

    #[test]
    fn admission_messages_use_exact_bounded_labels() {
        for (message, label) in [
            ("metadata RPC limit", "metadata_rpc_limit"),
            ("metadata capacity exhausted", "metadata_capacity"),
            (
                "metadata transaction too large",
                "metadata_transaction_size",
            ),
            ("RPC capacity exhausted", "grpc_admission"),
            ("owner unary queue full", "owner_unary_queue"),
            ("storage busy", "storage_busy"),
            ("transfer capacity exhausted", "transfer_capacity"),
            ("cache full", "cache_quota"),
            ("catalog blob quota", "catalog_blob_quota"),
            ("catalog repair backlog full", "catalog_repair_backlog"),
            ("too many entries", "batch_item_limit"),
            ("metadata RPC limit: incident abc", "other"),
            ("", "other"),
        ] {
            assert_eq!(exhaustion_reason(message), label);
        }
    }

    #[test]
    fn exhausted_write_keeps_an_unknown_verdict_and_exhausted_read_still_fails() {
        let write = failed(
            strict::Failure::Before(Status::resource_exhausted("metadata RPC limit")),
            true,
        );
        assert_eq!(write.transport, Code::ResourceExhausted);
        assert_eq!(write.rpc_exhaustion, Some("metadata_rpc_limit"));
        assert!(write.items.is_none() && write.fatal.is_none());

        let read = failed(
            strict::Failure::Before(Status::resource_exhausted("unknown server detail")),
            false,
        );
        assert_eq!(read.transport, Code::ResourceExhausted);
        assert_eq!(read.rpc_exhaustion, Some("other"));
        assert!(read.items.is_none() && read.fatal.is_some());

        let unrelated_code = failed(
            strict::Failure::Before(Status::unavailable("metadata RPC limit")),
            true,
        );
        assert!(unrelated_code.rpc_exhaustion.is_none());
    }

    #[test]
    fn routed_preflight_requires_all_exact_missing_digests() {
        let blobs = [Blob::new(42), Blob::new(43)];
        let [first, second] = blobs.each_ref().map(|blob| blob.digest.clone());
        assert!(check_missing_set(&blobs, &[second.clone(), first.clone()]).is_ok());
        let mut wrong_size = second.clone();
        wrong_size.size_bytes += 1;
        for reply in [
            vec![first.clone()],
            vec![first.clone(), first.clone()],
            vec![first.clone(), wrong_size],
            vec![first.clone(), Blob::new(44).digest],
            vec![first.clone(), second, first],
        ] {
            assert!(check_missing_set(&blobs, &reply).is_err());
        }
    }

    #[test]
    fn unordered_partial_results_keep_only_exact_acknowledgements() {
        let a = Blob::new(42);
        let b = Blob::new(43);
        let rows = vec![
            api::batch_update_blobs_response::Response {
                digest: Some(b.digest.clone()),
                status: Some(rpc::Status {
                    code: Code::Aborted as i32,
                    ..Default::default()
                }),
            },
            api::batch_update_blobs_response::Response {
                digest: Some(a.digest.clone()),
                status: None,
            },
        ];
        let reply = check_write(
            api::BatchUpdateBlobsResponse {
                responses: rows.clone(),
            },
            &[&a, &b],
        );
        assert_eq!(reply.items, Some(vec![Code::Ok, Code::Aborted]));
        assert!(reply.fatal.is_none());
        let duplicate = api::BatchUpdateBlobsResponse {
            responses: vec![rows[0].clone(); 2],
        };
        assert!(check_write(duplicate, &[&a, &b]).fatal.is_some());
    }

    #[test]
    fn direct_read_carries_one_pin_and_keeps_the_shared_digest_request() {
        let blob = Blob::new(1);
        let pin = MetadataValue::from_static("original-owner-pin");
        let routed = read_request(&[&blob], None);
        let direct = read_request(&[&blob], Some(&pin));
        assert_eq!(routed.get_ref(), direct.get_ref());
        assert_eq!(direct.get_ref().digests, [blob.digest]);
        assert!(!routed.metadata().contains_key(REPLICA));
        assert!(direct.metadata().get_all(REPLICA).iter().eq([&pin]));
    }

    #[test]
    fn corrupted_bytes_and_wrong_pinned_member_cannot_pass() {
        let a = Blob::new(42);
        let b = Blob::new(43);
        let read = |data| api::BatchReadBlobsResponse {
            responses: vec![api::batch_read_blobs_response::Response {
                digest: Some(a.digest.clone()),
                data,
                compressor: 0,
                status: None,
            }],
        };
        assert_eq!(
            check_read(read(a.data.clone().into()), &[&a]).items,
            Some(vec![Code::Ok])
        );
        assert!(check_read(read(b.data.into()), &[&a]).fatal.is_some());
        let missing = |data| api::BatchReadBlobsResponse {
            responses: vec![api::batch_read_blobs_response::Response {
                digest: Some(a.digest.clone()),
                data,
                compressor: 0,
                status: Some(rpc::Status {
                    code: Code::NotFound as i32,
                    ..Default::default()
                }),
            }],
        };
        let negative = check_read(missing(Default::default()), &[&a]);
        assert_eq!(negative.items, Some(vec![Code::NotFound]));
        assert_eq!(negative.fatal, Some("acknowledged item was not readable"));
        let leaked = check_read(missing(a.data.clone().into()), &[&a]);
        assert!(leaked.items.is_none());
        assert_eq!(leaked.fatal, Some("wrong bytes or encoding in read reply"));
        assert!(
            failed(
                strict::Failure::Before(Status::unavailable(WRONG_MEMBER)),
                true
            )
            .fatal
            .is_some()
        );
        assert!(
            failed(
                strict::Failure::Before(Status::unavailable("quorum unavailable")),
                true
            )
            .fatal
            .is_none()
        );
    }
}
