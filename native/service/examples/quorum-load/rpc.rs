use super::{Blob, Result, api};
use std::{collections::HashSet, future::Future, time::Duration};
use tonic::{
    Code, Request, Response, Status,
    transport::{Channel, Endpoint},
};

const RPC: Duration = Duration::from_secs(10);
const CONNECT: Duration = Duration::from_secs(4);
const MAX_MESSAGE: usize = 96 << 10;
const SHA256: i32 = 1;
const PIN: &str = "x-forge-static-replica-v1";
const WRONG_MEMBER: &str = "wrong storage member";

type Cas = api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>;
type Reply<T> = std::result::Result<Response<T>, Status>;

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn bounded<T>(future: impl Future<Output = Reply<T>>) -> Reply<T> {
    tokio::time::timeout(RPC, future).await.unwrap_or_else(|_| {
        Err(Status::deadline_exceeded(
            "client deadline before complete response",
        ))
    })
}

pub(super) async fn connect(port: u16) -> Result<Channel> {
    async fn connect_and_probe(port: u16) -> Result<Channel> {
        let endpoint =
            Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(CONNECT);
        let channel = tokio::time::timeout(CONNECT, endpoint.connect()).await??;
        let mut client = api::capabilities_client::CapabilitiesClient::new(channel.clone())
            .max_decoding_message_size(4096);
        let reply =
            bounded(client.get_capabilities(request(api::GetCapabilitiesRequest::default())))
                .await?;
        if reply.metadata().contains_key(PIN) {
            return Err("expected a router, found a direct storage owner".into());
        }
        let caps = reply
            .into_inner()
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

fn cas(channel: Channel) -> Cas {
    Cas::new(channel)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE)
}

pub(super) async fn require_routed_missing(channel: Channel, blobs: &[Blob]) -> Result<()> {
    let mut client = cas(channel);
    for batch in blobs.chunks(64) {
        let reply = bounded(
            client.find_missing_blobs(request(api::FindMissingBlobsRequest {
                digest_function: SHA256,
                blob_digests: batch.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            })),
        )
        .await?
        .into_inner();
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
    pub items: Option<Vec<Code>>,
    pub fatal: Option<&'static str>,
}

fn pressure(code: Code) -> bool {
    matches!(
        code,
        Code::Aborted | Code::Unavailable | Code::DeadlineExceeded | Code::ResourceExhausted
    )
}

fn failed(status: Status, write: bool) -> Observation {
    let code = status.code();
    let fatal = if status.message() == WRONG_MEMBER {
        Some("pinned storage member mismatch")
    } else if !write || !pressure(code) {
        Some("unexpected RPC failure")
    } else {
        None
    };
    Observation {
        transport: code,
        items: None,
        fatal,
    }
}

fn malformed(reason: &'static str) -> Observation {
    Observation {
        transport: Code::Ok,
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
    let input = request(api::BatchUpdateBlobsRequest {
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
    });
    match bounded(cas(channel).batch_update_blobs(input)).await {
        Ok(response) => check_write(response.into_inner(), blobs),
        Err(status) => failed(status, true),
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
        items: Some(slots.into_iter().map(Option::unwrap).collect()),
        fatal,
    }
}

pub(super) async fn read(channel: Channel, blobs: &[&Blob]) -> Observation {
    let input = request(api::BatchReadBlobsRequest {
        digest_function: SHA256,
        digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    match bounded(cas(channel).batch_read_blobs(input)).await {
        Ok(response) => check_read(response.into_inner(), blobs),
        Err(status) => failed(status, false),
    }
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
        if code != Code::Ok {
            fatal.get_or_insert("acknowledged item was not readable");
        }
    }
    Observation {
        transport: Code::Ok,
        items: Some(slots.into_iter().map(Option::unwrap).collect()),
        fatal,
    }
}

#[cfg(test)]
mod tests {
    use super::super::wire::google::rpc;
    use super::*;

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
            failed(Status::unavailable(WRONG_MEMBER), true)
                .fatal
                .is_some()
        );
        assert!(
            failed(Status::unavailable("quorum unavailable"), true)
                .fatal
                .is_none()
        );
    }
}
