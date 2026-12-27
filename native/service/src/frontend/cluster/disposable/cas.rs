use super::Disposable;
use crate::{
    ContentAddressableStorage,
    api::{
        self, batch_read_blobs_response::Response as ReadItem,
        batch_update_blobs_response::Response as WriteItem,
    },
    batch,
    codec::BatchCodec,
    frontend::{Frontend, completion, disconnected, forward_until},
    parse, scope, status,
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, time::Duration};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status};

type Blob = ([u8; 32], u64);
type ReadOutcome = Result<Bytes, Code>;

const BATCH_TIMEOUT: Duration = Duration::from_secs(5);

fn malformed() -> Status {
    Status::data_loss("inconsistent disposable owner reply")
}

fn reply_code(status: Option<&crate::rpc::Status>) -> Result<Code, Status> {
    let Some(status) = status else {
        return Ok(Code::Ok);
    };
    let code = Code::from_i32(status.code);
    if code as i32 != status.code {
        return Err(malformed());
    }
    Ok(code)
}

fn item_status(code: Code) -> Option<crate::rpc::Status> {
    status((code != Code::Ok).then(|| Status::new(code, "disposable owner operation failed")))
}

fn assign(
    owner_count: usize,
    index: impl Fn(&[u8; 32]) -> usize,
    entries: impl Iterator<Item = (usize, [u8; 32])>,
) -> Vec<Vec<usize>> {
    let mut groups = vec![Vec::new(); owner_count];
    for (position, key) in entries {
        groups[index(&key)].push(position);
    }
    groups
}

// A dual lookup has one five-second budget across all its destinations.
// A miss on the last primary cannot start another time window. Fixed maps
// retain the original per-owner timeout.
#[derive(Clone, Copy)]
struct Budget(Option<Instant>);

impl Budget {
    fn new(dual: bool) -> Self {
        Self(dual.then(|| Instant::now() + BATCH_TIMEOUT))
    }

    fn until(self, now: Instant) -> Instant {
        self.0.unwrap_or_else(|| now + BATCH_TIMEOUT)
    }
}

fn queue_fallback(
    groups: &mut Vec<Vec<usize>>,
    position: usize,
    missing: bool,
    owners: usize,
    other: impl FnOnce() -> Option<usize>,
) {
    if missing && let Some(owner) = other() {
        if groups.is_empty() {
            groups.resize_with(owners, Vec::new);
        }
        groups[owner].push(position);
    }
}

async fn owner_reply<A, B>(
    peer: &Frontend,
    query: A,
    path: &'static str,
    until: Instant,
) -> Result<B, Status>
where
    A: Message + Default + 'static,
    B: Message + Default + 'static,
{
    if Instant::now() >= until {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    // One pinned call holds a shared unary permit through response completion.
    let mut client = tonic::client::Grpc::new(peer.unary_channel()?)
        .max_decoding_message_size(completion::BATCH_REPLY_LIMIT);
    let response = forward_until(
        async {
            client
                .ready()
                .await
                .map_err(|_| Status::unavailable("owner unavailable"))?;
            client
                .server_streaming(
                    Request::new(query),
                    hyper::http::uri::PathAndQuery::from_static(path),
                    BatchCodec::<A, B>::default(),
                )
                .await
                .and_then(completion::body)
                .map(Response::new)
        },
        until,
    )
    .await?;
    // Once headers arrive, even a locally reset or truncated body cannot
    // establish absence. Do not apply transport classification to this phase.
    timeout_at(until, async {
        let mut body = response.into_inner();
        let reply = body.message().await?.ok_or_else(malformed)?;
        if body.message().await?.is_some() {
            return Err(malformed());
        }
        completion::finish(&mut body).await?;
        Ok(reply)
    })
    .await
    .map_err(|_| Status::deadline_exceeded("owner timed out"))?
}

fn lookup_error(error: Status) -> Status {
    if error.code() == Code::NotFound {
        // The owner reports object absence in the reply, never as a failed RPC.
        malformed()
    } else {
        error
    }
}

fn read_rpc_failure(error: Status) -> Code {
    if disconnected(&error) {
        Code::NotFound
    } else {
        lookup_error(error).code()
    }
}

fn checked_missing(
    requested: &HashSet<Blob>,
    reply: api::FindMissingBlobsResponse,
) -> Result<HashSet<Blob>, Status> {
    let mut missing = HashSet::new();
    for digest in reply.missing_blob_digests {
        let blob = parse(&digest).map_err(|_| malformed())?;
        if !requested.contains(&blob) || !missing.insert(blob) {
            return Err(malformed());
        }
    }
    Ok(missing)
}

fn checked_reads<'a>(
    expected: impl ExactSizeIterator<Item = (&'a api::Digest, Blob)>,
    replies: Vec<ReadItem>,
) -> Result<Vec<ReadOutcome>, Status> {
    if expected.len() != replies.len() {
        return Err(malformed());
    }
    expected
        .zip(replies)
        .map(|((digest, (key, size)), item)| {
            if item.digest.as_ref() != Some(digest) || item.compressor != 0 {
                return Err(malformed());
            }
            let code = reply_code(item.status.as_ref())?;
            if code == Code::Ok {
                if item.data.len() as u64 != size
                    || <[u8; 32]>::from(Sha256::digest(&item.data)) != key
                {
                    return Err(malformed());
                }
                Ok(Ok(item.data))
            } else if item.data.is_empty() {
                Ok(Err(code))
            } else {
                Err(malformed())
            }
        })
        .collect()
}

fn checked_writes<'a>(
    expected: impl ExactSizeIterator<Item = &'a api::Digest>,
    replies: Vec<WriteItem>,
) -> Result<Vec<Code>, Status> {
    if expected.len() != replies.len() {
        return Err(malformed());
    }
    expected
        .zip(replies)
        .map(|(digest, item)| {
            if item.digest.as_ref() != Some(digest) {
                return Err(malformed());
            }
            reply_code(item.status.as_ref())
        })
        .collect()
}

#[tonic::async_trait]
impl ContentAddressableStorage for Disposable {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        let request = request.into_inner();
        scope(
            &request.instance_name,
            request.digest_function,
            request.blob_digests.len(),
        )?;
        let blobs = request
            .blob_digests
            .iter()
            .map(parse)
            .collect::<Result<Vec<_>, _>>()?;
        let routes = self.routes();
        let budget = Budget::new(routes.dual());
        let mut groups = assign(
            routes.owners.len(),
            |key| routes.index(key),
            blobs.iter().enumerate().map(|(i, &(key, _))| (i, key)),
        );
        let mut missing = vec![false; blobs.len()];
        for secondary in [false, true] {
            if groups.is_empty() {
                break;
            }
            for (peer, positions) in routes.owners.iter().zip(std::mem::take(&mut groups)) {
                if positions.is_empty() {
                    continue;
                }
                let mut requested = HashSet::new();
                let query = api::FindMissingBlobsRequest {
                    digest_function: 1,
                    blob_digests: positions
                        .iter()
                        .copied()
                        .filter(|&i| requested.insert(blobs[i]))
                        .map(|i| request.blob_digests[i].clone())
                        .collect(),
                    ..Default::default()
                };
                let until = budget.until(Instant::now());
                let absent = match owner_reply(
                    peer,
                    query,
                    "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
                    until,
                )
                .await
                {
                    Ok(reply) => checked_missing(&requested, reply)?,
                    Err(error) if disconnected(&error) => requested,
                    Err(error) => return Err(lookup_error(error)),
                };
                for i in positions {
                    missing[i] = absent.contains(&blobs[i]);
                    if !secondary {
                        queue_fallback(&mut groups, i, missing[i], routes.owners.len(), || {
                            routes.other(&blobs[i].0)
                        });
                    }
                }
            }
        }
        let missing_blob_digests = request
            .blob_digests
            .into_iter()
            .zip(missing)
            .filter_map(|(digest, absent)| absent.then_some(digest))
            .collect();
        Ok(Response::new(api::FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let request = request.into_inner();
        scope(
            &request.instance_name,
            request.digest_function,
            request.digests.len(),
        )?;
        batch(request.digests.iter())?;
        let blobs = request
            .digests
            .iter()
            .map(|d| parse(d).ok())
            .collect::<Vec<_>>();
        let routes = self.routes();
        let budget = Budget::new(routes.dual());
        let mut groups = assign(
            routes.owners.len(),
            |key| routes.index(key),
            blobs
                .iter()
                .enumerate()
                .filter_map(|(i, blob)| blob.map(|(key, _)| (i, key))),
        );
        let mut outcomes = vec![Err(Code::InvalidArgument); blobs.len()];
        for secondary in [false, true] {
            if groups.is_empty() {
                break;
            }
            for (peer, positions) in routes.owners.iter().zip(std::mem::take(&mut groups)) {
                if positions.is_empty() {
                    continue;
                }
                let query = api::BatchReadBlobsRequest {
                    digest_function: 1,
                    digests: positions
                        .iter()
                        .map(|&i| request.digests[i].clone())
                        .collect(),
                    ..Default::default()
                };
                let until = budget.until(Instant::now());
                let result = owner_reply(
                    peer,
                    query,
                    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
                    until,
                )
                .await
                .map_err(read_rpc_failure)
                .and_then(|reply: api::BatchReadBlobsResponse| {
                    let expected = positions.iter().map(|&i| {
                        (
                            &request.digests[i],
                            blobs[i].expect("validated read digest"),
                        )
                    });
                    checked_reads(expected, reply.responses).map_err(|error| error.code())
                });
                // A failed validation applies to the entire owner reply.
                // Only a checked item miss or typed opening disconnect
                // can leave a position eligible for another owner.
                let reads = result.unwrap_or_else(|code| vec![Err(code); positions.len()]);
                for (i, read) in positions.into_iter().zip(reads) {
                    if !secondary {
                        queue_fallback(
                            &mut groups,
                            i,
                            matches!(read, Err(Code::NotFound)),
                            routes.owners.len(),
                            || routes.other(&blobs[i].expect("validated read digest").0),
                        );
                    }
                    outcomes[i] = read;
                }
            }
        }
        let responses = request
            .digests
            .into_iter()
            .zip(outcomes)
            .map(|(digest, read)| {
                let (data, code) = match read {
                    Ok(data) => (data, Code::Ok),
                    Err(code) => (Bytes::new(), code),
                };
                ReadItem {
                    digest: Some(digest),
                    data,
                    compressor: 0,
                    status: item_status(code),
                }
            })
            .collect();
        Ok(Response::new(api::BatchReadBlobsResponse { responses }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let request = request.into_inner();
        scope(
            &request.instance_name,
            request.digest_function,
            request.requests.len(),
        )?;
        batch(
            request
                .requests
                .iter()
                .filter_map(|item| item.digest.as_ref()),
        )?;
        let mut outcomes = vec![Code::InvalidArgument; request.requests.len()];
        let valid = request.requests.iter().enumerate().filter_map(|(i, item)| {
            let (key, size) = parse(item.digest.as_ref()?).ok()?;
            (item.compressor == 0
                && item.data.len() as u64 == size
                && <[u8; 32]>::from(Sha256::digest(&item.data)) == key)
                .then_some((i, key))
        });
        // Process at most one shard sub-batch at a time. Unrelated requests
        // continue to share the router's ordinary bounded unary budget.
        let routes = self.routes();
        let groups = assign(routes.owners.len(), |key| routes.index(key), valid);
        for (slot, (peer, positions)) in routes.owners.iter().zip(groups).enumerate() {
            if positions.is_empty() {
                continue;
            }
            if routes.blocked_write == Some(slot) {
                for position in positions {
                    outcomes[position] = Code::Unavailable;
                }
                continue;
            }
            let query = api::BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: positions
                    .iter()
                    .map(|&i| request.requests[i].clone())
                    .collect(),
                ..Default::default()
            };
            let replies = owner_reply(
                peer,
                query,
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
                Instant::now() + BATCH_TIMEOUT,
            )
            .await
            .and_then(|reply: api::BatchUpdateBlobsResponse| {
                checked_writes(
                    positions.iter().map(|&i| {
                        request.requests[i]
                            .digest
                            .as_ref()
                            .expect("validated write digest")
                    }),
                    reply.responses,
                )
            });
            match replies {
                Ok(codes) => {
                    for (position, code) in positions.into_iter().zip(codes) {
                        outcomes[position] = code;
                    }
                }
                Err(error) => {
                    for position in positions {
                        outcomes[position] = error.code();
                    }
                }
            }
        }
        let responses = request
            .requests
            .into_iter()
            .zip(outcomes)
            .map(|(item, code)| WriteItem {
                digest: Some(item.digest.unwrap_or_default()),
                status: item_status(code),
            })
            .collect();
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod dual_tests;
