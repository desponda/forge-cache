use super::Disposable;
use crate::{
    ContentAddressableStorage,
    api::{
        self, batch_read_blobs_response::Response as ReadItem,
        batch_update_blobs_response::Response as WriteItem,
    },
    batch,
    codec::BatchCodec,
    frontend::{Frontend, completion, disconnected, forward_until, ram},
    parse, scope, status,
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status};

type Blob = ([u8; 32], u64);
type ReadOutcome = Result<Bytes, Code>;

struct BatchRam<'a> {
    cache: &'a ram::Cache,
    lookups: HashMap<Blob, Option<Bytes>>,
}

impl<'a> BatchRam<'a> {
    fn new(cache: &'a ram::Cache) -> Self {
        Self {
            cache,
            lookups: HashMap::new(),
        }
    }

    fn lookup(&mut self, blob: Blob) -> Option<Bytes> {
        self.lookups
            .entry(blob)
            // Bound outbound data by the batch's byte allowance, without
            // keeping an evicted cache allocation alive in a slow reply.
            .or_insert_with(|| {
                self.cache
                    .lookup(blob)
                    .map(|bytes| Bytes::copy_from_slice(&bytes))
            })
            .clone()
    }

    fn record_read(&mut self, blob: Blob, outcome: &ReadOutcome) {
        if let Ok(data) = outcome
            && matches!(self.lookups.remove(&blob), Some(None))
        {
            self.cache.admit_batch(blob, data);
        }
    }
}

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

impl Disposable {
    fn batch_groups(
        &self,
        entries: impl Iterator<Item = (usize, [u8; 32])>,
    ) -> impl Iterator<Item = (&Frontend, Vec<usize>)> {
        self.owners
            .iter()
            .zip(assign(self.owners.len(), |key| self.index(key), entries))
            .filter(|(_, positions)| !positions.is_empty())
    }
}

async fn owner_reply<A, B>(peer: &Frontend, query: A, path: &'static str) -> Result<B, Status>
where
    A: Message + Default + 'static,
    B: Message + Default + 'static,
{
    // One pinned call holds a shared unary permit through response completion.
    use tower::ServiceExt as _;
    let channel = peer.unary_channel()?.map_response(completion::receipt);
    let mut client =
        tonic::client::Grpc::new(channel).max_decoding_message_size(completion::BATCH_REPLY_LIMIT);
    let until = Instant::now() + Duration::from_secs(5);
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
        let mut missing = HashSet::new();
        for (peer, positions) in
            self.batch_groups(blobs.iter().enumerate().map(|(i, &(key, _))| (i, key)))
        {
            let mut requested = HashSet::new();
            let query = api::FindMissingBlobsRequest {
                digest_function: 1,
                blob_digests: positions
                    .into_iter()
                    .filter(|&i| requested.insert(blobs[i]))
                    .map(|i| request.blob_digests[i].clone())
                    .collect(),
                ..Default::default()
            };
            match owner_reply(
                peer,
                query,
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
            )
            .await
            {
                Ok(reply) => missing.extend(checked_missing(&requested, reply)?),
                Err(error) if disconnected(&error) => missing.extend(requested),
                Err(error) => return Err(lookup_error(error)),
            }
        }
        let missing_blob_digests = request
            .blob_digests
            .into_iter()
            .zip(blobs)
            .filter_map(|(digest, blob)| missing.contains(&blob).then_some(digest))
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
        let mut outcomes = vec![Err(Code::InvalidArgument); blobs.len()];
        let mut ram = self.ram.as_deref().map(BatchRam::new);
        let pending = blobs.iter().enumerate().filter_map(|(i, blob)| {
            let blob = (*blob)?;
            if let Some(hit) = ram.as_mut().and_then(|cache| cache.lookup(blob)) {
                outcomes[i] = Ok(hit);
                return None;
            }
            Some((i, blob.0))
        });
        let groups = assign(self.owners.len(), |key| self.index(key), pending);
        for (peer, positions) in self.owners.iter().zip(groups) {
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
            let result = owner_reply(
                peer,
                query,
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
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
            match result {
                Ok(reads) => {
                    for (position, read) in positions.into_iter().zip(reads) {
                        if let Some(ram) = &mut ram {
                            ram.record_read(blobs[position].expect("validated read digest"), &read);
                        }
                        outcomes[position] = read;
                    }
                }
                Err(code) => {
                    for position in positions {
                        outcomes[position] = Err(code);
                    }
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
        for (peer, positions) in self.batch_groups(valid) {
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
mod batch_ram_tests {
    use super::*;

    #[test]
    fn batch_ram_counts_one_verified_fill_per_digest_and_size() {
        let cache = ram::Cache::configured(8, ram::Admission::SecondHit, false)
            .unwrap()
            .unwrap();
        let data = Bytes::from_static(b"blob");
        let key: [u8; 32] = Sha256::digest(&data).into();
        let blob = (key, 4);
        let wrong_size = (key, 3);

        let mut first = BatchRam::new(&cache);
        assert!(first.lookup(blob).is_none());
        assert!(first.lookup(blob).is_none());
        first.record_read(blob, &Err(Code::Unavailable));
        first.record_read(blob, &Ok(data.clone()));
        first.record_read(blob, &Ok(data.clone()));
        assert!(cache.lookup(blob).is_none());

        let mut second = BatchRam::new(&cache);
        assert!(second.lookup(blob).is_none());
        second.record_read(blob, &Ok(data.clone()));
        let resident = cache.lookup(blob).unwrap();

        let mut warm = BatchRam::new(&cache);
        assert!(warm.lookup(wrong_size).is_none());
        let hit = warm.lookup(blob).unwrap();
        assert_eq!(hit, data);
        assert_ne!(hit.as_ptr(), resident.as_ptr());
        assert_eq!(warm.lookup(blob).unwrap().as_ptr(), hit.as_ptr());
    }
}
