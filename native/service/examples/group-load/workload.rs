//! Balanced trace and independent FindMissingBlobs reply oracle.
use crate::{Result, api};
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use sha2::{Digest, Sha256};
use std::{net::SocketAddrV4, time::Duration};
use tokio::time::timeout;
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};

pub const BUCKETS: usize = 4;
pub const ITEMS: usize = 32;
pub const MISSES: usize = ITEMS / 2;
pub const TRACE_ROWS: usize = 64;
pub const SEED: u32 = 42;
const PER_CLASS: usize = 16;
const PER_ROW_CLASS: usize = ITEMS / BUCKETS / 2;
const DATA_BYTES: usize = 64;
const DEADLINE: Duration = Duration::from_secs(5);

pub type Client = ContentAddressableStorageClient<Channel>;

struct Blob {
    digest: api::Digest,
    data: [u8; DATA_BYTES],
}

pub struct Query {
    request: api::FindMissingBlobsRequest,
    expected: Vec<api::Digest>,
}

pub struct Trace {
    buckets: [Vec<Blob>; BUCKETS],
    pub queries: Vec<Query>,
}

impl Trace {
    pub fn build() -> Result<Self> {
        let mut buckets: [Vec<Blob>; BUCKETS] = std::array::from_fn(|_| Vec::new());
        for nonce in 0..4096u32 {
            let mut state = SEED.wrapping_add(nonce);
            let mut data = [0; DATA_BYTES];
            data[..4].copy_from_slice(&nonce.to_le_bytes());
            for word in data[4..].as_chunks_mut::<4>().0 {
                *word = next(&mut state).to_le_bytes();
            }
            let hash = Sha256::digest(data);
            let bucket = usize::from(hash[0]) % BUCKETS;
            if buckets[bucket].len() == 2 * PER_CLASS {
                continue;
            }
            buckets[bucket].push(Blob {
                digest: api::Digest {
                    hash: format!("{hash:x}"),
                    size_bytes: DATA_BYTES as i64,
                },
                data,
            });
            if buckets.iter().all(|bucket| bucket.len() == 2 * PER_CLASS) {
                break;
            }
        }
        if buckets.iter().any(|bucket| bucket.len() != 2 * PER_CLASS) {
            return Err("could not fill all four virtual bucket classes".into());
        }
        let mut random = SEED;
        let queries = (0..TRACE_ROWS)
            .map(|row| {
                let mut items = Vec::with_capacity(ITEMS);
                for (bucket, blobs) in buckets.iter().enumerate() {
                    let start = (row + bucket * 3) % PER_CLASS;
                    for i in 0..PER_ROW_CLASS {
                        items.push((&blobs[(start + i) % PER_CLASS].digest, false));
                        items.push((&blobs[PER_CLASS + (start + i * 3) % PER_CLASS].digest, true));
                    }
                }
                // Scatter group positions so grouping cannot stand in for the
                // caller's order when constructing the missing response.
                for last in (1..items.len()).rev() {
                    items.swap(last, next(&mut random) as usize % (last + 1));
                }
                query(items)
            })
            .collect();
        Ok(Self { buckets, queries })
    }

    pub fn fingerprint(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"forge-group-load-v1");
        for query in &self.queries {
            for digest in &query.request.blob_digests {
                hash.update(digest.hash.as_bytes());
                hash.update(digest.size_bytes.to_le_bytes());
            }
            for digest in &query.expected {
                hash.update(digest.hash.as_bytes());
            }
        }
        format!("{:x}", hash.finalize())
    }

    pub async fn seed(&self, client: &mut Client, groups: usize, group: usize) -> Result<()> {
        let assigned = self
            .buckets
            .iter()
            .enumerate()
            .filter(|(bucket, _)| bucket % groups == group)
            .map(|(_, blobs)| blobs);
        let hits = assigned.clone().flat_map(|blobs| &blobs[..PER_CLASS]);
        let requests: Vec<_> = hits
            .clone()
            .map(|blob| api::batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.data.to_vec(),
                compressor: 0,
            })
            .collect();
        let count = requests.len();
        let mut request = Request::new(api::BatchUpdateBlobsRequest {
            requests,
            digest_function: 1,
            ..Default::default()
        });
        request.set_timeout(DEADLINE);
        let reply = timeout(DEADLINE, client.batch_update_blobs(request))
            .await??
            .into_inner();
        if reply.responses.len() != count
            || reply.responses.iter().zip(hits).any(|(reply, blob)| {
                reply.digest.as_ref() != Some(&blob.digest)
                    || reply.status.as_ref().is_some_and(|status| status.code != 0)
            })
        {
            return Err("owner did not acknowledge every seeded digest".into());
        }
        // Inventory expectations come from the original seed classes, never
        // from a service response. Hit and miss keys are disjoint.
        let check = query(assigned.flat_map(|blobs| {
            blobs
                .iter()
                .enumerate()
                .map(|(i, blob)| (&blob.digest, i >= PER_CLASS))
        }));
        check.call(client).await?;
        Ok(())
    }
}

fn next(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

fn query<'a>(items: impl IntoIterator<Item = (&'a api::Digest, bool)>) -> Query {
    let mut digests = Vec::new();
    let mut expected = Vec::new();
    for (digest, missing) in items {
        digests.push(digest.clone());
        if missing {
            expected.push(digest.clone());
        }
    }
    Query {
        request: api::FindMissingBlobsRequest {
            blob_digests: digests,
            digest_function: 1,
            ..Default::default()
        },
        expected,
    }
}

impl Query {
    pub async fn call(&self, client: &mut Client) -> std::result::Result<(), Status> {
        let mut request = Request::new(self.request.clone());
        request.set_timeout(DEADLINE);
        let result = timeout(DEADLINE, client.find_missing_blobs(request))
            .await
            .map_err(|_| Status::deadline_exceeded("group-load RPC timeout"))??
            .into_inner();
        verify(&self.expected, &result.missing_blob_digests)
    }
}

fn verify(expected: &[api::Digest], actual: &[api::Digest]) -> std::result::Result<(), Status> {
    if actual != expected {
        return Err(Status::data_loss(format!(
            "incorrect ordered missing digests: expected {} entries, received {}",
            expected.len(),
            actual.len(),
        )));
    }
    Ok(())
}

pub async fn connect(address: SocketAddrV4) -> Result<Client> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .tcp_nodelay(true)
        .connect_timeout(DEADLINE);
    let channel = timeout(DEADLINE, endpoint.connect()).await??;
    Ok(Client::new(channel).max_decoding_message_size(16 << 10))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn trace_has_equal_coverage_and_unique_known_hits_and_misses() {
        let trace = Trace::build().unwrap();
        let hits: BTreeSet<_> = trace
            .buckets
            .iter()
            .flat_map(|bucket| &bucket[..PER_CLASS])
            .map(|blob| &blob.digest.hash)
            .collect();
        let misses: BTreeSet<_> = trace
            .buckets
            .iter()
            .flat_map(|bucket| &bucket[PER_CLASS..])
            .map(|blob| &blob.digest.hash)
            .collect();
        assert_eq!(hits.len(), BUCKETS * PER_CLASS);
        assert_eq!(misses.len(), BUCKETS * PER_CLASS);
        assert!(hits.is_disjoint(&misses));
        for query in &trace.queries {
            assert_eq!(query.request.blob_digests.len(), ITEMS);
            assert_eq!(query.expected.len(), MISSES);
            let hashes: BTreeSet<_> = query.request.blob_digests.iter().map(|d| &d.hash).collect();
            assert_eq!(hashes.len(), ITEMS);
            let mut counts = [[0; 2]; BUCKETS];
            for digest in &query.request.blob_digests {
                let bucket =
                    usize::from(u8::from_str_radix(&digest.hash[..2], 16).unwrap()) % BUCKETS;
                let missing = misses.contains(&digest.hash);
                assert!(missing || hits.contains(&digest.hash));
                counts[bucket][usize::from(missing)] += 1;
            }
            assert_eq!(counts, [[PER_ROW_CLASS; 2]; BUCKETS]);
            assert!(
                query
                    .expected
                    .iter()
                    .all(|digest| misses.contains(&digest.hash))
            );
        }
        assert_eq!(
            trace.fingerprint(),
            "496d51bfca0e8860c1b81c78c16a71dacf3ada1329b36e186ed788bcee19c8f7"
        );
    }

    #[test]
    fn oracle_rejects_reordering_wrong_sizes_and_wrong_membership() {
        let trace = Trace::build().unwrap();
        let expected = &trace.queries[0].expected;
        assert!(verify(expected, expected).is_ok());
        assert!(verify(expected, &expected[1..]).is_err());
        let mut wrong = expected.clone();
        wrong.swap(0, 1);
        assert!(verify(expected, &wrong).is_err());
        wrong.clone_from(expected);
        wrong[0].size_bytes += 1;
        assert!(verify(expected, &wrong).is_err());
        wrong.clone_from(expected);
        wrong[0] = wrong[1].clone();
        assert!(verify(expected, &wrong).is_err());
    }
}
