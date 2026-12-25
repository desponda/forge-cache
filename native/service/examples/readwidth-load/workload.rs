//! Balanced BatchReadBlobs requests and an exact positional oracle.
use crate::{Result, api};
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    net::SocketAddrV4,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub const ITEMS: usize = 32;
pub const TRACE_ROWS: usize = 32;
pub const HITS: usize = 24;
pub const SEED: u32 = 42;
const BUCKETS: usize = 4;
const STORED: usize = 12;
const ABSENT: usize = 4;
const RPC: Duration = Duration::from_secs(4);
type Call<T> = std::result::Result<T, Status>;
pub type Client = ContentAddressableStorageClient<Channel>;

#[derive(Clone, Copy)]
pub enum Shape {
    Unique,
    Repeated,
}

impl Shape {
    pub fn name(self) -> &'static str {
        match self {
            Self::Unique => "unique",
            Self::Repeated => "repeated",
        }
    }
}

#[derive(Clone)]
struct Expected {
    digest: api::Digest,
    data: Option<Bytes>,
}

pub struct Fixture {
    buckets: [Vec<Expected>; BUCKETS],
}

pub struct Trace {
    pub queries: Vec<Query>,
    refusals: Arc<AtomicUsize>,
}

pub struct Query {
    request: api::BatchReadBlobsRequest,
    expected: Vec<Expected>,
    refusals: Arc<AtomicUsize>,
}

impl Fixture {
    pub fn build(bytes: usize) -> Result<Self> {
        let mut buckets: [Vec<Expected>; BUCKETS] = std::array::from_fn(|_| Vec::new());
        for nonce in 0..4096u32 {
            let mut state = SEED.wrapping_add(nonce);
            let mut data = vec![0; bytes];
            data[..4].copy_from_slice(&nonce.to_le_bytes());
            for word in data[4..].as_chunks_mut::<4>().0 {
                *word = next(&mut state).to_le_bytes();
            }
            let hash = Sha256::digest(&data);
            let bucket = &mut buckets[usize::from(hash[0]) % BUCKETS];
            if bucket.len() == STORED + ABSENT {
                continue;
            }
            bucket.push(Expected {
                digest: api::Digest {
                    hash: format!("{hash:x}"),
                    size_bytes: bytes as i64,
                },
                data: (bucket.len() < STORED).then(|| Bytes::from(data)),
            });
            if buckets.iter().all(|bucket| bucket.len() == STORED + ABSENT) {
                return Ok(Self { buckets });
            }
        }
        Err("fixture could not fill all placement buckets".into())
    }

    pub fn trace(&self, shape: Shape) -> Trace {
        let refusals = Arc::new(AtomicUsize::new(0));
        let mut random = SEED;
        let queries = (0..TRACE_ROWS)
            .map(|row| {
                let mut expected = Vec::with_capacity(ITEMS);
                for (bucket, blobs) in self.buckets.iter().enumerate() {
                    let start = (row + bucket * 3) % STORED;
                    let missing = (row + bucket) % ABSENT;
                    for i in 0..6 {
                        let advance = match shape {
                            Shape::Unique => i,
                            Shape::Repeated => i % 2,
                        };
                        expected.push(blobs[(start + advance) % STORED].clone());
                    }
                    expected.push(blobs[STORED + missing].clone());
                    let other = match shape {
                        Shape::Unique => (missing + 1) % ABSENT,
                        Shape::Repeated => missing,
                    };
                    expected.push(blobs[STORED + other].clone());
                }
                // Vary positions without tying the caller's order to shard order.
                for last in (1..expected.len()).rev() {
                    expected.swap(last, next(&mut random) as usize % (last + 1));
                }
                Query::new(expected, refusals.clone())
            })
            .collect();
        Trace { queries, refusals }
    }

    pub async fn seed(&self, client: &mut Client, groups: usize, group: usize) -> Result<()> {
        let expected: Vec<_> = self
            .buckets
            .iter()
            .enumerate()
            .filter(|(bucket, _)| bucket % groups == group)
            .flat_map(|(_, entries)| entries.iter().cloned())
            .collect();
        let seeds: Vec<_> = expected
            .iter()
            .filter_map(|entry| {
                let data = entry.data.as_ref()?;
                Some(api::batch_update_blobs_request::Request {
                    digest: Some(entry.digest.clone()),
                    data: data.to_vec(),
                    compressor: 0,
                })
            })
            .collect();
        let response = rpc(
            client.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                requests: seeds.clone(),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await?
        .into_inner();
        if response.responses.len() != seeds.len()
            || response.responses.iter().zip(seeds).any(|(actual, seed)| {
                actual.digest != seed.digest
                    || actual
                        .status
                        .as_ref()
                        .is_some_and(|status| status.code != 0)
            })
        {
            return Err("owner did not acknowledge every seed item".into());
        }
        Query::new(expected, Arc::default()).call(client).await?;
        Ok(())
    }

    pub async fn verify_lengths(&self, client: &mut Client) -> Result<()> {
        let expected = self
            .buckets
            .iter()
            .flat_map(|bucket| {
                let hit = bucket[0].clone();
                let mut wrong = hit.clone();
                // Keep the digest hash, but change its length and expect a miss.
                wrong.digest.size_bytes += 1;
                wrong.data = None;
                [hit.clone(), wrong, hit]
            })
            .collect();
        Query::new(expected, Arc::default()).call(client).await?;
        Ok(())
    }
}

impl Trace {
    pub fn fingerprint(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"forge-readwidth-load-v1");
        for query in &self.queries {
            for entry in &query.expected {
                hash.update(entry.digest.hash.as_bytes());
                hash.update(entry.digest.size_bytes.to_le_bytes());
                hash.update([u8::from(entry.data.is_some())]);
            }
        }
        format!("{:x}", hash.finalize())
    }

    pub fn take_item_refusals(&self) -> usize {
        self.refusals.swap(0, Ordering::Relaxed)
    }
}

impl Query {
    fn new(expected: Vec<Expected>, refusals: Arc<AtomicUsize>) -> Self {
        let request = api::BatchReadBlobsRequest {
            digests: expected.iter().map(|item| item.digest.clone()).collect(),
            digest_function: 1,
            ..Default::default()
        };
        Self {
            request,
            expected,
            refusals,
        }
    }

    pub async fn call(&self, client: &mut Client) -> Call<()> {
        let reply = rpc(client.batch_read_blobs(request(self.request.clone())))
            .await?
            .into_inner();
        let refused = verify(&self.expected, &reply.responses)?;
        if refused > 0 {
            self.refusals.fetch_add(refused, Ordering::Relaxed);
            return Err(Status::resource_exhausted("batch contained refused items"));
        }
        Ok(())
    }
}

fn verify(
    expected: &[Expected],
    actual: &[api::batch_read_blobs_response::Response],
) -> Call<usize> {
    if expected.len() != actual.len() {
        return Err(Status::data_loss(
            "wrong BatchReadBlobs response multiplicity",
        ));
    }
    let mut refused = 0;
    let mut other = None;
    for (expected, actual) in expected.iter().zip(actual) {
        if actual.digest.as_ref() != Some(&expected.digest) || actual.compressor != 0 {
            return Err(Status::data_loss(
                "wrong response digest order, length or compressor",
            ));
        }
        let code = actual
            .status
            .as_ref()
            .map_or(Code::Ok, |status| Code::from_i32(status.code));
        match code {
            Code::Ok if expected.data.as_deref() == Some(actual.data.as_ref()) => {}
            Code::NotFound if expected.data.is_none() && actual.data.is_empty() => {}
            Code::ResourceExhausted if actual.data.is_empty() => refused += 1,
            Code::Ok | Code::NotFound => {
                return Err(Status::data_loss(
                    "wrong BatchReadBlobs item bytes or status",
                ));
            }
            code if actual.data.is_empty() => {
                other.get_or_insert(code);
            }
            _ => {
                return Err(Status::data_loss(
                    "failed BatchReadBlobs item included data",
                ));
            }
        }
    }
    if let Some(code) = other {
        return Err(Status::new(code, "unexpected BatchReadBlobs item failure"));
    }
    Ok(refused)
}

fn next(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn rpc<T>(call: impl Future<Output = Call<T>>) -> Call<T> {
    timeout(RPC, call)
        .await
        .map_err(|_| Status::deadline_exceeded("readwidth-load client deadline"))?
}

pub async fn connect(address: SocketAddrV4) -> Result<Client> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .tcp_nodelay(true)
        .connect_timeout(RPC);
    Ok(Client::new(timeout(RPC, endpoint.connect()).await??).max_decoding_message_size(4 << 20))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn traces_have_equal_wire_counts_and_balanced_placement() {
        let fixture = Fixture::build(128).unwrap();
        for (shape, unique) in [(Shape::Unique, 32), (Shape::Repeated, 12)] {
            for query in fixture.trace(shape).queries {
                let keys: BTreeSet<_> = query
                    .expected
                    .iter()
                    .map(|entry| &entry.digest.hash)
                    .collect();
                assert_eq!(query.expected.len(), ITEMS);
                assert_eq!(
                    query
                        .expected
                        .iter()
                        .filter(|entry| entry.data.is_some())
                        .count(),
                    HITS
                );
                assert_eq!(keys.len(), unique);
                let mut per_bucket = [[0; 2]; BUCKETS];
                for item in query.expected {
                    let first = u8::from_str_radix(&item.digest.hash[..2], 16).unwrap();
                    per_bucket[usize::from(first) % BUCKETS][usize::from(item.data.is_some())] += 1;
                }
                assert_eq!(per_bucket, [[2, 6]; BUCKETS]);
            }
        }
    }

    #[test]
    fn oracle_checks_nonrefused_items_even_in_a_refused_batch() {
        let fixture = Fixture::build(128).unwrap();
        let trace = fixture.trace(Shape::Repeated);
        let expected = &trace.queries[0].expected;
        let mut actual: Vec<_> = expected
            .iter()
            .map(|item| api::batch_read_blobs_response::Response {
                digest: Some(item.digest.clone()),
                data: item.data.clone().unwrap_or_default(),
                status: item
                    .data
                    .is_none()
                    .then(|| crate::wire::google::rpc::Status {
                        code: Code::NotFound as i32,
                        ..Default::default()
                    }),
                compressor: 0,
            })
            .collect();
        assert_eq!(verify(expected, &actual).unwrap(), 0);
        let hit = expected
            .iter()
            .position(|item| item.data.is_some())
            .unwrap();
        let original = actual[hit].data.clone();
        let mut damaged = original.to_vec();
        damaged[0] ^= 1;
        actual[hit].data = Bytes::from(damaged);
        assert_eq!(
            verify(expected, &actual).unwrap_err().code(),
            Code::DataLoss
        );
        actual[hit].data = original;
        actual[0].status = Some(crate::wire::google::rpc::Status {
            code: Code::ResourceExhausted as i32,
            ..Default::default()
        });
        actual[0].data = Bytes::new();
        assert_eq!(verify(expected, &actual).unwrap(), 1);
        actual[1].digest.as_mut().unwrap().size_bytes += 1;
        assert_eq!(
            verify(expected, &actual).unwrap_err().code(),
            Code::DataLoss
        );
        assert!(verify(expected, &actual[1..]).is_err());
    }
}
