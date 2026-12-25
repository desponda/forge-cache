//! Fixed placement-aware writes and direct exact-byte verification.
use crate::{
    Result,
    wire::{
        build::bazel::remote::execution::v2::{
            Digest as WireDigest, FindMissingBlobsRequest,
            content_addressable_storage_client::ContentAddressableStorageClient,
        },
        google::bytestream::{
            QueryWriteStatusRequest, ReadRequest, WriteRequest,
            byte_stream_client::ByteStreamClient,
        },
    },
};
use prost::bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    net::SocketAddrV4,
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub const LANES: usize = 4;
pub const BYTES: usize = 32 << 10;
pub const SEED: u32 = 42;
const RPC_LIMIT: Duration = Duration::from_secs(5);
const FRAME: usize = 64 << 10;
type Call<T> = std::result::Result<T, Status>;
pub type Client = ByteStreamClient<Channel>;

#[derive(Clone)]
pub struct Blob {
    pub id: usize,
    group: usize,
    key: [u8; 32],
    data: Bytes,
}

impl Blob {
    pub fn group(&self) -> usize {
        self.group
    }

    fn resource(&self) -> String {
        let digest: sha2::digest::Output<Sha256> = self.key.into();
        format!("blobs/{digest:x}/{BYTES}")
    }

    fn upload_name(&self) -> String {
        format!("uploads/rejoin-{}/{}", self.id, self.resource())
    }
}

pub fn corpus(calls: usize) -> Result<[Vec<Blob>; 3]> {
    let mut state = SEED;
    let mut phases = std::array::from_fn(|_| Vec::with_capacity(calls));
    for (phase, blobs) in phases.iter_mut().enumerate() {
        for position in 0..calls {
            let id = phase * calls + position;
            let group = (position / LANES + position % LANES) % 2;
            let mut data = vec![0; BYTES];
            data[..4].copy_from_slice(&(id as u32).to_le_bytes());
            for word in data[8..].as_chunks_mut::<4>().0 {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                *word = state.to_le_bytes();
            }
            let key = (0..64u32)
                .find_map(|nonce| {
                    data[4..8].copy_from_slice(&nonce.to_le_bytes());
                    let key: [u8; 32] = Sha256::digest(&data).into();
                    (usize::from(key[0]) % 2 == group).then_some(key)
                })
                .ok_or("could not place deterministic fixture object")?;
            blobs.push(Blob {
                id,
                group,
                key,
                data: Bytes::from(data),
            });
        }
    }
    Ok(phases)
}

pub fn fingerprint(phases: &[Vec<Blob>; 3]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"forge-rejoin-load-v1");
    for blob in phases.iter().flatten() {
        digest.update(blob.key);
    }
    format!("{:x}", digest.finalize())
}

async fn channel(address: SocketAddrV4) -> Result<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .tcp_nodelay(true)
        .connect_timeout(RPC_LIMIT);
    Ok(timeout(RPC_LIMIT, endpoint.connect()).await??)
}

fn streams(channel: Channel) -> Client {
    Client::new(channel).max_decoding_message_size(FRAME + 32)
}

pub async fn connect(address: SocketAddrV4) -> Result<Client> {
    Ok(streams(channel(address).await?))
}

pub async fn warmed_client(address: SocketAddrV4, probes: &[Blob]) -> Result<Client> {
    let channel = channel(address).await?;
    let mut cas =
        ContentAddressableStorageClient::new(channel.clone()).max_decoding_message_size(4096);
    let expected: Vec<_> = probes
        .iter()
        .map(|blob| {
            let hash: sha2::digest::Output<Sha256> = blob.key.into();
            WireDigest {
                hash: format!("{hash:x}"),
                size_bytes: BYTES as i64,
            }
        })
        .collect();
    let reply = rpc(cas.find_missing_blobs(request(FindMissingBlobsRequest {
        blob_digests: expected.clone(),
        digest_function: 1,
        ..Default::default()
    })))
    .await?
    .into_inner();
    if reply.missing_blob_digests != expected {
        return Err("warmup expected both unused fixture digests to be missing".into());
    }
    Ok(streams(channel))
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC_LIMIT);
    request
}

async fn rpc<T>(future: impl Future<Output = Call<T>>) -> Call<T> {
    timeout(RPC_LIMIT, future)
        .await
        .map_err(|_| Status::deadline_exceeded("rejoin-load client deadline"))?
}

async fn upload(client: &mut Client, blob: &Blob) -> Call<()> {
    let frames = tokio_stream::iter([WriteRequest {
        resource_name: blob.upload_name(),
        finish_write: true,
        data: blob.data.to_vec(),
        ..Default::default()
    }]);
    let result = rpc(client.write(request(frames))).await?.into_inner();
    if result.committed_size != BYTES as i64 {
        return Err(Status::data_loss("wrong committed upload size"));
    }
    Ok(())
}

pub async fn confirm(client: &mut Client, blob: &Blob) -> Call<()> {
    let result = rpc(client.query_write_status(request(QueryWriteStatusRequest {
        resource_name: blob.upload_name(),
    })))
    .await?
    .into_inner();
    if !result.complete || result.committed_size != BYTES as i64 {
        return Err(Status::data_loss(
            "degraded status differed from the acknowledgement",
        ));
    }
    Ok(())
}

pub async fn read_exact(client: &mut Client, blob: &Blob) -> Call<()> {
    rpc(async {
        let mut body = client
            .read(request(ReadRequest {
                resource_name: blob.resource(),
                ..Default::default()
            }))
            .await?
            .into_inner();
        let mut offset = 0;
        while let Some(frame) = body.message().await? {
            offset = check_frame(&blob.data, offset, &frame.data)?;
        }
        if offset != BYTES {
            return Err(Status::data_loss("short direct replica read"));
        }
        Ok(())
    })
    .await
}

fn check_frame(expected: &[u8], offset: usize, frame: &[u8]) -> Call<usize> {
    let end = offset + frame.len();
    if frame.is_empty() || frame.len() > FRAME || expected.get(offset..end) != Some(frame) {
        return Err(Status::data_loss("incorrect direct replica bytes"));
    }
    Ok(end)
}

struct Sample {
    blob: Blob,
    lane: usize,
    code: Code,
    elapsed: Duration,
    completed: Instant,
}

pub struct Phase {
    samples: Vec<Sample>,
    elapsed: Duration,
}

pub async fn measure(clients: &[Client; LANES], blobs: &[Blob]) -> Result<Phase> {
    let mut workers = JoinSet::new();
    let started = Instant::now();
    for (lane, mut client) in clients.iter().cloned().enumerate() {
        let work: Vec<_> = blobs.iter().skip(lane).step_by(LANES).cloned().collect();
        workers.spawn(async move {
            let mut samples = Vec::with_capacity(work.len());
            for blob in work {
                let start = Instant::now();
                let code = upload(&mut client, &blob)
                    .await
                    .map_or_else(|e| e.code(), |_| Code::Ok);
                let completed = Instant::now();
                samples.push(Sample {
                    blob,
                    lane,
                    code,
                    elapsed: completed - start,
                    completed,
                });
            }
            samples
        });
    }
    let mut samples = Vec::with_capacity(blobs.len());
    while let Some(lane) = workers.join_next().await {
        samples.extend(lane?);
    }
    Ok(Phase {
        samples,
        elapsed: started.elapsed(),
    })
}

impl Phase {
    pub fn completed_before(&self, time: Instant) -> usize {
        self.samples
            .iter()
            .filter(|sample| sample.completed < time)
            .count()
    }

    pub fn acknowledged(&self) -> impl Iterator<Item = &Blob> {
        self.samples
            .iter()
            .filter(|s| s.code == Code::Ok)
            .map(|s| &s.blob)
    }

    pub fn degraded_probe(&self, edge: usize) -> Option<&Blob> {
        self.samples
            .iter()
            .find(|s| s.code == Code::Ok && s.blob.group() == 0 && s.lane % 2 == edge)
            .map(|s| &s.blob)
    }

    pub fn passed(&self, expected: usize) -> bool {
        self.samples.len() == expected
            && self
                .samples
                .iter()
                .all(|s| s.code == Code::Ok || is_refusal(s.code))
            && (0..2).all(|edge| {
                (0..2).all(|group| {
                    self.samples.iter().any(|s| {
                        s.lane % 2 == edge && s.blob.group() == group && s.code == Code::Ok
                    })
                })
            })
    }

    pub fn report(&self) -> Value {
        let mut outcomes = BTreeMap::new();
        let mut by_edge_group = [[0; 2]; 2];
        for sample in &self.samples {
            *outcomes
                .entry(format!("{:?}", sample.code))
                .or_insert(0usize) += 1;
            if sample.code == Code::Ok {
                by_edge_group[sample.lane % 2][sample.blob.group()] += 1;
            }
        }
        let seconds = self.elapsed.as_secs_f64();
        let acknowledged = self.acknowledged().count();
        json!({
            "attempted":self.samples.len(),
            "acknowledged":acknowledged,
            "acknowledgedByEdgeAndGroup":by_edge_group,
            "admissionRefusals":self.samples.iter().filter(|s| s.code == Code::ResourceExhausted).count(),
            "availabilityRefusals":self.samples.iter().filter(|s| matches!(s.code, Code::Unavailable | Code::DeadlineExceeded)).count(),
            "otherErrors":self.samples.iter().filter(|s| s.code != Code::Ok && !is_refusal(s.code)).count(),
            "codes":outcomes, "seconds":seconds,
            "attemptsPerSecond":self.samples.len() as f64 / seconds,
            "acknowledgedPerSecond":acknowledged as f64 / seconds,
            "acknowledgedMiBPerSecond":(acknowledged * BYTES) as f64 / (1 << 20) as f64 / seconds,
            "attemptP99Ms":p99(self.samples.iter().map(|s| s.elapsed)),
            "acknowledgedP99Ms":p99(self.samples.iter().filter(|s| s.code == Code::Ok).map(|s| s.elapsed)),
        })
    }
}

fn is_refusal(code: Code) -> bool {
    matches!(
        code,
        Code::ResourceExhausted | Code::Unavailable | Code::DeadlineExceeded
    )
}

fn p99(values: impl Iterator<Item = Duration>) -> Option<f64> {
    let mut values: Vec<_> = values.collect();
    values.sort_unstable();
    (values.len() * 99)
        .div_ceil(100)
        .checked_sub(1)
        .map(|index| values[index].as_secs_f64() * 1000.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn all_phases_use_unique_objects_and_each_lane_exercises_both_groups() {
        for size in [8, 32] {
            let corpus = corpus(size).unwrap();
            let hashes: BTreeSet<_> = corpus.iter().flatten().map(|blob| blob.key).collect();
            assert_eq!(hashes.len(), size * 3);
            for phase in corpus {
                for lane in 0..LANES {
                    let groups: BTreeSet<_> = phase
                        .iter()
                        .skip(lane)
                        .step_by(LANES)
                        .map(|blob| {
                            assert_eq!(blob.key, <[u8; 32]>::from(Sha256::digest(&blob.data)));
                            assert_eq!(usize::from(blob.key[0]) % 2, blob.group());
                            blob.group()
                        })
                        .collect();
                    assert_eq!(groups, BTreeSet::from([0, 1]));
                }
            }
        }
    }

    #[test]
    fn direct_replica_oracle_and_status_classes() {
        assert_eq!(check_frame(b"abcdef", 2, b"cd").unwrap(), 4);
        assert!(check_frame(b"abcdef", 2, b"Cd").is_err());
        assert!(check_frame(b"abcdef", 5, b"fg").is_err());
        assert!(check_frame(b"abcdef", 3, b"").is_err());
        assert!(is_refusal(Code::ResourceExhausted));
        assert!(is_refusal(Code::Unavailable));
        assert!(!is_refusal(Code::DataLoss));
        assert_eq!(
            p99([Duration::from_millis(2), Duration::from_millis(7)].into_iter()),
            Some(7.0)
        );
    }
}
