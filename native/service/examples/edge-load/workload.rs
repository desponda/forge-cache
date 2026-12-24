//! Fixed per-lane RPC sequence and exact wire oracles.
use crate::{
    Result,
    local::CALL_TIMEOUT,
    wire::{
        build::bazel::remote::execution::v2::{
            ActionResult, Digest as WireDigest, GetActionResultRequest, OutputFile,
            UpdateActionResultRequest, action_cache_client::ActionCacheClient,
        },
        google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
    },
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{
    Status,
    transport::{Channel, Endpoint},
};

pub const LANES: usize = 8;
pub const OBJECT_BYTES: usize = 64 << 10;
pub const SEED: u32 = 42;
const FRAME: usize = 64 << 10;

pub struct Blob {
    key: String,
    data: Bytes,
}

impl Blob {
    fn make(random: &mut u32, id: u32) -> Self {
        let mut data = vec![0; OBJECT_BYTES];
        data[..4].copy_from_slice(&id.to_le_bytes());
        for word in data[4..].as_chunks_mut::<4>().0 {
            *random ^= *random << 13;
            *random ^= *random >> 17;
            *random ^= *random << 5;
            *word = random.to_le_bytes();
        }
        let key = format!("{:x}", Sha256::digest(&data));
        Self {
            key,
            data: Bytes::from(data),
        }
    }

    fn digest(&self) -> WireDigest {
        WireDigest {
            hash: self.key.clone(),
            size_bytes: OBJECT_BYTES as i64,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{OBJECT_BYTES}", self.key)
    }
}

struct Seeded {
    blob: Blob,
    action: WireDigest,
    expected: ActionResult,
}

pub struct Corpus {
    seeded: Vec<Seeded>,
    writes: Vec<Vec<Blob>>,
    pub cycles: usize,
}

impl Corpus {
    pub fn new(cycles: usize) -> Self {
        let mut random = SEED;
        let seeded = (0..LANES)
            .map(|lane| {
                let blob = Blob::make(&mut random, lane as u32);
                let action_bytes = format!("forge-edge-load-v1-action-{lane}");
                let action = WireDigest {
                    hash: format!("{:x}", Sha256::digest(action_bytes.as_bytes())),
                    size_bytes: action_bytes.len() as i64,
                };
                let expected = ActionResult {
                    output_files: vec![OutputFile {
                        path: format!("lane-{lane}.out"),
                        digest: Some(blob.digest()),
                        is_executable: lane % 2 == 0,
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                Seeded {
                    blob,
                    action,
                    expected,
                }
            })
            .collect();
        let writes = (0..LANES)
            .map(|lane| {
                (0..cycles)
                    .map(|cycle| Blob::make(&mut random, (LANES + lane * cycles + cycle) as u32))
                    .collect()
            })
            .collect();
        Self {
            seeded,
            writes,
            cycles,
        }
    }

    pub fn checksum(&self) -> String {
        let mut hash = Sha256::new();
        for seed in &self.seeded {
            hash.update(seed.blob.key.as_bytes());
            hash.update(seed.action.hash.as_bytes());
            hash.update(seed.expected.encode_to_vec());
        }
        for lane in &self.writes {
            for blob in lane {
                hash.update(blob.key.as_bytes());
            }
        }
        format!("{:x}", hash.finalize())
    }

    pub async fn seed(&self, authority: Channel) -> Result<()> {
        let mut client = Client::new(authority);
        for (lane, seed) in self.seeded.iter().enumerate() {
            client.write(&seed.blob, &format!("seed-{lane}")).await?;
            let reply = deadline(
                client
                    .actions
                    .update_action_result(UpdateActionResultRequest {
                        action_digest: Some(seed.action.clone()),
                        action_result: Some(seed.expected.clone()),
                        ..Default::default()
                    }),
            )
            .await?
            .into_inner();
            if reply != seed.expected {
                return Err("action update reply differs from fixture".into());
            }
        }
        Ok(())
    }

    pub async fn warm(&self, lanes: &[Channel]) -> Result<()> {
        assert_eq!(lanes.len(), LANES);
        for (channel, corpus) in lanes.iter().zip(&self.seeded) {
            let mut client = Client::new(channel.clone());
            client.read(&corpus.blob).await?;
            client.action(corpus).await?;
        }
        Ok(())
    }
}

pub fn lane_endpoint(lane: usize, endpoints: usize) -> usize {
    lane % endpoints
}

pub async fn connect(address: std::net::SocketAddrV4) -> Result<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(CALL_TIMEOUT)
        .tcp_nodelay(true);
    Ok(timeout(CALL_TIMEOUT, endpoint.connect()).await??)
}

async fn deadline<T>(
    call: impl Future<Output = std::result::Result<T, Status>>,
) -> std::result::Result<T, Status> {
    timeout(CALL_TIMEOUT, call)
        .await
        .map_err(|_| Status::deadline_exceeded("edge-load RPC deadline"))?
}

struct Client {
    blobs: ByteStreamClient<Channel>,
    actions: ActionCacheClient<Channel>,
}

impl Client {
    fn new(channel: Channel) -> Self {
        Self {
            blobs: ByteStreamClient::new(channel.clone()).max_decoding_message_size(FRAME + 16),
            actions: ActionCacheClient::new(channel).max_decoding_message_size(4096),
        }
    }

    async fn write(&mut self, blob: &Blob, upload: &str) -> std::result::Result<(), Status> {
        let request = WriteRequest {
            resource_name: format!("uploads/{upload}/{}", blob.resource()),
            finish_write: true,
            data: blob.data.to_vec(),
            ..Default::default()
        };
        let mut request = tonic::Request::new(tokio_stream::iter([request]));
        request.set_timeout(CALL_TIMEOUT);
        let reply = deadline(self.blobs.write(request)).await?.into_inner();
        if reply.committed_size != OBJECT_BYTES as i64 {
            return Err(Status::data_loss("wrong committed byte count"));
        }
        Ok(())
    }

    async fn read(&mut self, blob: &Blob) -> std::result::Result<(), Status> {
        deadline(async {
            let mut input = self
                .blobs
                .read(ReadRequest {
                    resource_name: blob.resource(),
                    ..Default::default()
                })
                .await?
                .into_inner();
            let mut received = 0;
            while let Some(frame) = input.message().await? {
                received = check_frame(&blob.data, received, &frame.data)?;
            }
            if received != blob.data.len() {
                return Err(Status::data_loss("short ByteStream response"));
            }
            Ok(())
        })
        .await
    }

    async fn action(&mut self, seed: &Seeded) -> std::result::Result<(), Status> {
        let reply = deadline(self.actions.get_action_result(GetActionResultRequest {
            action_digest: Some(seed.action.clone()),
            ..Default::default()
        }))
        .await?
        .into_inner();
        if reply != seed.expected {
            return Err(Status::data_loss("wrong action result"));
        }
        Ok(())
    }
}

fn check_frame(expected: &[u8], offset: usize, frame: &[u8]) -> std::result::Result<usize, Status> {
    let end = offset + frame.len();
    if frame.is_empty() || frame.len() > FRAME || expected.get(offset..end) != Some(frame) {
        return Err(Status::data_loss("wrong ByteStream response bytes"));
    }
    Ok(end)
}

#[derive(Clone, Copy)]
pub enum Op {
    Write,
    ReadBack,
    SeededRead,
    ActionLookup,
}

impl Op {
    pub const ALL: [Self; 4] = [
        Self::Write,
        Self::ReadBack,
        Self::SeededRead,
        Self::ActionLookup,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Write => "write",
            Self::ReadBack => "writeReadBack",
            Self::SeededRead => "seededRead",
            Self::ActionLookup => "actionLookup",
        }
    }
}

pub struct Sample {
    pub endpoint: usize,
    pub op: Op,
    pub elapsed: Duration,
    pub error: Option<(String, String)>,
}

async fn sample(
    endpoint: usize,
    op: Op,
    call: impl Future<Output = std::result::Result<(), Status>>,
) -> Sample {
    let started = Instant::now();
    let error = call
        .await
        .err()
        .map(|error| (format!("{:?}", error.code()), error.message().to_owned()));
    Sample {
        endpoint,
        op,
        elapsed: started.elapsed(),
        error,
    }
}

pub async fn measure(
    corpus: &Arc<Corpus>,
    lanes: Vec<Channel>,
    endpoints: usize,
) -> Result<Vec<Sample>> {
    assert_eq!(lanes.len(), LANES);
    let mut active = JoinSet::new();
    for (lane, channel) in lanes.into_iter().enumerate() {
        let corpus = corpus.clone();
        let endpoint = lane_endpoint(lane, endpoints);
        active.spawn(async move {
            let mut client = Client::new(channel);
            let mut samples = Vec::with_capacity(corpus.cycles * Op::ALL.len());
            let seed = &corpus.seeded[lane];
            for (cycle, blob) in corpus.writes[lane].iter().enumerate() {
                let upload = format!("lane-{lane}-cycle-{cycle}");
                samples.push(sample(endpoint, Op::Write, client.write(blob, &upload)).await);
                samples.push(sample(endpoint, Op::ReadBack, client.read(blob)).await);
                samples.push(sample(endpoint, Op::SeededRead, client.read(&seed.blob)).await);
                samples.push(sample(endpoint, Op::ActionLookup, client.action(seed)).await);
            }
            samples
        });
    }
    let mut samples = Vec::with_capacity(LANES * corpus.cycles * Op::ALL.len());
    while let Some(lane) = active.join_next().await {
        samples.extend(lane?);
    }
    Ok(samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_oracle_rejects_corruption_and_excess() {
        assert_eq!(check_frame(b"binary", 2, b"na").unwrap(), 4);
        assert!(check_frame(b"binary", 2, b"Na").is_err());
        assert!(check_frame(b"binary", 6, b"!").is_err());
        assert!(check_frame(b"binary", 2, b"").is_err());
    }

    #[test]
    fn fixed_corpus_and_balanced_lanes() {
        let corpus = Corpus::new(2);
        assert_eq!(
            corpus.checksum(),
            "6f04abfb93457364ae0f0e62baac7fcc996bfc8ad78d34a800a36d24e15e75de"
        );
        let keys: std::collections::BTreeSet<_> = corpus
            .seeded
            .iter()
            .map(|s| &s.blob.key)
            .chain(corpus.writes.iter().flatten().map(|b| &b.key))
            .collect();
        assert_eq!(keys.len(), LANES * 3);
        for endpoints in [1, 2, 4] {
            for endpoint in 0..endpoints {
                assert_eq!(
                    (0..LANES)
                        .filter(|&lane| lane_endpoint(lane, endpoints) == endpoint)
                        .count(),
                    LANES / endpoints
                );
            }
        }
    }
}
