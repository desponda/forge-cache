//! Deterministic objects and independent ByteStream and ActionCache oracles.
use crate::{
    Result,
    wire::{
        build::bazel::remote::execution::v2::{
            ActionResult, Digest as WireDigest, GetActionResultRequest, OutputFile,
            UpdateActionResultRequest, action_cache_client::ActionCacheClient,
        },
        google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
    },
};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    net::SocketAddrV4,
    ops::Range,
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};

pub const SLICE: usize = 4096;
pub const FRAME: usize = 64 << 10;
pub const SEED: u32 = 42;
const CALL_LIMIT: Duration = Duration::from_secs(24);
const CONNECT_LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
pub enum Phase {
    Cold,
    Warm,
    Publish,
    Lookup,
}

impl Phase {
    pub const ALL: [Self; 4] = [Self::Cold, Self::Warm, Self::Publish, Self::Lookup];

    pub fn name(self) -> &'static str {
        match self {
            Self::Cold => "cold_slice",
            Self::Warm => "warm_slice",
            Self::Publish => "action_publish",
            Self::Lookup => "action_lookup",
        }
    }
}

#[derive(Clone, Copy)]
pub struct Profile {
    pub bytes: usize,
    pub lanes: usize,
    pub warm_rounds: usize,
}

impl Profile {
    pub fn new(quick: bool) -> Self {
        if quick {
            Self {
                bytes: 4 << 20,
                lanes: 2,
                warm_rounds: 2,
            }
        } else {
            Self {
                bytes: 16 << 20,
                lanes: 4,
                warm_rounds: 8,
            }
        }
    }

    pub fn calls(self, phase: Phase) -> usize {
        self.lanes
            * if matches!(phase, Phase::Warm) {
                self.warm_rounds
            } else {
                1
            }
    }
}

#[derive(Clone)]
pub struct Blob {
    id: usize,
    key: [u8; 32],
    data: Bytes,
}

impl Blob {
    fn digest(&self) -> WireDigest {
        let key: sha2::digest::Output<Sha256> = self.key.into();
        WireDigest {
            hash: format!("{key:x}"),
            size_bytes: self.data.len() as i64,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest().hash, self.data.len())
    }

    fn action_key(&self) -> WireDigest {
        let name = format!("forge-router-memory-v1-{}", self.id);
        WireDigest {
            hash: format!("{:x}", Sha256::digest(name.as_bytes())),
            size_bytes: name.len() as i64,
        }
    }

    fn action(&self) -> ActionResult {
        ActionResult {
            output_files: vec![OutputFile {
                path: format!("large-output-{}", self.id),
                digest: Some(self.digest()),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn slice(&self) -> Range<usize> {
        let start = self.data.len() / 2 + (self.id + 1) * SLICE;
        start..start + SLICE
    }

    fn frames(&self) -> impl Iterator<Item = WriteRequest> + use<> {
        let upload = format!("uploads/router-memory-{}/{}", self.id, self.resource());
        let data = self.data.clone();
        (0..data.len()).step_by(FRAME).map(move |offset| {
            let end = (offset + FRAME).min(data.len());
            WriteRequest {
                resource_name: if offset == 0 {
                    upload.clone()
                } else {
                    String::new()
                },
                write_offset: offset as i64,
                finish_write: end == data.len(),
                data: data[offset..end].to_vec(),
            }
        })
    }
}

pub fn corpus(profile: Profile) -> Result<Vec<Blob>> {
    let mut random = SEED;
    let mut slots = BTreeSet::new();
    let mut blobs = Vec::with_capacity(profile.lanes);
    for id in 0..profile.lanes {
        let mut data = vec![0; profile.bytes];
        for word in data[4..].as_chunks_mut::<4>().0 {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            *word = random.to_le_bytes();
        }

        // Match the documented router slot selector. Avoid collisions so the
        // warm control keeps every primed proof through the measured burst.
        let key = (0..32u32)
            .find_map(|nonce| {
                data[..4].copy_from_slice(&nonce.to_le_bytes());
                let key: [u8; 32] = Sha256::digest(&data).into();
                slots.insert(key[0]).then_some(key)
            })
            .ok_or("could not reserve a distinct router proof slot")?;
        blobs.push(Blob {
            id,
            key,
            data: Bytes::from(data),
        });
    }
    Ok(blobs)
}

pub fn fingerprint(blobs: &[Blob], profile: Profile) -> String {
    let mut hash = Sha256::new();
    hash.update(b"forge-router-memory-v1");
    hash.update((profile.warm_rounds as u64).to_le_bytes());
    for blob in blobs {
        hash.update(blob.key);
        hash.update((blob.slice().start as u64).to_le_bytes());
        hash.update((blob.slice().end as u64).to_le_bytes());
    }
    format!("{:x}", hash.finalize())
}

pub async fn connect(address: SocketAddrV4) -> Result<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .tcp_nodelay(true)
        .connect_timeout(CONNECT_LIMIT);
    Ok(timeout(CONNECT_LIMIT, endpoint.connect()).await??)
}

type Call<T> = std::result::Result<T, Status>;

async fn deadline<T>(future: impl Future<Output = Call<T>>) -> Call<T> {
    timeout(CALL_LIMIT, future)
        .await
        .map_err(|_| Status::deadline_exceeded("router-memory RPC timed out"))?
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

    async fn upload(&mut self, blob: &Blob) -> Call<()> {
        let mut request = Request::new(tokio_stream::iter(blob.frames()));
        request.set_timeout(CALL_LIMIT);
        let response = deadline(self.blobs.write(request)).await?.into_inner();
        if response.committed_size != blob.data.len() as i64 {
            return Err(Status::data_loss("wrong seed acknowledgement"));
        }
        Ok(())
    }

    async fn read(&mut self, blob: &Blob, range: Range<usize>) -> Call<()> {
        let offset = range.start as i64;
        let limit = range.len() as i64;
        let complete = range.start == 0 && range.end == blob.data.len();
        let expected = &blob.data[range];
        deadline(async {
            let mut request = Request::new(ReadRequest {
                resource_name: blob.resource(),
                read_offset: offset,
                read_limit: if complete { 0 } else { limit },
            });
            request.set_timeout(CALL_LIMIT);
            let mut input = self.blobs.read(request).await?.into_inner();
            let mut received = 0;
            while let Some(response) = input.message().await? {
                received = verify_frame(expected, received, &response.data)?;
            }
            if received != expected.len() {
                return Err(Status::data_loss("short ByteStream response"));
            }
            Ok(())
        })
        .await
    }

    async fn action(&mut self, blob: &Blob, publish: bool) -> Call<()> {
        let expected = blob.action();
        let result = if publish {
            let mut request = Request::new(UpdateActionResultRequest {
                action_digest: Some(blob.action_key()),
                action_result: Some(expected.clone()),
                ..Default::default()
            });
            request.set_timeout(CALL_LIMIT);
            deadline(self.actions.update_action_result(request)).await?
        } else {
            let mut request = Request::new(GetActionResultRequest {
                action_digest: Some(blob.action_key()),
                ..Default::default()
            });
            request.set_timeout(CALL_LIMIT);
            deadline(self.actions.get_action_result(request)).await?
        }
        .into_inner();
        if result != expected {
            return Err(Status::data_loss("wrong action result"));
        }
        Ok(())
    }
}

fn verify_frame(expected: &[u8], cursor: usize, frame: &[u8]) -> Call<usize> {
    let end = cursor + frame.len();
    if frame.is_empty() || frame.len() > FRAME || expected.get(cursor..end) != Some(frame) {
        return Err(Status::data_loss("wrong ByteStream response bytes"));
    }
    Ok(end)
}

pub async fn seed_owner(address: SocketAddrV4, blobs: &[Blob]) -> Result<()> {
    let mut client = Client::new(connect(address).await?);
    for blob in blobs {
        client.upload(blob).await?;
        client.read(blob, 0..blob.data.len()).await?;
    }
    Ok(())
}

pub async fn seed_actions(address: SocketAddrV4, blobs: &[Blob]) -> Result<()> {
    let mut client = Client::new(connect(address).await?);
    for blob in blobs {
        client.action(blob, true).await?;
    }
    Ok(())
}

pub async fn check_actions(address: SocketAddrV4, blobs: &[Blob]) -> Result<()> {
    let mut client = Client::new(connect(address).await?);
    for blob in blobs {
        client.action(blob, false).await?;
    }
    Ok(())
}

pub async fn prime(channel: Channel, blobs: &[Blob]) -> Result<()> {
    let mut client = Client::new(channel);
    for blob in blobs {
        client.read(blob, blob.slice()).await?;
    }
    Ok(())
}

pub struct Sample {
    pub lane: usize,
    pub elapsed: Duration,
    pub error: Option<(String, String)>,
}

pub async fn measure(
    phase: Phase,
    profile: Profile,
    channels: Vec<Channel>,
    blobs: &[Blob],
) -> Result<Vec<Sample>> {
    assert_eq!(channels.len(), blobs.len());
    let mut requests = JoinSet::new();
    let rounds = if matches!(phase, Phase::Warm) {
        profile.warm_rounds
    } else {
        1
    };
    for (channel, blob) in channels.into_iter().zip(blobs.iter().cloned()) {
        requests.spawn(async move {
            let mut client = Client::new(channel);
            let mut samples = Vec::with_capacity(rounds);
            for _ in 0..rounds {
                let started = Instant::now();
                let result = match phase {
                    Phase::Cold | Phase::Warm => client.read(&blob, blob.slice()).await,
                    Phase::Publish => client.action(&blob, true).await,
                    Phase::Lookup => client.action(&blob, false).await,
                };
                let error = result
                    .err()
                    .map(|error| (format!("{:?}", error.code()), error.message().to_owned()));
                samples.push(Sample {
                    lane: blob.id,
                    elapsed: started.elapsed(),
                    error,
                });
            }
            samples
        });
    }
    let mut samples = Vec::with_capacity(profile.calls(phase));
    while let Some(lane) = requests.join_next().await {
        samples.extend(lane?);
    }
    Ok(samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixtures_have_independent_slots_and_warm_ranges_fit_one_block() {
        for quick in [true, false] {
            let profile = Profile::new(quick);
            let blobs = corpus(profile).unwrap();
            let slots: BTreeSet<_> = blobs.iter().map(|blob| blob.key[0]).collect();
            assert_eq!(slots.len(), profile.lanes);
            for blob in &blobs {
                let range = blob.slice();
                assert_eq!(range.len(), SLICE);
                assert_eq!(range.start / FRAME, (range.end - 1) / FRAME);
                assert!(range.end <= profile.bytes);
                assert_eq!(blob.key, <[u8; 32]>::from(Sha256::digest(&blob.data)));
            }
        }
    }

    #[test]
    fn response_frame_requires_exact_reference_bytes_and_bounds() {
        assert_eq!(verify_frame(b"original", 1, b"rig").unwrap(), 4);
        for (offset, frame) in [(1, &b"rIg"[..]), (8, b"!"), (2, b"")] {
            assert!(verify_frame(b"original", offset, frame).is_err());
        }
    }
}
