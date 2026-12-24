use crate::{
    Result, api,
    bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use prost::bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, net::SocketAddrV4, sync::Arc, time::Duration};
use tokio::{
    sync::Barrier,
    task::JoinSet,
    time::{Instant, timeout},
};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};

pub const FRAME: usize = 64 << 10;
const RPC: Duration = Duration::from_secs(5);
#[derive(Clone)]
pub struct Client {
    streams: ByteStreamClient<Channel>,
    cas: ContentAddressableStorageClient<Channel>,
}

pub struct Blob {
    bytes: Bytes,
    digest: api::Digest,
    resource: String,
    upload: String,
}

impl Blob {
    pub fn new(bytes: usize, id: u32) -> Self {
        let mut state = 42 + id;
        let payload = Bytes::from(
            (0..bytes)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    (state >> 24) as u8
                })
                .collect::<Vec<_>>(),
        );
        let hash = format!("{:x}", Sha256::digest(&payload));
        let resource = format!("blobs/{hash}/{bytes}");
        let upload = format!("uploads/wave-{id}/{resource}");
        Self {
            bytes: payload,
            digest: api::Digest {
                hash,
                size_bytes: bytes as i64,
            },
            resource,
            upload,
        }
    }

    fn frames(&self) -> impl Iterator<Item = WriteRequest> + use<> {
        let data = self.bytes.clone();
        let name = self.upload.clone();
        (0..data.len()).step_by(FRAME).map(move |offset| {
            let end = (offset + FRAME).min(data.len());
            WriteRequest {
                resource_name: if offset == 0 {
                    name.clone()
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

pub async fn client(address: SocketAddrV4) -> Result<Client> {
    assert!(address.ip().is_loopback());
    let channel = timeout(
        RPC,
        Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC)
            .connect(),
    )
    .await??;
    Ok(Client {
        streams: ByteStreamClient::new(channel.clone()).max_decoding_message_size(FRAME + 128),
        cas: ContentAddressableStorageClient::new(channel).max_decoding_message_size(1024),
    })
}

#[derive(Clone, Copy)]
pub enum Operation {
    Write,
    Status,
    Lookup,
}

impl Operation {
    async fn call(self, client: &mut Client, blob: &Blob) -> std::result::Result<(), Status> {
        let expected = blob.bytes.len() as i64;
        timeout(RPC, async {
            match self {
                Self::Write => {
                    let reply = client
                        .streams
                        .write(request(tokio_stream::iter(blob.frames())))
                        .await?
                        .into_inner();
                    if reply.committed_size != expected {
                        return Err(Status::data_loss("unexpected Write committed_size"));
                    }
                }
                Self::Status => {
                    let reply = client
                        .streams
                        .query_write_status(request(QueryWriteStatusRequest {
                            resource_name: blob.upload.clone(),
                        }))
                        .await?
                        .into_inner();
                    if !reply.complete || reply.committed_size != expected {
                        return Err(Status::data_loss("unexpected QueryWriteStatus result"));
                    }
                }
                Self::Lookup => {
                    let absent = api::Digest {
                        hash: "0".repeat(64),
                        size_bytes: 1,
                    };
                    let reply = client
                        .cas
                        .find_missing_blobs(request(api::FindMissingBlobsRequest {
                            blob_digests: vec![blob.digest.clone(), absent.clone()],
                            ..Default::default()
                        }))
                        .await?
                        .into_inner();
                    if reply.missing_blob_digests != [absent] {
                        return Err(Status::data_loss("unexpected FindMissingBlobs result"));
                    }
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| Status::deadline_exceeded("client RPC deadline"))?
    }
}

fn request<T>(value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(RPC);
    request
}

pub async fn warm(clients: &mut [Client], first: u32, bytes: usize) -> Result<()> {
    for (i, client) in clients.iter_mut().enumerate() {
        let blob = Blob::new(bytes, first + i as u32);
        Operation::Write.call(client, &blob).await?;
        Operation::Status.call(client, &blob).await?;
        Operation::Lookup.call(client, &blob).await?;
    }
    Ok(())
}

pub async fn read_exact(client: &mut Client, blob: &Blob) -> Result<()> {
    timeout(RPC, async {
        let mut reply = client
            .streams
            .read(request(ReadRequest {
                resource_name: blob.resource.clone(),
                read_offset: 0,
                read_limit: 0,
            }))
            .await?
            .into_inner();
        let mut offset = 0;
        while let Some(frame) = reply.message().await? {
            let end = offset + frame.data.len();
            if frame.data.is_empty() || blob.bytes.get(offset..end) != Some(frame.data.as_ref()) {
                return Err(Status::data_loss("incorrect ByteStream Read bytes"));
            }
            offset = end;
        }
        if offset != blob.bytes.len() {
            return Err(Status::data_loss("short ByteStream Read"));
        }
        Ok(())
    })
    .await??;
    Ok(())
}

pub struct Phase {
    pub successes: Vec<usize>,
    pub report: Value,
}

fn percentile(sorted: &[u64], p: usize) -> Option<u64> {
    (!sorted.is_empty()).then(|| sorted[(p * sorted.len()).div_ceil(100) - 1])
}

pub async fn measure(
    clients: &[Client],
    blobs: &Arc<[Blob]>,
    operation: Operation,
) -> Result<Phase> {
    let peers = clients.len();
    let ready = Arc::new(Barrier::new(peers + 1));
    let mut tasks = JoinSet::new();
    for (lane, mut client) in clients.iter().cloned().enumerate() {
        let ready = Arc::clone(&ready);
        let blobs = Arc::clone(blobs);
        tasks.spawn(async move {
            let mut samples = Vec::new();
            ready.wait().await;
            for id in (lane..blobs.len()).step_by(peers) {
                let start = Instant::now();
                let outcome = operation.call(&mut client, &blobs[id]).await;
                samples.push((
                    id,
                    outcome.map_err(|error| error.code()),
                    Instant::now().duration_since(start),
                ));
            }
            samples
        });
    }
    let start = Instant::now();
    ready.wait().await;
    let mut successes = Vec::with_capacity(blobs.len());
    let mut latencies = Vec::with_capacity(blobs.len());
    let mut errors = BTreeMap::new();
    while let Some(samples) = tasks.join_next().await {
        for (id, outcome, elapsed) in samples? {
            match outcome {
                Ok(()) => {
                    successes.push(id);
                    latencies.push(elapsed.as_nanos() as u64);
                }
                Err(code) => *errors.entry(format!("{code:?}")).or_insert(0) += 1,
            }
        }
    }
    let elapsed = start.elapsed();
    successes.sort_unstable();
    latencies.sort_unstable();
    let bytes = match operation {
        Operation::Write => Some(
            successes
                .iter()
                .map(|&i| blobs[i].bytes.len())
                .sum::<usize>(),
        ),
        Operation::Status | Operation::Lookup => None,
    };
    let seconds = elapsed.as_secs_f64();
    let report = json!({
        "elapsed_ns": elapsed.as_nanos() as u64,
        "attempts": blobs.len(),
        "successes": successes.len(),
        "errors": errors,
        "successes_per_second": successes.len() as f64 / seconds,
        "logical_bytes": bytes,
        "logical_mib_per_second": bytes.map(|bytes| bytes as f64 / (1 << 20) as f64 / seconds),
        "p50_ns": percentile(&latencies, 50),
        "p95_ns": percentile(&latencies, 95),
        "p99_ns": percentile(&latencies, 99),
    });
    Ok(Phase { successes, report })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_offsets_flags_and_names_reconstruct_the_fixture() {
        let blob = Blob::new(FRAME + 3, 13);
        let frames: Vec<_> = blob.frames().collect();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].resource_name, blob.upload);
        assert!(frames[1].resource_name.is_empty());
        assert_eq!(
            (frames[0].write_offset, frames[1].write_offset),
            (0, FRAME as i64)
        );
        assert!(!frames[0].finish_write);
        assert!(frames[1].finish_write);
        assert_eq!(frames[0].data, blob.bytes[..FRAME]);
        assert_eq!(frames[1].data, blob.bytes[FRAME..]);
        assert_ne!(blob.resource, Blob::new(FRAME + 3, 14).resource);
    }

    #[test]
    fn nearest_rank_uses_only_recorded_samples() {
        assert_eq!(percentile(&[], 99), None);
        assert_eq!(percentile(&[1, 2, 3, 4], 50), Some(2));
        assert_eq!(percentile(&[1, 2, 3, 4], 95), Some(4));
    }
}
