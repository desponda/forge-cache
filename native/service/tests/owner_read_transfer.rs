//! Direct-owner regression for warm singleton CAS reads and payload damage.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream protobuf bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest as _, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::Read,
    os::unix::fs::FileExt,
    time::Duration,
};
use support::TestRoot;
use tokio::task::spawn_blocking;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest,
    batch_read_blobs_response::Response as ReadItem, batch_update_blobs_request::Request as Put,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(10);
const CALL: Duration = Duration::from_secs(5);
const SEGMENT_LIMIT: u64 = 4 << 20;
type Cas = ContentAddressableStorageClient<Channel>;

struct Blob {
    digest: Digest,
    data: Vec<u8>,
}

impl Blob {
    fn new(len: usize, mut state: u64) -> Self {
        assert!(len.is_multiple_of(8));
        let mut data = vec![0; len];
        for block in data.as_chunks_mut::<8>().0 {
            // Deterministic distinct content without shared constant chunks.
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            block.copy_from_slice(&state.to_le_bytes());
        }
        Self {
            digest: digest(&data),
            data,
        }
    }

    fn tail_offset(&self, segment: &[u8]) -> u64 {
        let tail = &self.data[self.data.len() - 64..];
        let mut hits = segment
            .windows(tail.len())
            .enumerate()
            .filter(|(_, bytes)| *bytes == tail);
        let (offset, _) = hits.next().expect("fixture tail is physically present");
        assert!(
            hits.next().is_none(),
            "fixture tail must have a unique offset"
        );
        (offset + tail.len() - 1) as u64
    }
}

fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(CALL);
    request
}

fn replace_byte(file: &File, offset: u64, before: u8, after: u8) {
    let mut observed = [0];
    file.read_exact_at(&mut observed, offset).unwrap();
    assert_eq!(observed, [before], "unexpected initial segment byte");
    file.write_all_at(&[after], offset).unwrap();
    file.sync_data().unwrap();
    file.read_exact_at(&mut observed, offset).unwrap();
    assert_eq!(observed, [after], "segment mutation did not take effect");
}

async fn put(cas: &mut Cas, blobs: [&Blob; 2]) {
    let reply = cas
        .batch_update_blobs(request(BatchUpdateBlobsRequest {
            requests: blobs
                .iter()
                .map(|blob| Put {
                    digest: Some(blob.digest.clone()),
                    data: blob.data.clone(),
                    ..Default::default()
                })
                .collect(),
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .expect("write fixture objects")
        .into_inner();
    assert_eq!(reply.responses.len(), blobs.len());
    for (item, blob) in reply.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    }
}

async fn read(cas: &mut Cas, keys: &[&Digest]) -> Result<Vec<ReadItem>, Status> {
    cas.batch_read_blobs(request(BatchReadBlobsRequest {
        digests: keys.iter().map(|&digest| digest.clone()).collect(),
        digest_function: 1,
        ..Default::default()
    }))
    .await
    .map(|reply| reply.into_inner().responses)
}

fn assert_item(item: &ReadItem, key: &Digest, code: Code, data: &[u8]) {
    assert_eq!(item.digest.as_ref(), Some(key));
    assert_eq!(item.compressor, 0);
    assert_eq!(
        item.status.as_ref().map_or(0, |status| status.code),
        code as i32
    );
    assert_eq!(item.data.len(), data.len());
    assert!(item.data.as_ref() == data, "wrong payload for {}", key.hash);
}

async fn assert_singleton(cas: &mut Cas, blob: &Blob, code: Code) {
    let replies = read(cas, &[&blob.digest])
        .await
        .expect("singleton CAS reply");
    let [item] = replies.as_slice() else {
        panic!("expected one singleton item");
    };
    let expected = if code == Code::Ok {
        blob.data.as_slice()
    } else {
        &[]
    };
    assert_item(item, &blob.digest, code, expected);
}

async fn assert_indexed_presence(
    cas: &mut Cas,
    victim: &Blob,
    healthy: &Blob,
    wrong_size: &Digest,
    missing: &Digest,
) {
    let reply = cas
        .find_missing_blobs(request(FindMissingBlobsRequest {
            blob_digests: vec![
                victim.digest.clone(),
                missing.clone(),
                healthy.digest.clone(),
                wrong_size.clone(),
            ],
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .expect("indexed presence query")
        .into_inner();
    assert_eq!(
        reply.missing_blob_digests,
        [missing.clone(), wrong_size.clone()]
    );
}

#[tokio::test]
async fn warmed_singletons_verify_current_payload_and_exact_size() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner-read-transfer").unwrap();
    let command = root.owner(&dir, 0);
    let mut owner = spawn_blocking(move || root.start(command, START))
        .await
        .unwrap()
        .expect("start direct storage owner");
    let channel = Endpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(CALL)
        .timeout(CALL)
        .connect()
        .await
        .expect("connect to direct owner");
    let mut cas = Cas::new(channel);
    let small = Blob::new(128 << 10, 43);
    let large = Blob::new(1 << 20, 79);
    put(&mut cas, [&small, &large]).await;

    // Charge declared bytes even when positions alias one physical object.
    let limit = [&large.digest; 3];
    let at_limit = read(&mut cas, &limit).await.expect("exact 3 MiB batch");
    assert_eq!(at_limit.len(), limit.len());
    for item in &at_limit {
        assert_item(item, &large.digest, Code::Ok, &large.data);
    }
    drop(at_limit);
    let one_byte = digest(b"x");
    let above_limit = [&large.digest, &one_byte, &large.digest, &large.digest];
    let error = read(&mut cas, &above_limit)
        .await
        .expect_err("mixed request one byte above 3 MiB must be refused");
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), "batch exceeds 3 MiB");

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .expect("open only the disposable fixture segment");
    let mut segment = Vec::new();
    (&file)
        .take(SEGMENT_LIMIT + 1)
        .read_to_end(&mut segment)
        .unwrap();
    assert!(segment.len() as u64 <= SEGMENT_LIMIT);
    let small_offset = small.tail_offset(&segment);
    let large_offset = large.tail_offset(&segment);
    assert_ne!(small_offset, large_offset);
    drop(segment);

    let missing = digest(b"fixture missing digest");
    for (victim, healthy, offset) in [
        (&small, &large, small_offset),
        (&large, &small, large_offset),
    ] {
        assert_singleton(&mut cas, victim, Code::Ok).await;
        // Keep the process, index, connection and declared object size
        // intact so this exercises a previously successful read path.
        let good = *victim.data.last().unwrap();
        let bad = good ^ 1;
        replace_byte(&file, offset, good, bad);
        assert_singleton(&mut cas, victim, Code::DataLoss).await;

        let wrong_size = Digest {
            size_bytes: victim.digest.size_bytes - 1,
            ..victim.digest.clone()
        };
        assert_indexed_presence(&mut cas, victim, healthy, &wrong_size, &missing).await;
        let mixed = read(
            &mut cas,
            &[
                &missing,
                &healthy.digest,
                &wrong_size,
                &victim.digest,
                &healthy.digest,
            ],
        )
        .await
        .expect("mixed CAS reply");
        assert_eq!(mixed.len(), 5);
        assert_item(&mixed[0], &missing, Code::NotFound, &[]);
        assert_item(&mixed[1], &healthy.digest, Code::Ok, &healthy.data);
        assert_item(&mixed[2], &wrong_size, Code::NotFound, &[]);
        assert_item(&mixed[3], &victim.digest, Code::DataLoss, &[]);
        assert_item(&mixed[4], &healthy.digest, Code::Ok, &healthy.data);

        replace_byte(&file, offset, bad, good);
        assert_singleton(&mut cas, victim, Code::Ok).await;
    }

    drop(file);
    drop(cas);
    let exit = spawn_blocking(move || owner.terminate(CALL))
        .await
        .unwrap()
        .expect("reap direct owner");
    assert!(exit.status.success(), "{exit:?}");
}
