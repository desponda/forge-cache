use super::{Queue, Uploads};
use crate::{
    Cache, ContentAddressableStorage, Store, api,
    cas_dir::Dir,
    wire::google::bytestream::{WriteRequest, WriteResponse, byte_stream_server::ByteStream},
};
use http_body_util::Full;
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::FileExt, sync::Arc, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};
use tonic::{Code, Request, Status, Streaming, codec::Codec};

const DEADLINE: Duration = Duration::from_secs(5);
const CAPACITY: u64 = 4 << 20;

fn write(cache: &Cache, bytes: Vec<u8>) -> JoinHandle<Result<i64, Status>> {
    let cache = cache.clone();
    tokio::spawn(async move {
        let message = WriteRequest {
            resource_name: format!(
                "uploads/isolation/blobs/{:x}/{}",
                Sha256::digest(&bytes),
                bytes.len()
            ),
            data: bytes,
            finish_write: true,
            ..Default::default()
        };
        let mut frame = vec![0];
        frame.extend((message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut frame).unwrap();
        let decoder = tonic_prost::ProstCodec::<WriteResponse, WriteRequest>::default().decoder();
        let body = Streaming::new_request(decoder, Full::new(Bytes::from(frame)), None, None);
        Ok(cache
            .write(Request::new(body))
            .await?
            .into_inner()
            .committed_size)
    })
}

async fn read_gate(cache: &Cache) -> (oneshot::Sender<()>, JoinHandle<()>) {
    let (locked, ready) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let store = cache.store.clone();
    let gate = tokio::task::spawn_blocking(move || {
        let _reader = store.read().unwrap();
        let _ = locked.send(());
        let _ = wait.blocking_recv();
    });
    timeout(DEADLINE, ready).await.unwrap().unwrap();
    (release, gate)
}

async fn wait_for(ready: impl Fn() -> bool) {
    timeout(DEADLINE, async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("storage offers did not arrive");
}

#[tokio::test]
async fn corrupt_batch_and_stream_cannot_fail_an_unrelated_stream() {
    const CHUNK: usize = 256 << 10;
    let dir = Dir::new();
    let segment = dir.0.join("payload.v1.seg");
    let corrupt_tail = vec![8];
    let mut resident = vec![7; CHUNK];
    resident.extend_from_slice(&corrupt_tail);
    assert!(forge_storage::split(&resident).eq(resident.chunks(CHUNK)));
    let fresh = b"independent upload".to_vec();
    let resident_key = Sha256::digest(&resident).into();
    let tail_key = Sha256::digest(&corrupt_tail).into();
    let fresh_key = Sha256::digest(&fresh).into();
    let mut store = Store::open(&dir.0, CAPACITY, 4, 8).unwrap();
    store.put(resident_key, &resident).unwrap();
    let file = fs::OpenOptions::new().write(true).open(&segment).unwrap();
    file.write_all_at(b"!", CHUNK as u64).unwrap();
    file.sync_data().unwrap();
    drop(file);

    let metrics = Arc::new(Uploads::default());
    let mut cache = Cache::new(store);
    cache.updates = Arc::new(Queue::observed(metrics.clone()));
    let slots = cache.slots.available_permits();
    let (release, gate) = read_gate(&cache).await;
    let batch = tokio::spawn({
        let cache = cache.clone();
        let bytes = resident.clone();
        async move {
            let digest = api::Digest {
                hash: format!("{:x}", Sha256::digest(&bytes)),
                size_bytes: bytes.len() as i64,
            };
            cache
                .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(digest),
                        data: bytes,
                        ..Default::default()
                    }],
                    digest_function: 1,
                    ..Default::default()
                }))
                .await
        }
    });
    wait_for(|| cache.updates.pending.lock().unwrap().jobs.len() == 1).await;
    let bad_stream = write(&cache, corrupt_tail);
    let good_stream = write(&cache, fresh.clone());
    wait_for(|| cache.slots.available_permits() == slots - 3).await;
    release.send(()).unwrap();

    timeout(DEADLINE, async {
        gate.await.unwrap();
        assert_eq!(batch.await.unwrap().unwrap_err().code(), Code::DataLoss);
        assert_eq!(
            bad_stream.await.unwrap().unwrap_err().code(),
            Code::DataLoss
        );
        assert_eq!(good_stream.await.unwrap().unwrap(), fresh.len() as i64);
    })
    .await
    .expect("isolated upload replies");
    let counts = metrics.snapshot();
    assert_eq!((counts.queued, counts.flushes, counts.failures), (1, 1, 1));

    drop(cache);
    let reopened = Store::open_existing(&dir.0, CAPACITY, 4, 8).unwrap();
    assert!(!reopened.contains(tail_key, 1).unwrap());
    assert_eq!(
        reopened.get(fresh_key, fresh.len() as u64).unwrap(),
        Some(fresh)
    );
    assert_eq!(
        reopened
            .get(resident_key, resident.len() as u64)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
}

#[tokio::test]
#[ignore = "requires TMPDIR on a private Linux guest tmpfs"]
async fn disk_reserve_charges_each_stream_separately() {
    const SIZE: u64 = 16 << 10;
    const TMPFS_MAGIC: u64 = 0x0102_1994;
    assert_eq!(
        rustix::fs::statfs(std::env::temp_dir()).unwrap().f_type as u64,
        TMPFS_MAGIC,
        "point TMPDIR at a private guest tmpfs"
    );
    let dir = Dir::new();
    let segment = dir.0.join("payload.v1.seg");
    let available = || {
        let sample = rustix::fs::statvfs(&segment).unwrap();
        assert!(sample.f_bavail <= sample.f_blocks && sample.f_frsize > 0);
        sample.f_bavail.checked_mul(sample.f_frsize).unwrap()
    };
    let bytes = vec![3; SIZE as usize];
    let key = Sha256::digest(&bytes).into();
    let mut store = Store::open(&dir.0, CAPACITY, 4, 8).unwrap();
    store.put(key, &bytes).unwrap();
    let original_end = fs::metadata(&segment).unwrap().len();
    let reserve = available()
        .checked_sub(SIZE + SIZE / 2)
        .filter(|floor| *floor > 0)
        .expect("fixture tmpfs needs room above the reserve");
    store.set_min_free_bytes(reserve);
    let cache = Cache::new(store);
    let slots = cache.slots.available_permits();
    let (release, gate) = read_gate(&cache).await;
    let first = write(&cache, bytes.clone());
    let second = write(&cache, bytes.clone());
    wait_for(|| cache.slots.available_permits() == slots - 2).await;
    assert!((SIZE..2 * SIZE).contains(&(available() - reserve)));
    release.send(()).unwrap();
    timeout(DEADLINE, async {
        gate.await.unwrap();
        assert_eq!(first.await.unwrap().unwrap(), SIZE as i64);
        assert_eq!(second.await.unwrap().unwrap(), SIZE as i64);
    })
    .await
    .expect("independent reserve replies");
    assert!((SIZE..2 * SIZE).contains(&(available() - reserve)));

    drop(cache);
    let reopened = Store::open_existing(&dir.0, CAPACITY, 4, 8).unwrap();
    assert_eq!(reopened.get(key, SIZE).unwrap(), Some(bytes));
    assert_eq!(fs::metadata(segment).unwrap().len(), original_end);
}
