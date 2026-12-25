use super::{BatchInput, Job, Kind, Queue, Uploads};
use crate::{
    Backend, Cache, ContentAddressableStorage, Store, api,
    cas_dir::Dir,
    wire::google::bytestream::{WriteRequest, WriteResponse, byte_stream_server::ByteStream},
};
use http_body_util::Full;
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::FileExt,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};
use tonic::{Code, Request, Status, Streaming, codec::Codec};

const DEADLINE: Duration = Duration::from_secs(10);
const CAPACITY: u64 = 4 << 20;
const OBJECTS: u64 = 16;
const PARTS: u64 = 32;

type StreamReply = JoinHandle<Result<i64, Status>>;

fn owner(store: Store) -> (Cache, Arc<Uploads>) {
    let metrics = Arc::new(Uploads::default());
    let mut cache = Cache::new(store);
    cache.updates = Arc::new(Queue::observed(metrics.clone()));
    (cache, metrics)
}

async fn read_gate(cache: &Cache) -> (oneshot::Sender<()>, JoinHandle<()>) {
    let (locked, ready) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let store = cache.store.clone();
    let reader = tokio::task::spawn_blocking(move || {
        let _guard = store.read().unwrap();
        locked.send(()).unwrap();
        let _ = wait.blocking_recv();
    });
    timeout(DEADLINE, ready).await.unwrap().unwrap();
    (release, reader)
}

async fn queued(cache: &Cache, count: usize) {
    wait_for(|| queue_len(cache) == Some(count)).await;
}

fn queue_len(cache: &Cache) -> Option<usize> {
    cache
        .updates
        .pending
        .try_lock()
        .ok()
        .map(|pending| pending.jobs.len())
}

async fn wait_for(ready: impl Fn() -> bool) {
    timeout(DEADLINE, async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("offered uploads must queue before the Store reader releases");
}

fn stream(cache: &Cache, bytes: &[u8]) -> StreamReply {
    stream_claiming(cache, bytes, Sha256::digest(bytes).into())
}

fn stream_claiming(cache: &Cache, bytes: &[u8], claim: [u8; 32]) -> StreamReply {
    let cache = cache.clone();
    let committed = bytes.len() as i64;
    let name = format!(
        "uploads/group-test/blobs/{:x}/{committed}",
        sha2::digest::Output::<Sha256>::from(claim)
    );
    let mut body = Vec::new();
    let mut offset = 0;
    // Multiple protobuf messages exercise the real ByteStream body assembly.
    for piece in bytes.chunks(11 << 10) {
        let message = WriteRequest {
            resource_name: if offset == 0 {
                name.clone()
            } else {
                String::new()
            },
            data: piece.to_vec(),
            write_offset: offset,
            finish_write: offset + piece.len() as i64 == committed,
        };
        body.push(0);
        body.extend((message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut body).unwrap();
        offset += piece.len() as i64;
    }
    tokio::spawn(async move {
        let decoder = tonic_prost::ProstCodec::<WriteResponse, WriteRequest>::default().decoder();
        let body = Streaming::new_request(decoder, Full::new(Bytes::from(body)), None, None);
        Ok(cache
            .write(Request::new(body))
            .await?
            .into_inner()
            .committed_size)
    })
}

fn unary(cache: &Cache, bytes: &[u8]) -> JoinHandle<Result<i32, Status>> {
    let cache = cache.clone();
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    };
    let request = api::BatchUpdateBlobsRequest {
        requests: vec![api::batch_update_blobs_request::Request {
            digest: Some(digest),
            data: bytes.to_vec(),
            ..Default::default()
        }],
        digest_function: 1,
        ..Default::default()
    };
    tokio::spawn(async move {
        let reply = cache
            .batch_update_blobs(Request::new(request))
            .await?
            .into_inner();
        assert_eq!(reply.responses.len(), 1);
        Ok(reply
            .responses
            .into_iter()
            .next()
            .unwrap()
            .status
            .map_or(Code::Ok as i32, |status| status.code))
    })
}

async fn completed<T>(handle: JoinHandle<T>) -> T {
    timeout(DEADLINE, handle)
        .await
        .expect("blocked upload")
        .unwrap()
}

async fn reopen(cache: Cache, dir: &Dir) -> Store {
    // An aborted RPC can leave a blocking worker running. Wait until every
    // worker released the Store, then drop it synchronously before strict open.
    timeout(DEADLINE, async {
        let mut store = cache.store;
        loop {
            match Arc::try_unwrap(store) {
                Ok(store) => {
                    drop(store);
                    break;
                }
                Err(shared) => store = shared,
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("blocking workers did not release the owner");
    Store::open_existing(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap()
}

fn assert_bytes(store: &Store, all: &[&[u8]]) {
    for data in all {
        assert_eq!(
            store
                .get(Sha256::digest(data).into(), data.len() as u64)
                .unwrap()
                .as_deref(),
            Some(*data)
        );
    }
}

fn assert_unary_counts(metrics: &Uploads, expected: (u64, u64, u64, u64)) {
    let counts = metrics.snapshot();
    assert_eq!(
        (
            counts.direct,
            counts.queued,
            counts.flushes,
            counts.failures
        ),
        expected
    );
}

#[test]
fn completed_stream_reply_survives_an_unrelated_later_writer_panic() {
    let dir = Dir::new();
    let store = RwLock::new(Backend::from(
        Store::open(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap(),
    ));
    let queue = Queue::default();
    let payloads: [&[u8]; 2] = [b"earlier queued stream", b"draining stream"];
    let [(_first_alive, mut first), (_drainer_alive, mut drainer)] = payloads.map(|bytes| {
        let mut input = BatchInput::new(Sha256::digest(bytes).into(), bytes.to_vec());
        input.prevalidate();
        let (cancel, alive) = oneshot::channel();
        let (notify, answer) = oneshot::channel();
        queue.pending.lock().unwrap().jobs.push_back(Job {
            kind: Kind::Stream,
            enqueued: None,
            items: vec![input],
            cancel,
            notify,
        });
        (alive, answer)
    });

    // The second caller drains the prefix and publishes both replies.
    let reply = queue.wait(&store, &mut drainer).unwrap();
    assert!(matches!(reply.as_slice(), [Ok(())]));
    assert_eq!(queue.stream_groups(), 1);
    assert!(queue.pending.lock().unwrap().jobs.is_empty());

    // A subsequent, unrelated writer poisons the lock before the first
    // caller gets scheduled to consume its already completed reply.
    std::thread::scope(|scope| {
        let later_writer = scope.spawn(|| {
            let _guard = store.write().unwrap();
            panic!("simulated unrelated writer failure");
        });
        assert!(later_writer.join().is_err());
    });
    assert!(store.is_poisoned());
    let result = queue.wait(&store, &mut first);
    drop(store);

    let reopened = Store::open_existing(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap();
    assert_bytes(&reopened, &payloads);
    assert!(matches!(
        result
            .expect("the completed result must survive a later writer failure")
            .as_slice(),
        [Ok(())]
    ));
}

#[tokio::test]
async fn fresh_contended_streams_group_without_crossing_a_unary_job() {
    let dir = Dir::new();
    let (cache, metrics) = owner(Store::open(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap());
    let a = vec![0x12; 14_541];
    let b = vec![0x34; 13_601];
    let (release, reader) = read_gate(&cache).await;
    let first = stream(&cache, &a);
    queued(&cache, 1).await;
    let second = stream(&cache, &b);
    queued(&cache, 2).await;
    assert_eq!(cache.updates.stream_groups(), 0);
    release.send(()).unwrap();
    completed(reader).await;
    assert_eq!(completed(first).await.unwrap(), a.len() as i64);
    assert_eq!(completed(second).await.unwrap(), b.len() as i64);
    assert_eq!(cache.updates.stream_groups(), 1);
    assert_unary_counts(&metrics, (0, 0, 0, 0));

    let c = b"stream before unary";
    let d = b"unary must stay separate";
    let e = b"stream after unary";
    let (release, reader) = read_gate(&cache).await;
    let first = stream(&cache, c);
    queued(&cache, 1).await;
    let middle = unary(&cache, d);
    queued(&cache, 2).await;
    let last = stream(&cache, e);
    queued(&cache, 3).await;
    release.send(()).unwrap();
    completed(reader).await;
    assert_eq!(completed(first).await.unwrap(), c.len() as i64);
    assert_eq!(completed(middle).await.unwrap(), Code::Ok as i32);
    assert_eq!(completed(last).await.unwrap(), e.len() as i64);
    assert_eq!(cache.updates.stream_groups(), 1);
    assert_unary_counts(&metrics, (0, 1, 1, 0));

    assert_bytes(&reopen(cache, &dir).await, &[&a, &b, c, d, e]);
}

#[tokio::test]
async fn stored_corruption_and_duplicates_leave_unrelated_stream_acknowledged() {
    const CHUNK: usize = 256 << 10;
    let dir = Dir::new();
    let segment = dir.0.join("payload.v1.seg");
    let tail = [8];
    let mut resident = vec![7; CHUNK];
    resident.extend_from_slice(&tail);
    assert!(forge_storage::split(&resident).eq(resident.chunks(CHUNK)));
    let duplicate = b"healthy resident duplicate";
    let fresh = b"fresh despite a corrupt prior extent";
    let mut store = Store::open(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap();
    store
        .put(Sha256::digest(&resident).into(), &resident)
        .unwrap();
    store
        .put(Sha256::digest(duplicate).into(), duplicate)
        .unwrap();
    let file = fs::OpenOptions::new().write(true).open(&segment).unwrap();
    file.write_all_at(b"!", CHUNK as u64).unwrap();
    file.sync_data().unwrap();
    drop(file);

    let (cache, metrics) = owner(store);
    let (release, reader) = read_gate(&cache).await;
    let shared = stream(&cache, &tail);
    queued(&cache, 1).await;
    let good = stream(&cache, fresh);
    queued(&cache, 2).await;
    let repeated = stream(&cache, duplicate);
    queued(&cache, 3).await;
    let damaged = stream(&cache, &resident);
    queued(&cache, 4).await;
    release.send(()).unwrap();
    completed(reader).await;
    assert_eq!(completed(shared).await.unwrap_err().code(), Code::DataLoss);
    assert_eq!(completed(good).await.unwrap(), fresh.len() as i64);
    assert_eq!(completed(repeated).await.unwrap(), duplicate.len() as i64);
    assert_eq!(completed(damaged).await.unwrap_err().code(), Code::DataLoss);
    assert_eq!(cache.updates.stream_groups(), 0);
    assert_unary_counts(&metrics, (0, 0, 0, 0));

    let store = reopen(cache, &dir).await;
    assert_bytes(&store, &[duplicate, fresh]);
    assert!(store.get(Sha256::digest(tail).into(), 1).unwrap().is_none());
    assert_eq!(
        store
            .get(Sha256::digest(&resident).into(), resident.len() as u64)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(
        fs::metadata(segment).unwrap().len(),
        (resident.len() + duplicate.len() + fresh.len()) as u64
    );
}

#[tokio::test]
async fn cancelled_queued_stream_is_absent_after_reopen() {
    let dir = Dir::new();
    let (cache, metrics) = owner(Store::open(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap());
    let abandoned = b"the disconnected upload";
    let a = b"first live stream";
    let b = b"second live stream";
    let (release, reader) = read_gate(&cache).await;
    let cancelled = stream(&cache, abandoned);
    queued(&cache, 1).await;
    let first = stream(&cache, a);
    queued(&cache, 2).await;
    let second = stream(&cache, b);
    queued(&cache, 3).await;
    cancelled.abort();
    assert!(
        timeout(DEADLINE, cancelled)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    release.send(()).unwrap();
    completed(reader).await;
    assert_eq!(completed(first).await.unwrap(), a.len() as i64);
    assert_eq!(completed(second).await.unwrap(), b.len() as i64);
    assert_unary_counts(&metrics, (0, 0, 0, 0));
    let store = reopen(cache, &dir).await;
    assert_bytes(&store, &[a, b]);
    assert!(
        store
            .get(Sha256::digest(abandoned).into(), abandoned.len() as u64)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::metadata(dir.0.join("payload.v1.seg")).unwrap().len(),
        (a.len() + b.len()) as u64
    );
}

#[tokio::test]
async fn advisory_space_floor_keeps_otherwise_fresh_streams_separate() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap();
    store.set_min_free_bytes(1);
    let (cache, metrics) = owner(store);
    let a = b"first above the free space floor";
    let b = b"second above the free space floor";
    let (release, reader) = read_gate(&cache).await;
    let first = stream(&cache, a);
    queued(&cache, 1).await;
    let second = stream(&cache, b);
    queued(&cache, 2).await;
    release.send(()).unwrap();
    completed(reader).await;
    assert_eq!(completed(first).await.unwrap(), a.len() as i64);
    assert_eq!(completed(second).await.unwrap(), b.len() as i64);
    assert_eq!(cache.updates.stream_groups(), 0);
    assert_unary_counts(&metrics, (0, 0, 0, 0));
    assert_bytes(&reopen(cache, &dir).await, &[a, b]);
}

#[tokio::test]
async fn incorrect_digest_never_joins_a_verified_fresh_stream() {
    let dir = Dir::new();
    let (cache, metrics) = owner(Store::open(&dir.0, CAPACITY, OBJECTS, PARTS).unwrap());
    let fresh = b"valid sibling";
    let submitted = b"wire bytes";
    let declared = b"other data";
    assert_eq!(submitted.len(), declared.len());
    let (release, reader) = read_gate(&cache).await;
    let good = stream(&cache, fresh);
    queued(&cache, 1).await;
    let wrong = stream_claiming(&cache, submitted, Sha256::digest(declared).into());
    wait_for(|| wrong.is_finished() || queue_len(&cache) == Some(2)).await;
    release.send(()).unwrap();
    completed(reader).await;
    assert_eq!(completed(good).await.unwrap(), fresh.len() as i64);
    assert_eq!(
        completed(wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(cache.updates.stream_groups(), 0);
    assert_unary_counts(&metrics, (0, 0, 0, 0));
    let store = reopen(cache, &dir).await;
    assert_bytes(&store, &[fresh]);
    for absent in [declared, submitted] {
        assert!(
            store
                .get(Sha256::digest(absent).into(), absent.len() as u64)
                .unwrap()
                .is_none()
        );
    }
}
