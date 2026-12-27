//! Independent acceptance oracle for mixing queued ByteStream and unary writes.
//!
//! `updates.rs` wires this file as a test-only child module. Holding a Store
//! reader keeps the real RPC handlers behind the FIFO until the exact prefix
//! is queued, without adding a timer or relying on scheduler luck.
use super::Uploads;
use crate::{
    Cache, ContentAddressableStorage, Store, api,
    cas_dir::Dir,
    wire::google::bytestream::{WriteRequest, WriteResponse, byte_stream_server::ByteStream},
};
use http_body_util::Full;
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};
use tonic::{Code, Request, Status, Streaming, codec::Codec};

const DEADLINE: Duration = Duration::from_secs(10);
const CAPACITY: u64 = 4 << 20;

async fn read_gate(cache: &Cache) -> (oneshot::Sender<()>, JoinHandle<()>) {
    let (locked, ready) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let store = cache.store.clone();
    let reader = tokio::task::spawn_blocking(move || {
        let _guard = store.read().unwrap();
        locked.send(()).unwrap();
        let _ = wait.blocking_recv();
    });
    timeout(DEADLINE, ready)
        .await
        .expect("reader gate did not start")
        .unwrap();
    (release, reader)
}

async fn queued(cache: &Cache, expected: usize) {
    timeout(DEADLINE, async {
        loop {
            if cache.updates.pending.lock().unwrap().jobs.len() == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("RPC calls did not reach the queue");
}

fn stream(cache: &Cache, bytes: Vec<u8>) -> JoinHandle<Result<i64, Status>> {
    let cache = cache.clone();
    tokio::spawn(async move {
        let request = WriteRequest {
            resource_name: format!(
                "uploads/mixed-oracle/blobs/{:x}/{}",
                Sha256::digest(&bytes),
                bytes.len()
            ),
            data: bytes.clone(),
            write_offset: 0,
            finish_write: true,
            ..Default::default()
        };
        let mut body = vec![0];
        body.extend((request.encoded_len() as u32).to_be_bytes());
        request.encode(&mut body).unwrap();
        let decoder = tonic_prost::ProstCodec::<WriteResponse, WriteRequest>::default().decoder();
        let body = Streaming::new_request(decoder, Full::new(Bytes::from(body)), None, None);
        Ok(cache
            .write(Request::new(body))
            .await?
            .into_inner()
            .committed_size)
    })
}

fn batch(cache: &Cache, rows: Vec<(String, Vec<u8>)>) -> JoinHandle<Result<Vec<i32>, Status>> {
    let cache = cache.clone();
    tokio::spawn(async move {
        let requests = rows
            .into_iter()
            .map(|(hash, data)| api::batch_update_blobs_request::Request {
                digest: Some(api::Digest {
                    hash,
                    size_bytes: data.len() as i64,
                }),
                data,
                ..Default::default()
            })
            .collect();
        let reply = cache
            .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
                requests,
                digest_function: 1,
                ..Default::default()
            }))
            .await?
            .into_inner();
        Ok(reply
            .responses
            .into_iter()
            .map(|row| row.status.map_or(Code::Ok as i32, |status| status.code))
            .collect())
    })
}

async fn result<T>(task: JoinHandle<T>) -> T {
    timeout(DEADLINE, task)
        .await
        .expect("queued update did not finish")
        .unwrap()
}

async fn reopen(cache: Cache, dir: &Dir) -> Store {
    drop(cache);
    Store::open_existing(&dir.0, CAPACITY, 16, 32).unwrap()
}

#[tokio::test]
async fn alternating_stream_batch_stream_is_one_durable_queue_flush() {
    let dir = Dir::new();
    let metrics = Arc::new(Uploads::default());
    let mut cache = Cache::new(Store::open(&dir.0, CAPACITY, 16, 32).unwrap());
    cache.updates = Arc::new(super::Queue::observed(metrics.clone()));
    let a = b"first stream upload".to_vec();
    let b = b"middle unary upload".to_vec();
    let c = b"last stream upload".to_vec();
    let (release, reader) = read_gate(&cache).await;

    let first = stream(&cache, a.clone());
    queued(&cache, 1).await;
    let middle = batch(
        &cache,
        vec![(format!("{:x}", Sha256::digest(&b)), b.clone())],
    );
    queued(&cache, 2).await;
    let last = stream(&cache, c.clone());
    queued(&cache, 3).await;

    release.send(()).unwrap();
    reader.await.unwrap();
    assert_eq!(result(first).await.unwrap(), a.len() as i64);
    assert_eq!(result(middle).await.unwrap(), vec![Code::Ok as i32]);
    assert_eq!(result(last).await.unwrap(), c.len() as i64);

    // Existing flush metrics are the oracle for one queue-to-Store call.
    // Account for all participants without charging stream wait as batch wait.
    let counts = metrics.snapshot();
    assert_eq!((counts.queued, counts.flushes, counts.failures), (1, 1, 0));
    assert_eq!((counts.mixed_streams, counts.mixed_flushes), (2, 1));
    let store = reopen(cache, &dir).await;
    for bytes in [&a, &b, &c] {
        assert_eq!(
            store
                .get(Sha256::digest(bytes).into(), bytes.len() as u64)
                .unwrap()
                .as_deref(),
            Some(bytes.as_slice())
        );
    }
}

#[tokio::test]
async fn mixed_fallback_keeps_duplicate_and_invalid_batch_results_per_caller() {
    let dir = Dir::new();
    let metrics = Arc::new(Uploads::default());
    let mut cache = Cache::new(Store::open(&dir.0, CAPACITY, 16, 32).unwrap());
    cache.updates = Arc::new(super::Queue::observed(metrics.clone()));
    let repeated = b"same digest in stream and unary calls".to_vec();
    let independent = b"healthy stream sibling".to_vec();
    let invalid = b"bytes do not match the declared digest".to_vec();
    let wrong_hash = format!("{:x}", Sha256::digest(b"different bytes"));
    let (release, reader) = read_gate(&cache).await;

    let first = stream(&cache, repeated.clone());
    queued(&cache, 1).await;
    let middle = batch(
        &cache,
        vec![
            (format!("{:x}", Sha256::digest(&repeated)), repeated.clone()),
            (wrong_hash, invalid.clone()),
        ],
    );
    queued(&cache, 2).await;
    let last = stream(&cache, independent.clone());
    queued(&cache, 3).await;

    release.send(()).unwrap();
    reader.await.unwrap();
    assert_eq!(result(first).await.unwrap(), repeated.len() as i64);
    assert_eq!(
        result(middle).await.unwrap(),
        [Code::Ok as i32, Code::InvalidArgument as i32]
    );
    assert_eq!(result(last).await.unwrap(), independent.len() as i64);

    let store = reopen(cache, &dir).await;
    for bytes in [&repeated, &independent] {
        assert_eq!(
            store
                .get(Sha256::digest(bytes).into(), bytes.len() as u64)
                .unwrap()
                .as_deref(),
            Some(bytes.as_slice())
        );
    }
    assert!(
        store
            .get(Sha256::digest(&invalid).into(), invalid.len() as u64)
            .unwrap()
            .is_none()
    );
}
