use super::{BatchInput, Job, Kind, Queue, Uploads};
use crate::wire::google::bytestream::{
    WriteRequest, WriteResponse, byte_stream_server::ByteStream as _,
};
use crate::{Cache, Store, cas_dir::Dir};
use http_body_util::Full;
use prost::{Message as _, bytes::Bytes};
use sha2::{Digest as _, Sha256};
use std::{fs::OpenOptions, io::Write as _, sync::Arc, time::Duration};
use tokio::{sync::oneshot, task::spawn_blocking, time::timeout};
use tonic::{Code, Request, Streaming, codec::Codec as _};

#[tokio::test]
async fn corrupt_unary_duplicate_does_not_abort_unrelated_stream_write() {
    let dir = Dir::new();
    let resident = b"resident";
    let fresh = b"fresh";
    let resident_key = Sha256::digest(resident).into();
    let fresh_digest = Sha256::digest(fresh);
    let fresh_key = fresh_digest.into();
    let mut store = Store::open(&dir.0, 4096, 4, 8).unwrap();
    store.put(resident_key, resident).unwrap();
    let mut segment = OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    segment.write_all(b"!").unwrap();
    segment.sync_data().unwrap();
    drop(segment);

    let metrics = Arc::new(Uploads::default());
    let mut cache = Cache::new(store);
    cache.updates = Arc::new(Queue::observed(metrics.clone()));
    // Put a unary singleton at the FIFO head before invoking the actual
    // ByteStream handler. Its reply remains live, and no second worker can
    // drain it early. This fixes group membership without scheduler timing.
    let (cancel, _caller) = oneshot::channel();
    let (notify, mut reply) = oneshot::channel();
    cache.updates.0.lock().unwrap().push_back(Job {
        kind: Kind::Batch,
        enqueued: None,
        items: vec![BatchInput::new(resident_key, resident.to_vec())],
        cancel,
        notify,
    });

    let request = WriteRequest {
        resource_name: format!(
            "uploads/mixed-failure/blobs/{fresh_digest:x}/{}",
            fresh.len()
        ),
        finish_write: true,
        data: fresh.to_vec(),
        ..Default::default()
    };
    let mut frame = vec![0];
    frame.extend((request.encoded_len() as u32).to_be_bytes());
    request.encode(&mut frame).unwrap();
    let decoder = tonic_prost::ProstCodec::<WriteResponse, WriteRequest>::default().decoder();
    let body = Streaming::new_request(decoder, Full::new(Bytes::from(frame)), None, None);
    let deadline = Duration::from_secs(5);
    let streamed = timeout(deadline, cache.write(Request::new(body)))
        .await
        .expect("streamed write deadline");

    // The stream drains the earlier unary job before its own flush.
    let unary = {
        let queue = cache.updates.clone();
        let store = cache.store.clone();
        timeout(
            deadline,
            spawn_blocking(move || queue.wait(&store, &mut reply)),
        )
        .await
        .expect("unary result deadline")
        .unwrap()
    };
    assert_eq!(unary.unwrap_err().code(), Code::DataLoss);
    assert_eq!(
        streamed
            .expect("unrelated streamed write")
            .into_inner()
            .committed_size,
        fresh.len() as i64
    );
    let counts = metrics.snapshot();
    assert_eq!((counts.queued, counts.flushes, counts.failures), (2, 2, 1));
    drop(cache);
    let reopened = Store::open_existing(&dir.0, 4096, 4, 8).unwrap();
    assert_eq!(
        reopened
            .get(fresh_key, fresh.len() as u64)
            .unwrap()
            .as_deref(),
        Some(fresh.as_slice())
    );
}
