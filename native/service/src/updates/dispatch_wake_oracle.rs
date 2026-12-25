//! A delivered stream outcome needs no later Store access.
use super::{Backend, BatchInput, Job, Kind, Queue};
use crate::{Store, cas_dir::Dir};
use sha2::{Digest, Sha256};
use std::{
    io::ErrorKind,
    sync::{Arc, RwLock, mpsc},
    thread,
    time::Duration,
};
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(3);
const RESIDENT: &[u8] = b"already durable before the later Store gate";

fn assert_ready_reply(hold_writer: bool) {
    let dir = Arc::new(Dir::new());
    let cap = RESIDENT.len() as u64;
    let store = Arc::new(RwLock::new(Backend::from(
        Store::open(&dir.0, cap, 4, 4).unwrap(),
    )));
    let queue = Queue::default();
    let (cancel, _alive) = oneshot::channel();
    let (notify, answer) = oneshot::channel();

    // One case publishes a commit receipt. In the other, a resident payload
    // fills the store and dispatch publishes a per-item capacity refusal.
    let payload: &[u8] = if hold_writer {
        RESIDENT
    } else {
        store
            .write()
            .unwrap()
            .put(Sha256::digest(RESIDENT).into(), RESIDENT)
            .unwrap();
        b"cannot fit after the resident upload"
    };
    let key = Sha256::digest(payload).into();
    let mut input = BatchInput::new(key, payload.to_vec());
    input.prevalidate();
    queue.dispatch(
        &mut store.write().unwrap(),
        vec![Job {
            kind: Kind::Stream,
            enqueued: None,
            items: vec![input],
            cancel,
            notify,
        }],
    );

    // Acquire an unrelated gate after the dispatcher releases its writer,
    // but before the waiter starts. No thread races to establish this order.
    let write_gate = hold_writer.then(|| store.write().unwrap());
    let read_gate = (!hold_writer).then(|| store.read().unwrap());
    let (returned, result) = mpsc::channel();
    let waiter = {
        let store = store.clone();
        let dir = dir.clone();
        thread::spawn(move || {
            let _dir = dir;
            let mut answer = answer;
            let _ = returned.send(queue.wait(&store, &mut answer));
        })
    };
    let before_unlock = result.recv_timeout(WAIT);
    drop(write_gate);
    drop(read_gate);
    if before_unlock.is_err() {
        // The old waiter can finally return once the gate opens. Bound even
        // this cleanup so a different wait bug cannot hang the test runner.
        if result.recv_timeout(WAIT).is_ok() {
            waiter.join().unwrap();
        }
        panic!("delivered reply was blocked by an unrelated Store gate");
    }
    waiter.join().unwrap();

    let outcomes = before_unlock.unwrap().expect("delivered per-item result");
    let [outcome] = outcomes.as_slice() else {
        panic!("expected one stream outcome");
    };
    if hold_writer {
        assert!(outcome.is_ok());
    } else {
        assert_eq!(outcome.as_ref().unwrap_err().kind(), ErrorKind::StorageFull);
    }
    drop(store);
    let reopened = Store::open_existing(&dir.0, cap, 4, 4).unwrap();
    assert_eq!(
        reopened
            .get(Sha256::digest(RESIDENT).into(), cap)
            .unwrap()
            .as_deref(),
        Some(RESIDENT)
    );
    if !hold_writer {
        assert!(reopened.get(key, payload.len() as u64).unwrap().is_none());
    }
}

#[test]
fn ready_stream_commit_returns_while_later_writer_holds_store() {
    assert_ready_reply(true);
}

#[test]
fn ready_stream_quota_refusal_returns_while_read_gate_holds_store() {
    assert_ready_reply(false);
}
