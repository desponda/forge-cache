use super::*;
use crate::{Store, api};
use forge_service::store::RetentionPolicy;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{thread, time::Duration};

const BLOCK: usize = 256 << 10;

fn blob(id: u8) -> ([u8; 32], Vec<u8>) {
    let mut bytes = vec![0; 2 * BLOCK];
    bytes[BLOCK..].fill(id);
    (Sha256::digest(&bytes).into(), bytes)
}

fn wait_until(reason: &str, ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready() {
        assert!(Instant::now() < deadline, "{reason}");
        thread::yield_now();
    }
}

#[test]
fn first_full_wave_preserves_four_independent_replacement_budgets() {
    let dir = crate::cas_dir::Dir::new();
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "out.o".into(),
            digest: Some(api::Digest {
                hash: format!("{:x}", Sha256::digest(blob(1).1)),
                size_bytes: (2 * BLOCK) as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec();
    let key = Sha256::digest(b"compile").into();
    let capacity = (9 * BLOCK + action.len()) as u64;
    let mut owner = Backend::retaining(
        Store::open(&dir.0, capacity, 256, 512).unwrap(),
        RetentionPolicy::Fifo,
        Arc::default(),
    )
    .unwrap();
    for id in 1..=8 {
        let (hash, data) = blob(id);
        owner.put(hash, &data).unwrap();
    }
    owner.put_action(key, 7, &action).unwrap();
    let Backend::Retaining(retaining, _) = &owner else {
        unreachable!()
    };
    let monitor = retaining.monitor();
    let store = Arc::new(RwLock::new(owner));
    let uploads = Arc::new(Uploads::default());
    let queue = Arc::new(Queue::observed(uploads.clone()));

    // No prior capacity refusal or replacement. Hold a reader until all
    // four independent calls are pending, so none can take the direct path.
    let reader = store.read().unwrap();
    let mut callers = Vec::new();
    for id in 9..=12 {
        let queue = queue.clone();
        let store = store.clone();
        callers.push(thread::spawn(move || {
            let (cancel, _alive) = oneshot::channel();
            let (key, data) = blob(id);
            queue.submit(&store, vec![BatchInput::new(key, data)], cancel)
        }));
    }
    wait_until("first wave did not queue", || {
        queue
            .pending
            .try_lock()
            .is_ok_and(|pending| pending.jobs.len() == 4)
    });
    assert_eq!(uploads.snapshot().queued, 0);
    drop(reader);
    wait_until("first wave did not drain", || {
        callers.iter().all(thread::JoinHandle::is_finished)
    });
    for caller in callers {
        let reply = caller.join().unwrap().unwrap();
        assert_eq!(reply.len(), 1);
        reply.into_iter().next().unwrap().unwrap();
    }
    let counts = uploads.snapshot();
    assert_eq!((counts.direct, counts.queued), (0, 4));
    assert_eq!((counts.flushes, counts.failures), (4, 0));
    let outcomes = monitor.snapshot();
    assert_eq!(
        (outcomes.stored, outcomes.full, outcomes.invalid),
        (8, 0, 0)
    );
    assert_eq!(
        (outcomes.gap, outcomes.tail, outcomes.inspections),
        (4, 0, 5)
    );

    // FIFO skips the action pin, then evicts 2..=5 in any submission order.
    let db = store.read().unwrap();
    for id in 1..=12 {
        let (hash, bytes) = blob(id);
        let expected = (id == 1 || id >= 6).then_some(bytes);
        assert!(
            db.get(hash, (2 * BLOCK) as u64).unwrap() == expected,
            "blob {id}"
        );
    }
    assert_eq!(db.get_action(key, 7).unwrap(), Some(action));
}
