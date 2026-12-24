#![cfg(target_os = "linux")]

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::sync::{RwLock, TryLockError, mpsc};
use std::time::Duration;

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

#[test]
fn readers_never_observe_reused_tail_bytes_under_an_old_digest() {
    check_replacement(false);
}

#[test]
fn readers_never_observe_reused_interior_bytes_under_an_old_digest() {
    check_replacement(true);
}

fn check_replacement(interior: bool) {
    const SIZE: u64 = 4096;
    const WAIT: Duration = Duration::from_secs(10);
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, 2 * SIZE, 2, 2).unwrap();
    let blobs: Vec<_> = (0..18u8)
        .map(|byte| {
            let data = vec![byte; SIZE as usize];
            let key: [u8; 32] = Sha256::digest(&data).into();
            (key, data)
        })
        .collect();
    let mut db = open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    // The immutable survivor follows the victim only in the interior case.
    for i in if interior { [1, 0] } else { [0, 1] } {
        let (key, data) = &blobs[i];
        db.put(*key, data).unwrap();
    }
    let store = RwLock::new(db);
    let read = |db: &Store, i: usize| db.get(blobs[i].0, SIZE).unwrap();
    let check = |db: &Store, live: usize| {
        for (i, (_, data)) in blobs.iter().enumerate() {
            assert_eq!(read(db, i).as_ref(), (i == 0 || i == live).then_some(data));
        }
    };

    std::thread::scope(|scope| {
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (go, start) = mpsc::channel();
                let (done, ack) = mpsc::channel();
                let (store, blobs) = (&store, &blobs);
                scope.spawn(move || {
                    for (i, (_, expected)) in blobs.iter().enumerate().take(blobs.len() - 1).skip(1)
                    {
                        let guard = store.read().unwrap();
                        check(&guard, i);
                        let held = read(&guard, i).unwrap();
                        done.send(()).unwrap();
                        start.recv_timeout(WAIT).unwrap();
                        drop(guard);

                        // This read can race either side of the writer's critical section.
                        if let Some(data) = read(&store.read().unwrap(), i) {
                            assert_eq!(&data, expected);
                        }
                        start.recv_timeout(WAIT).unwrap();
                        assert_eq!(&held, expected);
                        check(&store.read().unwrap(), i + 1);
                    }
                });
                (go, ack)
            })
            .collect();
        for i in 1..blobs.len() - 1 {
            for (_, ack) in &readers {
                ack.recv_timeout(WAIT).unwrap();
            }
            assert!(matches!(store.try_write(), Err(TryLockError::WouldBlock)));
            for (go, _) in &readers {
                go.send(()).unwrap();
            }
            {
                let mut db = store.write().unwrap();
                let (next, data) = &blobs[i + 1];
                if interior {
                    assert_eq!(db.evict_for_gap(blobs[i].0, SIZE).unwrap(), Some(SIZE));
                    assert!(read(&db, i).is_none());
                    db.put_reusing_gap(*next, data).unwrap();
                } else {
                    assert_eq!(db.evict_tail(blobs[i].0, SIZE).unwrap(), Some(SIZE));
                    db.put(*next, data).unwrap();
                }
                assert_eq!(
                    db.ownership(blobs[0].0).unwrap().unwrap().exclusive_bytes,
                    SIZE
                );
            }
            for (go, _) in &readers {
                go.send(()).unwrap();
            }
        }
    });

    drop(store);
    let db = open();
    let audit = db.audit(None).unwrap();
    assert_eq!((audit.end, audit.parts), (2 * SIZE, 2));
    check(&db, blobs.len() - 1);
}
