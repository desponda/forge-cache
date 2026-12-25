use super::*;
use std::fs::{self, OpenOptions};
use std::io::Write;

const CHUNK: usize = 256 << 10;
const SIZE: u64 = (2 * CHUNK) as u64;

fn action_output(data: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let key = data.try_into().map_err(|_| ErrorKind::InvalidData)?;
    Ok(vec![(key, SIZE)])
}

#[test]
fn delayed_duplicate_receipt_changes_legal_victims_under_payload_pressure() {
    let shared = vec![7; CHUNK];
    let mut old = shared.clone();
    old.resize(2 * CHUNK, 8);
    let mut incoming = shared.clone();
    incoming.resize(2 * CHUNK, 9);
    assert!(split(&old).eq(old.chunks(CHUNK)));
    assert!(split(&incoming).eq(incoming.chunks(CHUNK)));
    let (shared_key, old_key, incoming_key) = (digest(&shared), digest(&old), digest(&incoming));
    let action = digest(b"action");

    for (grouped, pinned) in [(true, false), (false, false), (false, true)] {
        let dir = Dir::new();
        let capacity = SIZE + if pinned { old_key.len() as u64 } else { 0 };
        let mut db = Store::open(&dir.0, capacity, 8, 16)
            .unwrap()
            .into_retaining(action_output, RetentionPolicy::Fifo)
            .unwrap();
        assert_eq!(
            db.put(shared_key, &shared).unwrap().placement,
            Placement::Stored
        );
        assert_eq!(db.put(old_key, &old).unwrap().placement, Placement::Stored);
        if pinned {
            db.put_action(action, 1, &old_key).unwrap();
            assert_eq!(
                db.store()
                    .ownership(old_key)
                    .unwrap()
                    .unwrap()
                    .dependent_actions,
                Some(1)
            );
        }
        assert_eq!(db.grouping_budget(), 0);

        if grouped {
            let results = db
                .put_batch(&[(old_key, &old), (incoming_key, &incoming)])
                .unwrap();
            assert_eq!(results.len(), 2);
            assert!(results[0].is_ok());
            assert_eq!(
                results[1].as_ref().unwrap_err().kind(),
                ErrorKind::StorageFull
            );
        } else {
            assert_eq!(db.put(old_key, &old).unwrap().placement, Placement::Stored);
            let expected = if pinned {
                Placement::Full
            } else {
                Placement::Tail(old_key)
            };
            assert_eq!(db.put(incoming_key, &incoming).unwrap().placement, expected);
        }

        drop(db);
        let reopened = Store::open_existing(&dir.0, capacity, 8, 16).unwrap();
        let (survivor, bytes, absent) = if grouped || pinned {
            (old_key, &old, incoming_key)
        } else {
            (incoming_key, &incoming, old_key)
        };
        assert!(
            reopened.get(shared_key, CHUNK as u64).unwrap().as_deref() == Some(shared.as_slice())
        );
        assert!(reopened.get(survivor, SIZE).unwrap().as_deref() == Some(bytes.as_slice()));
        assert!(reopened.get(absent, SIZE).unwrap().is_none());
        assert_eq!(
            reopened.get_action(action, 1).unwrap().as_deref(),
            pinned.then_some(old_key.as_slice())
        );
    }
}

#[test]
fn grouping_with_byte_headroom_can_hide_later_reused_chunk_damage() {
    let shared = vec![7; CHUNK];
    let innocent = vec![9; CHUNK];
    let mut dependent = shared.clone();
    dependent.resize(2 * CHUNK, 8);
    assert!(split(&dependent).eq(dependent.chunks(CHUNK)));
    let (shared_key, innocent_key, dependent_key) =
        (digest(&shared), digest(&innocent), digest(&dependent));

    for grouped in [false, true] {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, (4 * CHUNK) as u64, 1, 8)
            .unwrap()
            .into_retaining(action_output, RetentionPolicy::Fifo)
            .unwrap();
        assert_eq!(
            db.put(shared_key, &shared).unwrap().placement,
            Placement::Stored
        );
        // Both inputs fit the queue's append-byte guard. The store has no
        // free object slots, so only a capacity retry looks at reused chunks.
        assert_eq!(
            db.grouping_budget(),
            (innocent.len() + dependent.len()) as u64
        );
        let path = dir.0.join("payload.v1.seg");
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(&[6]).unwrap();
        file.sync_data().unwrap();
        drop(file);

        if grouped {
            let results = db
                .put_batch(&[(innocent_key, &innocent), (dependent_key, &dependent)])
                .unwrap();
            assert_eq!(results.len(), 2);
            for result in results {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::StorageFull);
            }
        } else {
            assert_eq!(
                db.put(innocent_key, &innocent).unwrap().placement,
                Placement::Full
            );
            assert_eq!(
                db.put(dependent_key, &dependent).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        }

        assert!(!db.requires_reopen());
        assert!(db.store().contains(shared_key, CHUNK as u64).unwrap());
        assert!(!db.store().contains(innocent_key, CHUNK as u64).unwrap());
        assert!(!db.store().contains(dependent_key, SIZE).unwrap());
        let segment = fs::read(&path).unwrap();
        assert_eq!(segment.len(), CHUNK);
        assert_eq!(segment[0], 6);
        assert!(segment[1..] == shared[1..]);
    }
}
