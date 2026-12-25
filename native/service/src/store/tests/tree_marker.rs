//! The directory format fence and action usage must commit together.

use super::*;
use crate::store::{cas_dir::Dir, member::MEMBER};
use failed_sync::{Timing, inject};

const ACTION: Key = [27; 32];
const SIZE: u64 = 13;
const LIMIT: u64 = 4096;

fn record() -> Vec<u8> {
    // ActionResult.output_directories contains one ordered Tree at path "d".
    let mut action = vec![0x1a, 75, 0x0a, 1, b'd', 0x1a, 68, 0x0a, 64];
    action.extend_from_slice(&[b'1'; 64]);
    action.extend_from_slice(&[0x10, 1, 0x20, 1]);

    let mut row = b"\0forge-action\x01".to_vec();
    row.extend_from_slice(&(action.len() as u32).to_be_bytes());
    row.extend_from_slice(&2u16.to_be_bytes());
    row.extend_from_slice(&action);
    for key in [[0x11; 32], [0x22; 32]] {
        row.extend_from_slice(&key);
        row.extend_from_slice(&1u64.to_be_bytes());
    }
    row
}

fn binding(id: Key) -> Key {
    digest(&[b"forge-member-v2\0tree-action\0".as_slice(), &id].concat())
}

// The previous open used this exact single-row test before admitting a store.
fn old_reader_accepts(tx: &redb::ReadTransaction) -> bool {
    match tx.open_table(MEMBER) {
        Ok(table) => {
            table.len().unwrap() == 1
                && table.get(0).unwrap().is_some_and(|row| {
                    let (id, hash) = row.value();
                    *id != [0; 32] && member::checksum(*id) == *hash
                })
        }
        Err(redb::TableError::TableDoesNotExist(_)) => true,
        Err(error) => panic!("old member table: {error}"),
    }
}

fn marker(store: &Store) -> Option<(Key, Key)> {
    let tx = store.db.begin_read().unwrap();
    match tx.open_table(MEMBER) {
        Ok(table) => table.get(1).unwrap().map(|row| {
            let (id, hash) = row.value();
            (*id, *hash)
        }),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(error) => panic!("member table: {error}"),
    }
}

#[test]
fn tree_marker_is_atomic_sticky_and_preserves_the_member_pin() {
    for assigned in [false, true] {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, LIMIT, 8, 8).unwrap();
        let id = assigned.then(|| store.ensure_member_id().unwrap());
        store.put_action(ACTION, SIZE, b"").unwrap();
        assert_eq!(marker(&store), None);
        let before = store.db.begin_read().unwrap();
        assert!(old_reader_accepts(&before));

        let data = record();
        store.put_action(ACTION, SIZE, &data).unwrap();
        // A reader pinned before publication still sees a legacy action and
        // its legacy membership. A new snapshot sees neither half alone.
        assert!(old_reader_accepts(&before));
        assert_eq!(
            before
                .open_table(ACTIONS)
                .unwrap()
                .get((&ACTION, SIZE))
                .unwrap()
                .unwrap()
                .value()
                .1,
            b""
        );
        drop(before);
        assert!(!old_reader_accepts(&store.db.begin_read().unwrap()));
        assert_eq!(
            store.get_action(ACTION, SIZE).unwrap().as_deref(),
            Some(data.as_slice())
        );
        let bound = id.unwrap_or_default();
        assert_eq!(marker(&store), Some((bound, binding(bound))));
        drop(store);

        let mut reopened = Store::open_existing(&dir.0, LIMIT, 8, 8).unwrap();
        assert_eq!(reopened.member_id().unwrap(), id);
        assert_eq!(marker(&reopened), Some((bound, binding(bound))));
        let pin = reopened.ensure_member_id().unwrap();
        if let Some(id) = id {
            assert_eq!(pin, id);
        }
        assert_eq!(marker(&reopened), Some((pin, binding(pin))));
        reopened.put_action(ACTION, SIZE, b"\x20\x07").unwrap();
        drop(reopened);

        let reopened = Store::open_existing(&dir.0, LIMIT, 8, 8).unwrap();
        assert_eq!(reopened.member_id().unwrap(), Some(pin));
        assert_eq!(marker(&reopened), Some((pin, binding(pin))));
        assert!(!old_reader_accepts(&reopened.db.begin_read().unwrap()));
        assert_eq!(
            reopened.get_action(ACTION, SIZE).unwrap().as_deref(),
            Some(b"\x20\x07".as_slice())
        );
    }
}

#[test]
fn tree_marker_ignores_legacy_and_malformed_opaque_action_bytes() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, LIMIT, 8, 8).unwrap();
    let data = record();
    let mut wrong_version = data.clone();
    wrong_version[b"\0forge-action".len()] = 2;
    let mut duplicate = data.clone();
    let end = duplicate.len();
    duplicate.copy_within(end - 80..end - 40, end - 40);
    let mut trailing = data.clone();
    trailing.push(0);
    for opaque in [
        b"".as_slice(),
        b"\x20\x07",
        b"\0forge-action\x01",
        &wrong_version,
        &duplicate,
        &trailing,
        &data[..data.len() - 1],
    ] {
        store.put_action(ACTION, SIZE, opaque).unwrap();
        assert_eq!(
            store.get_action(ACTION, SIZE).unwrap().as_deref(),
            Some(opaque)
        );
        assert_eq!(marker(&store), None);
        assert!(old_reader_accepts(&store.db.begin_read().unwrap()));
    }
}

#[test]
fn tree_marker_is_absent_after_quota_refusal() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, LIMIT, 1, 8).unwrap();
    let id = store.ensure_member_id().unwrap();
    store.put_action(ACTION, SIZE, b"").unwrap();
    let rejected = [81; 32];
    assert_eq!(
        store
            .put_action(rejected, SIZE, &record())
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(marker(&store), None);
    drop(store);
    let reopened = Store::open_existing(&dir.0, LIMIT, 1, 8).unwrap();
    assert_eq!(reopened.member_id().unwrap(), Some(id));
    assert!(old_reader_accepts(&reopened.db.begin_read().unwrap()));
    assert_eq!(reopened.get_action(rejected, SIZE).unwrap(), None);
}

#[test]
fn tree_marker_is_published_only_when_an_unfenced_tree_is_republished() {
    let dir = Dir::new();
    let store = Store::open(&dir.0, LIMIT, 8, 8).unwrap();
    let data = record();
    // Construct the layout a pre-fence development build could write.
    let mut tx = store.db.begin_write().unwrap();
    tx.set_durability(Durability::Immediate);
    tx.open_table(ACTIONS)
        .unwrap()
        .insert(
            (&ACTION, SIZE),
            (&action_digest(ACTION, SIZE, &data), data.as_slice()),
        )
        .unwrap();
    tx.open_table(USAGE)
        .unwrap()
        .insert(1, (1, data.len() as u64))
        .unwrap();
    tx.commit().unwrap();
    drop(store);

    let mut reopened = Store::open_existing(&dir.0, LIMIT, 8, 8).unwrap();
    assert_eq!(
        reopened.get_action(ACTION, SIZE).unwrap().as_deref(),
        Some(data.as_slice())
    );
    assert!(old_reader_accepts(&reopened.db.begin_read().unwrap()));
    reopened.put_action(ACTION, SIZE, &data).unwrap();
    assert_eq!(marker(&reopened), Some(([0; 32], binding([0; 32]))));
    let tx = reopened.db.begin_read().unwrap();
    assert!(!old_reader_accepts(&tx));
    assert_eq!(
        action_usage(&tx.open_table(USAGE).unwrap()).unwrap(),
        (1, data.len() as u64)
    );
}

#[test]
fn tree_marker_rejects_corrupt_wrong_row_and_wrong_pin() {
    for case in 0..4 {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, LIMIT, 8, 8).unwrap();
        let id = store.ensure_member_id().unwrap();
        store.put_action(ACTION, SIZE, &record()).unwrap();
        let tx = store.db.begin_write().unwrap();
        {
            let mut table = tx.open_table(MEMBER).unwrap();
            match case {
                0 => {
                    let mut damaged = binding(id);
                    damaged[0] ^= 1;
                    table.insert(1, (&id, &damaged)).unwrap();
                }
                1 => {
                    table.remove(1).unwrap();
                    table.insert(2, (&id, &binding(id))).unwrap();
                }
                2 => {
                    let mut other = id;
                    other[0] ^= 1;
                    table.insert(1, (&other, &binding(other))).unwrap();
                }
                _ => {
                    table.remove(0).unwrap();
                }
            }
        }
        tx.commit().unwrap();
        assert_eq!(
            store.member_id().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert!(store.ensure_member_id().is_err());
        drop(store);
        assert!(
            matches!(Store::open_existing(&dir.0, LIMIT, 8, 8), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
    }
}

#[test]
fn tree_marker_tracks_the_action_revision_after_a_failed_sync() {
    for timing in [Timing::Before, Timing::After] {
        for assigned in [false, true] {
            let dir = Dir::new();
            let mut store = Store::open(&dir.0, LIMIT, 8, 8).unwrap();
            let id = assigned.then(|| store.ensure_member_id().unwrap());
            store.put_action(ACTION, SIZE, b"").unwrap();
            let fault = inject(&mut store, &dir.0);
            fault.arm(1, timing);
            let data = record();
            assert!(store.put_action(ACTION, SIZE, &data).is_err());
            assert!(fault.fired());
            assert!(store.member_id().is_err());
            assert!(store.get_action(ACTION, SIZE).is_err());
            drop(store);

            let reopened = Store::open_existing(&dir.0, LIMIT, 8, 8).unwrap();
            let actual = reopened.get_action(ACTION, SIZE).unwrap().unwrap();
            assert!(actual.is_empty() || actual == data);
            if matches!(timing, Timing::After) {
                assert_eq!(actual, data);
            }
            let upgraded = actual == data;
            let tx = reopened.db.begin_read().unwrap();
            assert_eq!(old_reader_accepts(&tx), !upgraded);
            assert_eq!(
                action_usage(&tx.open_table(USAGE).unwrap()).unwrap(),
                (1, actual.len() as u64)
            );
            let bound = id.unwrap_or_default();
            assert_eq!(marker(&reopened), upgraded.then(|| (bound, binding(bound))));
            assert_eq!(reopened.member_id().unwrap(), id);
        }
    }
}
