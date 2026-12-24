use super::super::member::{MEMBER, checksum};
use super::*;
use failed_sync::{Timing, inject};

#[test]
fn identity_survives_reopen_and_reads_never_publish() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
    let mut store = open();
    store.put(digest(b"old"), b"old").unwrap();
    assert_eq!(store.member_id().unwrap(), None);
    drop(store);
    let mut store = open();
    assert_eq!(store.member_id().unwrap(), None);
    let id = store.ensure_member_id().unwrap();
    assert_ne!(id, [0; 32]);
    drop(store);
    let mut store = open();
    let fault = inject(&mut store, &dir.0);
    fault.arm(1, Timing::Before);
    assert_eq!(store.member_id().unwrap(), Some(id));
    assert_eq!(store.ensure_member_id().unwrap(), id);
    assert_eq!(store.audit(None).unwrap().end, 3);
    assert!(!fault.fired());
    let other = Dir::new();
    let mut second = Store::open(&other.0, 1024, 4, 8).unwrap();
    assert_ne!(second.ensure_member_id().unwrap(), id);
}

#[test]
fn damaged_identity_is_never_replaced() {
    for fault in 0..4 {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 1024, 4, 8);
        let mut store = open().unwrap();
        let id = store.ensure_member_id().unwrap();
        let tx = store.db.begin_write().unwrap();
        {
            let mut table = tx.open_table(MEMBER).unwrap();
            match fault {
                0 => {
                    table.remove(0).unwrap();
                }
                1 => {
                    table.insert(1, (&id, &checksum(id))).unwrap();
                }
                2 => {
                    table.insert(0, (&[0; 32], &checksum([0; 32]))).unwrap();
                }
                _ => {
                    let mut bad = checksum(id);
                    bad[0] ^= 1;
                    table.insert(0, (&id, &bad)).unwrap();
                }
            }
        }
        tx.commit().unwrap();
        assert_eq!(
            store.member_id().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert!(store.ensure_member_id().is_err());
        assert!(store.audit(None).is_err());
        drop(store);
        assert!(matches!(open(), Err(e) if e.kind() == ErrorKind::InvalidData));
    }
}

#[test]
fn uncertain_member_publication_requires_reopen() {
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
        let mut store = open();
        let fault = inject(&mut store, &dir.0);
        fault.arm(1, timing);
        assert!(store.ensure_member_id().is_err());
        assert!(fault.fired());
        assert!(store.member_id().is_err());
        assert!(store.ensure_member_id().is_err());
        drop(store);
        let mut store = open();
        let recovered = store.member_id().unwrap();
        let id = store.ensure_member_id().unwrap();
        if let Some(previous) = recovered {
            assert_eq!(previous, id);
        }
        drop(store);
        assert_eq!(open().member_id().unwrap(), Some(id));
    }
}
