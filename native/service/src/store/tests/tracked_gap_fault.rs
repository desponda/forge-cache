use super::*;
use failed_sync::{Timing, inject};

const BLOCK: u64 = 4096;

fn decode(data: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    Ok(vec![(data.try_into().unwrap(), BLOCK)])
}

#[test]
fn failed_tracked_gap_commit_requires_recovery_before_reuse() {
    for previous_two_phase in [false, true] {
        for nth in [1, 2] {
            for timing in [Timing::Before, Timing::After] {
                recover_gap(previous_two_phase, nth, timing);
            }
        }
    }
}

fn recover_gap(previous_two_phase: bool, nth: usize, timing: Timing) {
    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let open = || Store::open(&dir.0, 3 * BLOCK + 32, 8, 8).unwrap();
    let [left, victim, right, refill] = [1, 2, 3, 4].map(|byte| vec![byte; BLOCK as usize]);
    let old = digest(&victim);
    let new = digest(&refill);
    let action = digest(b"action");
    let mut db = open();
    for data in [&left, &victim, &right] {
        db.put(digest(data), data).unwrap();
    }
    db.put_action(action, 6, &digest(&right)).unwrap();
    let fault = inject(&mut db, &dir.0);
    db.enable_ownership_with_actions(decode).unwrap();
    // The previous primary slot affects which revision wins after phase one.
    let mut tx = db.db.begin_write().unwrap();
    tx.set_durability(Durability::Immediate);
    tx.set_two_phase_commit(previous_two_phase);
    tx.commit().unwrap();

    fault.arm(nth, timing);
    assert!(db.evict_for_gap(old, BLOCK).is_err());
    assert!(fault.fired());
    assert!(db.owners.is_none());
    assert!(db.indexed_bytes.is_none());
    assert!(db.get(old, BLOCK).is_err());
    assert!(db.get_action(action, 6).is_err());
    assert!(db.put_reusing_gap(new, &refill).is_err());
    assert!(db.enable_ownership_with_actions(decode).is_err());
    assert!(db.trim().is_err());
    drop(db);
    // The old revision may still reference the middle block.
    let original = [&left[..], &victim, &right].concat();
    assert_eq!(std::fs::read(&path).unwrap(), original);

    let check = |db: &Store, has_old: bool, has_new: bool| {
        for (data, present) in [
            (&left, true),
            (&victim, has_old),
            (&right, true),
            (&refill, has_new),
        ] {
            let key = digest(data);
            assert_eq!(
                db.get(key, BLOCK).unwrap().as_ref(),
                present.then_some(data)
            );
            let owner = db.ownership(key).unwrap();
            assert_eq!(owner.is_some(), present);
            if let Some(owner) = owner {
                assert_eq!(owner.exclusive_bytes, BLOCK);
                assert_eq!(owner.dependent_actions, Some(u64::from(data == &right)));
            }
        }
        assert_eq!(db.get_action(action, 6).unwrap().unwrap(), digest(&right));
        let parts = 2 + u64::from(has_old || has_new);
        let audit = db.audit(None).unwrap();
        assert_eq!(
            (audit.parts, audit.end, audit.actions, audit.action_bytes),
            (parts, 3 * BLOCK, 1, 32)
        );
        assert_eq!(db.indexed_bytes, Some(parts * BLOCK));
    };

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    let removed = !db.contains(old, BLOCK).unwrap();
    if matches!(timing, Timing::After) {
        if nth == 2 {
            assert!(removed, "lost final acknowledgement");
        } else if previous_two_phase {
            assert!(!removed, "phase one replaced the prior two-phase revision");
        }
    }
    check(&db, !removed, false);
    assert_eq!(db.trim().unwrap(), 0);
    if !removed {
        assert_eq!(
            db.put_reusing_gap(new, &refill).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(db.evict_for_gap(old, BLOCK).unwrap(), Some(BLOCK));
    }
    check(&db, false, false);
    assert_eq!(std::fs::read(&path).unwrap(), original);
    db.put_reusing_gap(new, &refill).unwrap();
    check(&db, false, true);
    drop(db);

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    check(&db, false, true);
    assert_eq!(
        std::fs::read(path).unwrap(),
        [&left[..], &refill, &right].concat()
    );
}
