use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

const KEEP: &[u8] = b"keep";
const TAIL: &[u8] = b"tail";
const NEW: &[u8] = b"new";
const PAD: &[u8] = &[1; 4092];
const CUT: usize = 256 << 10;
const OLD: &[u8] = &[2; CUT + 4096];
const REPLACEMENT: &[u8] = &[3; CUT + 4096];
const ACTION: &[u8] = b"action";

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn open(dir: &Path) -> Store {
    let mut db = Store::open(dir, CUT as u64 + 9216, 8, 16).unwrap();
    // The fixture encodes a single referenced object as its literal bytes.
    db.enable_ownership_with_actions(|data| Ok(vec![(key(data), data.len() as u64)]))
        .unwrap();
    db
}

fn check_blob(db: &Store, data: &[u8], live: bool) {
    let size = data.len() as u64;
    assert_eq!(db.contains(key(data), size).unwrap(), live);
    assert_eq!(
        db.get(key(data), size).unwrap().as_deref(),
        live.then_some(data)
    );
}

fn check(db: &Store, tail: bool, new: bool) {
    for (data, live) in [(KEEP, true), (TAIL, tail), (NEW, new)] {
        check_blob(db, data, live);
    }
    assert_eq!(db.get_action(key(ACTION), 6).unwrap().unwrap(), KEEP);
    assert!(db.get_action(key(b"late"), 4).unwrap().is_none());
}

pub fn seed(dir: &Path, case: &str) {
    let mut db = open(dir);
    db.put(key(KEEP), KEEP).unwrap();
    db.put_action(key(ACTION), 6, KEEP).unwrap();
    let gap = case.starts_with("gap-");
    if gap {
        // The old blob starts at the second block. Leave enough
        // append capacity for the poison checks but not a replacement.
        db.put(key(PAD), PAD).unwrap();
        db.put(key(OLD), OLD).unwrap();
    }
    db.put(key(TAIL), TAIL).unwrap();
    if gap {
        assert_eq!(
            db.evict(key(OLD), |data| Ok(vec![(key(data), data.len() as u64)]))
                .unwrap(),
            Some((0, 0))
        );
    }
    check(&db, true, false);
}

pub fn exercise(dir: &Path, case: &str) {
    let mut db = open(dir);
    let error = match case {
        "fdatasync" => db.put(key(NEW), NEW).unwrap_err(),
        "ftruncate" | "fsync" => db.evict_tail(key(TAIL), 4).unwrap_err(),
        "gap-pwrite64" | "gap-second-pwrite64" | "gap-fsync" => db
            .put_reusing_gap(key(REPLACEMENT), REPLACEMENT)
            .unwrap_err(),
        _ => panic!("unexpected case"),
    };
    assert_eq!(error.raw_os_error(), Some(5));
    assert!(db.put_action(key(b"late"), 4, KEEP).is_err());
    assert!(db.put(key(NEW), NEW).is_err());
    assert!(db.trim().is_err());
    if case.starts_with("gap-") {
        assert!(db.put_reusing_gap(key(REPLACEMENT), REPLACEMENT).is_err());
        check_gap(&db, false);
    } else {
        check(&db, case == "fdatasync", false);
    }
}

pub fn verify(dir: &Path, case: &str) {
    // These are process-exit observations, not power-loss guarantees.
    if case.starts_with("gap-") {
        let path = dir.join("payload.v1.seg");
        let written = match case {
            "gap-pwrite64" => 0,
            "gap-second-pwrite64" => CUT,
            "gap-fsync" => REPLACEMENT.len(),
            _ => unreachable!(),
        };
        assert_eq!(
            fs::read(&path).unwrap(),
            [KEEP, PAD, &REPLACEMENT[..written], &OLD[written..], TAIL].concat()
        );
        let mut db = open(dir);
        check_gap(&db, false);
        db.put_reusing_gap(key(REPLACEMENT), REPLACEMENT).unwrap();
        drop(db);
        assert_eq!(
            fs::read(path).unwrap(),
            [KEEP, PAD, REPLACEMENT, TAIL].concat()
        );
        check_gap(&open(dir), true);
        return;
    }
    let physical: &[u8] = match case {
        "fdatasync" => b"keeptailnew",
        "ftruncate" => b"keeptail",
        "fsync" => b"keep",
        _ => panic!("unexpected case"),
    };
    let path = dir.join("payload.v1.seg");
    assert_eq!(fs::read(&path).unwrap(), physical);
    let append = case == "fdatasync";
    let end = if append { 8 } else { 4 };
    let mut db = open(dir);
    check(&db, append, false);
    let audit = db.audit(None).unwrap();
    assert_eq!(
        (audit.end, audit.parts, audit.actions, audit.action_bytes),
        (end, end / 4, 1, 4)
    );
    assert_eq!(db.trim().unwrap(), physical.len() as u64 - end);
    assert_eq!(db.trim().unwrap(), 0);
    assert_eq!(fs::read(&path).unwrap(), &physical[..end as usize]);
    if append {
        db.put(key(NEW), NEW).unwrap();
    } else {
        // Metadata removal committed before the failed physical trim.
        assert_eq!(db.evict_tail(key(TAIL), 4).unwrap(), None);
        db.put(key(TAIL), TAIL).unwrap();
        assert_eq!(db.evict_tail(key(TAIL), 4).unwrap(), Some(4));
    }
    drop(db);
    let db = open(dir);
    check(&db, append, append);
    assert_eq!(db.audit(None).unwrap().end, if append { 11 } else { 4 });
    assert_eq!(
        db.ownership(key(KEEP)).unwrap().unwrap().dependent_actions,
        Some(1)
    );
}

fn check_gap(db: &Store, published: bool) {
    check(db, true, false);
    for (data, live) in [(PAD, true), (OLD, false), (REPLACEMENT, published)] {
        check_blob(db, data, live);
    }
}
