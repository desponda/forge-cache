//! Strict Store reopen against original Linux file pins.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

use cas_dir::Dir;
use forge_service::store::Store;
use rustix::fs::{Mode, OFlags, open};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io,
    os::unix::fs::MetadataExt,
    path::Path,
};

const CAPACITY: u64 = 1 << 20;
const FILES: [&str; 2] = ["payload.v1.seg", "index.v1.redb"];
const DATA: &[u8] = b"acknowledged bytes on the original pinned Store";

fn pins(dir: &Path) -> [File; 2] {
    FILES.map(|name| {
        File::from(
            open(
                dir.join(name),
                OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .unwrap(),
        )
    })
}

fn reopen(dir: &Path, [payload, index]: &[File; 2]) -> io::Result<Store> {
    Store::open_pinned(
        dir,
        CAPACITY,
        8,
        16,
        [payload.try_clone()?, index.try_clone()?],
    )
}

fn seed(dir: &Path) -> ([File; 2], [u8; 32]) {
    let mut store = Store::open(dir, CAPACITY, 8, 16).unwrap();
    let member = store.ensure_member_id().unwrap();
    store.put(Sha256::digest(DATA).into(), DATA).unwrap();
    drop(store);
    (pins(dir), member)
}

fn assert_original(dir: &Path, originals: &[File; 2], member: [u8; 32]) {
    let store = reopen(dir, originals).unwrap();
    assert_eq!(store.member_id().unwrap(), Some(member));
    assert_eq!(
        store
            .get(Sha256::digest(DATA).into(), DATA.len() as u64)
            .unwrap()
            .as_deref(),
        Some(DATA)
    );
}

#[test]
fn either_byte_identical_replacement_is_refused_until_the_original_is_restored() {
    let dir = Dir::new();
    let (originals, member) = seed(&dir.0);
    let parked = dir.0.join("parked");
    for (name, reason) in FILES.into_iter().zip([
        "payload file identity changed",
        "index file identity changed",
    ]) {
        let path = dir.0.join(name);
        fs::rename(&path, &parked).unwrap();
        fs::copy(&parked, &path).unwrap();
        let bytes = fs::read(&parked).unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_ne!(
            fs::metadata(&path).unwrap().ino(),
            fs::metadata(&parked).unwrap().ino()
        );
        let error = reopen(&dir.0, &originals)
            .err()
            .expect("pinned reopen accepted a copy");
        assert_eq!(error.to_string(), reason);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        fs::rename(&parked, &path).unwrap();
        assert_original(&dir.0, &originals, member);
    }
}

#[test]
fn pinned_reopen_never_initializes_a_missing_or_empty_pair() {
    let dir = Dir::new();
    let (originals, member) = seed(&dir.0);
    for name in FILES {
        let path = dir.0.join(name);
        let parked = dir.0.join("parked");
        fs::rename(&path, &parked).unwrap();
        assert!(reopen(&dir.0, &originals).is_err());
        assert!(!path.exists(), "pinned reopen created missing {name}");
        fs::rename(&parked, &path).unwrap();
    }
    assert_original(&dir.0, &originals, member);

    let empty = Dir::new();
    assert!(reopen(&empty.0, &originals).is_err());
    assert!(fs::read_dir(&empty.0).unwrap().next().is_none());
    for name in FILES {
        File::create_new(empty.0.join(name)).unwrap();
    }
    assert!(reopen(&empty.0, &pins(&empty.0)).is_err());
    for name in FILES {
        assert_eq!(fs::metadata(empty.0.join(name)).unwrap().len(), 0);
    }
}

#[test]
fn pinned_reopen_still_requires_both_original_file_locks() {
    let dir = Dir::new();
    let (originals, member) = seed(&dir.0);
    let payload = File::options()
        .read(true)
        .write(true)
        .open(dir.0.join(FILES[0]))
        .unwrap();
    payload.try_lock().unwrap();
    let error = reopen(&dir.0, &originals)
        .err()
        .expect("ignored original payload lock");
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    drop(payload);

    let index = redb::Database::open(dir.0.join(FILES[1])).unwrap();
    let error = reopen(&dir.0, &originals)
        .err()
        .expect("ignored original index lock");
    assert!(matches!(
        error
            .get_ref()
            .and_then(|error| error.downcast_ref::<redb::DatabaseError>()),
        Some(redb::DatabaseError::DatabaseAlreadyOpen)
    ));
    drop(index);
    assert_original(&dir.0, &originals, member);
}
