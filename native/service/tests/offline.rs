#![cfg(target_os = "linux")]
use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::process::Command;
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
use cas_dir::Dir;
fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
fn command(dir: &Dir, op: &str) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    c.arg("maintenance").arg(op).arg(&dir.0);
    c
}
#[test]
fn maintenance_never_creates_a_store_or_runs_beside_a_writer() {
    let dir = Dir::new();
    assert!(!command(&dir, "trim").status().unwrap().success());
    assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 0);
    let _owner = Store::open(&dir.0, 1024, 4, 4).unwrap();
    assert!(!command(&dir, "trim").status().unwrap().success());
}
#[test]
fn eviction_reuses_only_verified_suffix() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 8, 8, 8).unwrap();
    let mut store = open();
    for data in [b"aaaa", b"bbbb"] {
        store.put(sha(data), data).unwrap();
    }
    drop(store);
    let file = dir.0.join("payload.v1.seg");
    for (victim, len) in [(b"aaaa", 8), (b"bbbb", 0)] {
        let id = format!("{:x}", Sha256::digest(victim));
        assert!(command(&dir, "evict").arg(id).status().unwrap().success());
        assert_eq!(std::fs::metadata(&file).unwrap().len(), len);
        assert_eq!(open().get(sha(victim), 4).unwrap(), None);
        if len == 8 {
            assert_eq!(open().get(sha(b"bbbb"), 4).unwrap().unwrap(), b"bbbb");
            assert!(open().put(sha(b"cccc"), b"cccc").is_err());
        }
    }
    open().put(sha(b"cccc"), b"cccc").unwrap();
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    for _ in 0..2 {
        assert!(command(&dir, "trim").status().unwrap().success());
        assert_eq!(std::fs::read(&file).unwrap(), b"cccc");
    }
}

#[test]
fn numeric_directories_are_not_maintenance_commands() {
    let dir = Dir::new();
    let path = dir.0.join("9092");
    std::fs::create_dir(&path).unwrap();
    drop(Store::open(&path, 1024, 4, 4).unwrap());
    let payload = path.join("payload.v1.seg");
    std::fs::write(&payload, b"tail").unwrap();
    // Before maintenance existed this would fail because ./trim is absent.
    for args in [vec!["trim", "9092"], vec!["maintenance", "evict", "9092"]] {
        assert!(
            !Command::new(env!("CARGO_BIN_EXE_forge-service"))
                .current_dir(&dir.0)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(std::fs::read(&payload).unwrap(), b"tail");
    }
}

#[test]
fn compact_reuses_a_whole_interior_block() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 12288, 4, 4).unwrap();
    let mut s = open();
    let blocks = [[1u8; 4096], [2; 4096], [3; 4096], [4; 4096]];
    for data in &blocks[..3] {
        s.put(sha(data), data).unwrap();
    }
    s.evict(sha(&blocks[1]), |_| unreachable!()).unwrap();
    assert!(s.put(sha(&blocks[3]), &blocks[3]).is_err());
    assert!(!command(&dir, "compact").status().unwrap().success());
    drop(s);
    let result = command(&dir, "compact").output().unwrap();
    assert!(result.status.success());
    assert_eq!(result.stdout, b"moved_bytes=4096 reclaimed_bytes=4096\n");
    let mut s = open();
    s.put(sha(&blocks[3]), &blocks[3]).unwrap();
    for i in [0, 2, 3] {
        assert_eq!(s.get(sha(&blocks[i]), 4096).unwrap().unwrap(), blocks[i]);
    }
}
