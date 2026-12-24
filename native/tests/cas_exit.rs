#![cfg(target_os = "linux")]

use forge_storage::cas::Cas;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::process::Command;
#[path = "support/cas_dir.rs"]
mod cas_dir;
use cas_dir::Dir;
fn sha(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

#[test]
fn acknowledged_put_survives_process_exit() {
    const CHILD: &str = "FORGE_TEST_ACK_CHILD_DIR";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut db = Cas::open(&PathBuf::from(path), 64, 4, 4).unwrap();
        db.put(sha(b"ack"), b"ack").unwrap();
        std::process::exit(43); // Skip all Rust destructors, including SQLite close.
    }
    let dir = Dir::new();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "acknowledged_put_survives_process_exit"])
        .env(CHILD, &dir.0)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(43));
    let db = Cas::open(&dir.0, 64, 4, 4).unwrap();
    assert_eq!(db.get(sha(b"ack")).unwrap(), Some(b"ack".to_vec()));
}
