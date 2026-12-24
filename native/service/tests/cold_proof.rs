use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const LARGE: usize = 16 << 20;
const CAPACITY: u64 = (32 << 20) as u64;
const RANGE_START: usize = 7 << 20;
const RANGE_LEN: usize = 4096;

struct PrivateDir(PathBuf);

impl PrivateDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let path = std::env::temp_dir().join(format!(
                "forge-cold-proof-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let mut builder = fs::DirBuilder::new();
            match builder.mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create private test directory: {error}"),
            }
        }
    }
}

impl Drop for PrivateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn distinct_data(size: usize, seed: u64) -> Vec<u8> {
    let mut state = seed;
    (0..size)
        .map(|_| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 56) as u8
        })
        .collect()
}

fn open_store(dir: &Path) -> io::Result<Store> {
    Store::open(dir, CAPACITY, 4, 4096)
}

fn corrupt_byte(path: &Path, offset: u64) -> io::Result<u8> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut byte = [0];
    io::Read::read_exact(&mut file, &mut byte)?;
    file.seek(SeekFrom::Start(offset))?;
    byte[0] ^= 0x80;
    file.write_all(&byte)?;
    file.sync_all()?;
    Ok(byte[0] ^ 0x80)
}

fn restore_byte(path: &Path, offset: u64, byte: u8) -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&[byte])?;
    file.sync_all()
}

#[test]
fn verifies_large_repeated_and_distinct_objects_and_keeps_cold_ranges_small() {
    let dir = PrivateDir::new();
    let mut store = open_store(&dir.0).unwrap();
    let repeated = vec![0x5a; LARGE];
    let distinct = distinct_data(LARGE, 0x00c0_1d5e_ed16);
    let repeated_key = key(&repeated);
    let distinct_key = key(&distinct);
    store.put(repeated_key, &repeated).unwrap();
    store.put(distinct_key, &distinct).unwrap();

    for (object_key, data) in [(repeated_key, &repeated), (distinct_key, &distinct)] {
        let range = RANGE_START..RANGE_START + RANGE_LEN;
        let bytes = store
            .get_range(object_key, LARGE as u64, range.clone())
            .unwrap()
            .unwrap();
        assert_eq!(bytes.as_slice(), &data[range]);
        assert_eq!(bytes.len(), RANGE_LEN);
        assert!(bytes.capacity() <= RANGE_LEN);
    }
    assert!(store.verify(repeated_key, LARGE as u64).unwrap());
    assert!(store.verify(distinct_key, LARGE as u64).unwrap());
}

#[test]
fn missing_and_wrong_size_proofs_are_false() {
    let dir = PrivateDir::new();
    let mut store = open_store(&dir.0).unwrap();
    let data = distinct_data(64 * 1024, 0x51_20_25);
    let digest = key(&data);
    store.put(digest, &data).unwrap();

    assert!(!store.verify([0x33; 32], data.len() as u64).unwrap());
    assert!(!store.verify(digest, data.len() as u64 - 1).unwrap());
    assert!(
        store
            .get_range([0x33; 32], data.len() as u64, 0..1)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_range(digest, data.len() as u64 - 1, 0..1)
            .unwrap()
            .is_none()
    );
}

#[test]
fn cold_small_range_detects_corruption_outside_returned_bytes_and_can_retry() {
    let dir = PrivateDir::new();
    let mut store = open_store(&dir.0).unwrap();
    let data = distinct_data(LARGE, 0xfeed_0101);
    let digest = key(&data);
    store.put(digest, &data).unwrap();
    let payload = dir.0.join("payload.v1.seg");

    let original = corrupt_byte(&payload, (LARGE - 1) as u64).unwrap();
    let error = store
        .get_range(digest, LARGE as u64, 0..RANGE_LEN)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);

    restore_byte(&payload, (LARGE - 1) as u64, original).unwrap();
    let bytes = store
        .get_range(digest, LARGE as u64, 0..RANGE_LEN)
        .unwrap()
        .unwrap();
    assert_eq!(bytes.as_slice(), &data[..RANGE_LEN]);
    assert!(bytes.capacity() <= RANGE_LEN);
}

#[test]
fn verify_rechecks_full_payload_after_range_proof_was_warmed() {
    let dir = PrivateDir::new();
    let mut store = open_store(&dir.0).unwrap();
    let data = distinct_data(LARGE, 0xface_b00c);
    let digest = key(&data);
    store.put(digest, &data).unwrap();

    let warm = store
        .get_range(digest, LARGE as u64, RANGE_START..RANGE_START + RANGE_LEN)
        .unwrap()
        .unwrap();
    assert_eq!(warm.as_slice(), &data[RANGE_START..RANGE_START + RANGE_LEN]);
    assert!(store.verify(digest, LARGE as u64).unwrap());

    let payload = dir.0.join("payload.v1.seg");
    let original = corrupt_byte(&payload, (LARGE - 1) as u64).unwrap();
    let result = store.verify(digest, LARGE as u64);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);

    restore_byte(&payload, (LARGE - 1) as u64, original).unwrap();
    assert!(store.verify(digest, LARGE as u64).unwrap());
}

#[test]
fn empty_ranges_still_require_a_valid_full_object_proof() {
    let dir = PrivateDir::new();
    let mut store = open_store(&dir.0).unwrap();
    let data = distinct_data(LARGE, 0x00ee_7711);
    let digest = key(&data);
    store.put(digest, &data).unwrap();
    let payload = dir.0.join("payload.v1.seg");

    let original = corrupt_byte(&payload, (LARGE - 1) as u64).unwrap();
    assert_eq!(
        store
            .get_range(digest, LARGE as u64, RANGE_START..RANGE_START)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    restore_byte(&payload, (LARGE - 1) as u64, original).unwrap();
    assert_eq!(
        store
            .get_range(digest, LARGE as u64, RANGE_START..RANGE_START)
            .unwrap()
            .unwrap(),
        Vec::<u8>::new()
    );
}

#[test]
fn verify_empty_object_checks_its_digest() {
    let dir = PrivateDir::new();
    let store = open_store(&dir.0).unwrap();
    let empty_key: [u8; 32] = Sha256::digest([]).into();
    assert!(store.verify(empty_key, 0).unwrap());
    assert!(!store.verify([0x44; 32], 0).unwrap());
}
