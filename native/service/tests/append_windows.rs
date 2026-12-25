#![cfg(target_os = "linux")]

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{ErrorKind, Read},
};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

const BLOCK: usize = 256 << 10;
const SEED: &[u8] = &[251, 252];
const MIXED: &[u8] = &[16, 251, 17, 252, 17, 1];
const FOLLOWUP: &[u8] = &[251, 17, 18, 17, 1];
const TAIL: &[u8] = b"end";
const BYTES: u64 = (20 * BLOCK + TAIL.len()) as u64;
const PARTS: u64 = (SEED.len() + 16 + MIXED.len() + 1 + FOLLOWUP.len()) as u64;

fn blocks(ids: impl IntoIterator<Item = u8>) -> Vec<u8> {
    // Constant runs cut at the CDC maximum. Distinct byte values make
    // physical placement and repeated references independently observable.
    ids.into_iter()
        .flat_map(|id| std::iter::repeat_n(id, BLOCK))
        .collect()
}

fn key(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn expect(store: &Store, bytes: &[u8]) {
    let actual = store.get(key(bytes), bytes.len() as u64).unwrap().unwrap();
    assert!(
        actual == bytes,
        "readback differs for length {}",
        bytes.len()
    );
}

fn expect_full_layout(store: &Store) {
    let audit = store.audit(None).unwrap();
    assert_eq!((audit.end, audit.parts), (BYTES, PARTS));
    let inventory = store.inventory().unwrap();
    let summary = inventory.summary();
    assert_eq!((summary.objects, summary.chunks), (3, 21));
    assert_eq!(summary.cas_parts, PARTS);
    assert_eq!(summary.committed_end, BYTES);
    assert_eq!(summary.indexed_bytes, Some(BYTES));
    assert_eq!(summary.tail_bytes, 0);
    assert_eq!(summary.bytes_quota.remaining, 0);
    assert_eq!(summary.parts_quota.remaining, 1);
    assert!(summary.segment_writable);
}

#[test]
fn buffered_append_and_partial_sharing_survive_strict_reopen_at_exact_quota() {
    let dir = cas_dir::Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let seed = blocks(SEED.iter().copied());
    let mut large = blocks((1..=16).chain(MIXED.iter().copied()));
    large.extend_from_slice(TAIL);
    let followup = blocks(FOLLOWUP.iter().copied());
    let mut store = Store::open(&dir.0, BYTES, 8, PARTS + 1).unwrap();
    assert_eq!(store.object_limit(), 16 << 20);
    store.enable_occupancy().unwrap();
    store.put(key(&seed), &seed).unwrap();
    store.put(key(&large), &large).unwrap();
    // Seventeen new full chunks and a short tail cannot fit one 4 MiB
    // append group. The follow-up should then append only block 18.
    let main_end = ((2 + 17) * BLOCK + TAIL.len()) as u64;
    assert_eq!(std::fs::metadata(&path).unwrap().len(), main_end);
    store.put(key(&followup), &followup).unwrap();
    expect_full_layout(&store);
    drop(store);

    let mut store = Store::open_existing(&dir.0, BYTES, 8, PARTS + 1).unwrap();
    let boundary = 18 * BLOCK; // Existing seed followed by late-window block 17.
    let range = boundary - 7..boundary + 7;
    let got = store
        .get_range(key(&large), large.len() as u64, range.clone())
        .unwrap()
        .unwrap();
    assert_eq!(got, large[range]);
    store.enable_occupancy().unwrap();

    for bytes in [&seed, &large, &followup] {
        expect(&store, bytes);
        store.put(key(bytes), bytes).unwrap();
    }
    // A new byte fits the remaining part budget, while this fully shared
    // manifest needs two parts and zero new payload bytes.
    let too_many_parts = blocks([17, 17]);
    for bytes in [&b"x"[..], too_many_parts.as_slice()] {
        let hash = key(bytes);
        assert_eq!(
            store.put(hash, bytes).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert!(!store.contains(hash, bytes.len() as u64).unwrap());
    }
    expect_full_layout(&store);
    drop(store);

    let mut file = File::open(path).unwrap();
    let mut block = vec![0; BLOCK];
    for id in SEED.iter().copied().chain(1..=17) {
        file.read_exact(&mut block).unwrap();
        assert!(block.iter().all(|&byte| byte == id), "physical block {id}");
    }
    let mut tail = [0; TAIL.len()];
    file.read_exact(&mut tail).unwrap();
    assert_eq!(tail.as_slice(), TAIL);
    file.read_exact(&mut block).unwrap();
    assert!(block.iter().all(|&byte| byte == 18));
    assert_eq!(file.read(&mut block[..1]).unwrap(), 0);
}
