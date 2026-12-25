//! Reconstruct the versioned probe corpus independently of its REAPI client.
use super::format::DigestKey;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

pub(super) const RECORDS: u32 = 24;
pub(super) const RACE_ROUNDS: usize = 8;
const RACE_STARTS: [u32; 3] = [10_000, 20_000, 30_000];

fn blob(id: u32, lane: u8, size: usize) -> DigestKey {
    let mut hash = Sha256::new();
    let tag = b"forge-quorum-probe-v1\0";
    hash.update(tag);
    hash.update(id.to_le_bytes());
    hash.update([lane]);
    let mut left = size - tag.len() - 5;
    let mut generator = ((u64::from(id) << 8) | u64::from(lane)) ^ 0x514f_f81e_3c9b_62d7;
    let mut block = [0; 4096];
    while left != 0 {
        let count = left.min(block.len());
        for word in block[..count].chunks_mut(8) {
            generator ^= generator << 13;
            generator ^= generator >> 7;
            generator ^= generator << 17;
            word.copy_from_slice(&generator.to_le_bytes()[..word.len()]);
        }
        hash.update(&block[..count]);
        left -= count;
    }
    (hash.finalize().into(), size as u64)
}

fn varint(dst: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        dst.push((value as u8 & 127) | 128);
        value >>= 7;
    }
    dst.push(value as u8);
}

fn bytes(dst: &mut Vec<u8>, tag: u8, data: &[u8]) {
    dst.push((tag << 3) | 2);
    varint(dst, data.len() as u64);
    dst.extend(data);
}

fn digest(dst: &mut Vec<u8>, tag: u8, key: DigestKey) {
    let mut hash = String::with_capacity(64);
    for byte in key.0 {
        write!(hash, "{byte:02x}").unwrap();
    }
    let mut value = Vec::new();
    bytes(&mut value, 1, hash.as_bytes());
    value.push(2 << 3);
    varint(&mut value, key.1);
    bytes(dst, tag, &value);
}

fn record(id: u32) -> [DigestKey; 3] {
    [
        blob(id, 1, 64 + (id % 9) as usize * 4093),
        blob(id, 2, (128 << 10) + 17 + (id % 7) as usize * 8191),
        blob(id, 3, 73 + (id % 5) as usize * 131),
    ]
}

fn action_result([artifact, stdout, stderr]: [DigestKey; 3]) -> Vec<u8> {
    let mut file = Vec::new();
    bytes(&mut file, 1, b"out/artifact.bin");
    digest(&mut file, 2, artifact);
    let mut action = Vec::new();
    bytes(&mut action, 2, &file);
    digest(&mut action, 6, stdout);
    digest(&mut action, 8, stderr);
    action
}

fn action_key(id: u32) -> DigestKey {
    let name = format!("forge-quorum-probe-v1 action {id}");
    (Sha256::digest(name.as_bytes()).into(), name.len() as u64)
}

pub(super) fn expected() -> (BTreeSet<DigestKey>, BTreeMap<DigestKey, Vec<u8>>) {
    let mut blobs = BTreeSet::new();
    let mut actions = BTreeMap::new();
    for id in 0..RECORDS {
        let data = record(id);
        for blob in data {
            assert!(blobs.insert(blob), "fixture duplicate digest");
        }
        assert!(
            actions
                .insert(action_key(id), action_result(data))
                .is_none()
        );
    }
    (blobs, actions)
}

pub(super) struct RaceAction {
    pub round: usize,
    pub candidates: [Vec<u8>; 2],
}

pub(super) fn race(blobs: &mut BTreeSet<DigestKey>) -> BTreeMap<DigestKey, RaceAction> {
    (0..RACE_ROUNDS)
        .map(|round| {
            let ids = RACE_STARTS.map(|start| start + round as u32);
            let [first, second, shared] = ids.map(record);
            for key in first.into_iter().chain(second).chain(shared) {
                assert!(blobs.insert(key), "fixture duplicate race digest");
            }
            (
                action_key(ids[2]),
                RaceAction {
                    round,
                    candidates: [action_result(first), action_result(second)],
                },
            )
        })
        .collect()
}
