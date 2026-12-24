#![forbid(unsafe_code)]

use sha2::{Digest, Sha256};
use std::sync::LazyLock;

const MIN: usize = 16 * 1024;
const MAX: usize = 256 * 1024;

static GEAR: LazyLock<[u32; 256]> = LazyLock::new(|| {
    std::array::from_fn(|i| {
        let hash = Sha256::digest([i as u8]);
        u32::from_le_bytes([hash[0], hash[1], hash[2], hash[3]])
    })
});

/// Borrow consecutive CDC v1 chunks from a complete object.
/// Each new object resets the hash. Splitting individual transport frames
/// would change the boundaries and produce incompatible manifests.
pub fn split(mut data: &[u8]) -> impl Iterator<Item = &[u8]> {
    let gear = &*GEAR;
    std::iter::from_fn(move || {
        if data.is_empty() {
            return None;
        }
        let limit = data.len().min(MAX);
        let mut end = limit.min(MIN);
        let mut hash = 0_u32;
        for &byte in &data[end..limit] {
            hash = (hash << 1).wrapping_add(gear[byte as usize]);
            end += 1;
            if hash & 0xffff == 0 {
                break;
            }
        }
        let (chunk, rest) = data.split_at(end);
        data = rest;
        Some(chunk)
    })
}

#[cfg(target_os = "linux")]
pub mod segment;

#[cfg(all(target_os = "linux", feature = "reference"))]
pub mod cas;
