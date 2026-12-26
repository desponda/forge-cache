//! Deterministic 4 KiB fixture and the equal two-group outage selection.
use sha2::{Digest, Sha256};

pub(super) const VERSION: &str = "forge-quorum-load-v1";
pub(super) const BYTES: usize = 4 << 10;
pub(super) const MAX_ITEMS: usize = 4096;

pub(super) fn payload(id: u64) -> Vec<u8> {
    let mut data = b"forge-quorum-load-v1\0".to_vec();
    data.extend(id.to_le_bytes());
    let mut state = id ^ 0x0874_9f73_2a8d_a4ea;
    while data.len() < BYTES {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let x = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let word = (x ^ (x >> 31)).to_le_bytes();
        data.extend_from_slice(&word[..word.len().min(BYTES - data.len())]);
    }
    data
}

pub(super) fn digest(data: &[u8]) -> sha2::digest::Output<Sha256> {
    Sha256::digest(data)
}

pub(super) fn affected_ids(first: u64, count: usize) -> impl Iterator<Item = u64> {
    // Initial placement uses the little-endian first u16 as a bucket
    // and assigns it modulo the group count. Group 0 loses its first member.
    (0..count)
        .map(move |offset| first + offset as u64)
        .filter(|&id| digest(&payload(id))[0] & 1 == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_group_outage_uses_the_low_bit_of_the_first_digest_byte() {
        assert_eq!(digest(&payload(0))[0], 0x71);
        assert_eq!(digest(&payload(1))[0], 0xdc);
        assert_eq!(affected_ids(0, 1).next(), None);
        assert_eq!(affected_ids(0, 12).collect::<Vec<_>>(), [1, 3, 9, 10, 11]);
    }
}
