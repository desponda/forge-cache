use crate::api::Digest;
use sha2::{Digest as _, Sha256};

pub const SEED_BYTES: usize = 64 << 10;
pub const FRESH_BYTES: usize = 4 << 10;
pub const SEED_PER_GROUP: usize = 144;
pub const WRITES_PER_GROUP: usize = 256;

pub struct Blob {
    pub digest: Digest,
    pub bytes: Vec<u8>,
    pub group: usize,
    pub moves: bool,
}

pub struct Fixture {
    pub write_limit: usize,
    pub seed: [Vec<Blob>; 2],
    pub hot: [Blob; 2],
    pub fresh: [Vec<Blob>; 2],
    pub late: [Blob; 2],
}

impl Fixture {
    pub fn new(resume: bool) -> Self {
        let write_limit = if resume { 512 } else { WRITES_PER_GROUP };
        let corpus = if resume { write_limit + 2 } else { write_limit };
        // Weight 2 keeps the lower half of each parity's ranks on its source.
        // Full sorting implements the published rule independently of the service.
        let mut moves = vec![false; 1 << 16];
        for group in 0..2 {
            let mut buckets: Vec<_> = (group..1 << 16).step_by(2).collect();
            buckets.sort_unstable_by_key(|&bucket| mix((3 << 32) | bucket as u64));
            for &bucket in &buckets[16_384..] {
                moves[bucket] = true;
            }
        }

        let mut seed = [Vec::new(), Vec::new()];
        let mut hot = [None, None];
        for id in 0..4096 {
            let blob = blob(id, SEED_BYTES, &moves);
            let g = blob.group;
            if blob.moves && seed[g].len() < SEED_PER_GROUP {
                seed[g].push(blob);
            } else if !blob.moves && hot[g].is_none() {
                hot[g] = Some(blob);
            }
            if seed.iter().all(|group| group.len() == SEED_PER_GROUP)
                && hot.iter().all(Option::is_some)
            {
                break;
            }
        }
        assert!(seed.iter().all(|group| group.len() == SEED_PER_GROUP));

        let mut fresh = [Vec::new(), Vec::new()];
        let mut late = [None, None];
        for id in 4096..8192 {
            let blob = blob(id, FRESH_BYTES, &moves);
            let g = blob.group;
            // Alternate moving and staying writes in both source groups.
            if fresh[g].len() < corpus && blob.moves == fresh[g].len().is_multiple_of(2) {
                fresh[g].push(blob);
            } else if blob.moves && late[g].is_none() {
                late[g] = Some(blob);
            }
            if fresh.iter().all(|group| group.len() == corpus) && late.iter().all(Option::is_some) {
                break;
            }
        }
        assert!(fresh.iter().all(|group| group.len() == corpus));
        Self {
            write_limit,
            seed,
            hot: hot.map(Option::unwrap),
            fresh,
            late: late.map(Option::unwrap),
        }
    }
}

fn blob(id: u64, size: usize, moves: &[bool]) -> Blob {
    let mut bytes = Vec::with_capacity(size);
    for offset in 0..(size / 8) as u64 {
        bytes.extend(mix((id << 32) | offset).to_le_bytes());
    }
    let hash = Sha256::digest(&bytes);
    let bucket = usize::from(u16::from_le_bytes([hash[0], hash[1]]));
    Blob {
        digest: Digest {
            hash: format!("{hash:x}"),
            size_bytes: size as i64,
        },
        bytes,
        group: bucket % 2,
        moves: moves[bucket],
    }
}

fn mix(seed: u64) -> u64 {
    let mut z = seed.wrapping_add(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}
