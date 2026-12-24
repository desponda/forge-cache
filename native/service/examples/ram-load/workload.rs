//! Exact corpus, lane schedule and oracle from native-ram-load.mjs --mixed-v2.
use crate::api::Digest;
use sha2::{Digest as _, Sha256};
use std::{collections::HashSet, fmt::Write};

pub const SEED: u32 = 42;
pub const LANES: usize = 4;
pub const OBJECT_BYTES: usize = 256 << 10;
pub const RAM_BYTES: usize = LANES * OBJECT_BYTES;
pub const OWNER_BYTES: usize = 64 << 20;
pub const MIXED_WAVES: usize = 40;
const COLD_KEYS: usize = 128;

pub struct Blob {
    pub digest: Digest,
    pub data: Vec<u8>,
    pub resource: String,
}

pub enum Admission {
    First,
    Second,
}

impl Admission {
    pub fn name(&self) -> &'static str {
        match self {
            Self::First => "first-hit",
            Self::Second => "second-hit",
        }
    }
}

pub struct Phase {
    pub name: &'static str,
    pub bursts: Vec<Vec<usize>>,
    first_hit: u64,
    second_hit: u64,
}

impl Phase {
    pub fn owner_calls(&self, admission: &Admission) -> u64 {
        match admission {
            Admission::First => self.first_hit,
            Admission::Second => self.second_hit,
        }
    }
}

pub fn corpus() -> Vec<Blob> {
    let mut state = SEED;
    (0..LANES + COLD_KEYS)
        .map(|_| {
            let mut data = Vec::with_capacity(OBJECT_BYTES);
            for _ in 0..OBJECT_BYTES / 4 {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                data.extend_from_slice(&state.to_le_bytes());
            }
            let hash = format!("{:x}", Sha256::digest(&data));
            let size_bytes = data.len() as i64;
            let resource = format!("blobs/{hash}/{size_bytes}");
            Blob {
                digest: Digest { hash, size_bytes },
                data,
                resource,
            }
        })
        .collect()
}

pub fn phases() -> [Phase; 4] {
    let scan = (0..MIXED_WAVES)
        .map(|wave| {
            let mut cold = 12 + 3 * wave;
            let hot_lane = (wave + wave / LANES) % LANES;
            (0..LANES)
                .map(|lane| {
                    if lane == hot_lane {
                        wave % LANES
                    } else {
                        let key = cold;
                        cold += 1;
                        key
                    }
                })
                .collect()
        })
        .collect();
    [
        Phase {
            name: "hot-warmup",
            bursts: (0..8).map(|i| vec![i % LANES]).collect(),
            first_hit: 4,
            second_hit: 8,
        },
        Phase {
            name: "cold-prelude",
            bursts: vec![vec![4, 5, 6, 7], vec![8, 9, 10, 11]],
            first_hit: 8,
            second_hit: 8,
        },
        Phase {
            name: "mixed-scan",
            bursts: scan,
            first_hit: 160,
            second_hit: 120,
        },
        Phase {
            name: "post-scan",
            bursts: vec![vec![3], vec![0], vec![1], vec![2]],
            first_hit: 3,
            second_hit: 0,
        },
    ]
}

// Keep the field order of the Node JSON.stringify input. The fixed known
// answer checks the ordered lane schedule as well as all 132 object digests.
pub fn workload_hash(corpus: &[Blob], phases: &[Phase]) -> String {
    let hashes: HashSet<_> = corpus.iter().map(|blob| &blob.digest.hash).collect();
    assert_eq!(hashes.len(), corpus.len());
    let mut text = format!(r#"{{"capacityBytes":{RAM_BYTES},"phases":["#);
    for (i, phase) in phases.iter().enumerate() {
        if i != 0 {
            text.push(',');
        }
        write!(
            text,
            r#"{{"name":"{}","bursts":{},"firstHit":{},"secondHit":{}}}"#,
            phase.name,
            serde_json::to_string(&phase.bursts).unwrap(),
            phase.first_hit,
            phase.second_hit
        )
        .unwrap();
    }
    text.push_str(r#"],"digests":["#);
    for (i, blob) in corpus.iter().enumerate() {
        if i != 0 {
            text.push(',');
        }
        write!(
            text,
            r#"{{"hash":"{}","sizeBytes":"{}"}}"#,
            blob.digest.hash, blob.digest.size_bytes
        )
        .unwrap();
    }
    text.push_str("]}");
    format!("{:x}", Sha256::digest(text))
}

pub const NODE_WORKLOAD_HASH: &str =
    "6f6be2be214ac939b1b14e27145dae6c59d7e45370a94b8424470fed8e6a5d7b";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_mixed_v2_hash_and_oracle_match_the_node_workload() {
        let corpus = corpus();
        let phases = phases();
        assert_eq!(workload_hash(&corpus, &phases), NODE_WORKLOAD_HASH);
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.bursts.iter().flatten().count()),
            [8, 8, 160, 4]
        );
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.owner_calls(&Admission::First)),
            [4, 8, 160, 3]
        );
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.owner_calls(&Admission::Second)),
            [8, 8, 120, 0]
        );
        let mut cold: Vec<_> = phases[1..3]
            .iter()
            .flat_map(|phase| phase.bursts.iter().flatten().copied())
            .filter(|key| *key >= LANES)
            .collect();
        cold.sort_unstable();
        assert_eq!(cold, (LANES..corpus.len()).collect::<Vec<_>>());
    }
}
