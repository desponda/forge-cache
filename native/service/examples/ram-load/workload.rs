//! Corpus, lane order and counter bounds from the Node v2 and v3 workloads.
use crate::api::Digest;
use sha2::{Digest as _, Sha256};
use std::{collections::HashSet, fmt::Write};

pub const SEED: u32 = 42;
pub const LANES: usize = 4;
pub const OBJECT_BYTES: usize = 256 << 10;
pub const RAM_BYTES: usize = LANES * OBJECT_BYTES;
pub const OWNER_BYTES: usize = 64 << 20;
pub const MIXED_WAVES: usize = 40;
pub const SHARED_WAVES: usize = 64;
const COLD_KEYS: usize = 128;
const CORPUS_KEYS: usize = LANES + COLD_KEYS;
const SINGLE_READS: usize = 32;

pub struct Blob {
    pub digest: Digest,
    pub data: Vec<u8>,
    pub resource: String,
}

#[derive(Clone, Copy)]
pub enum Mode {
    Mixed,
    Shared,
}

impl Mode {
    pub fn workload(self) -> &'static str {
        match self {
            Self::Mixed => "native-ram-load-mixed-v2",
            Self::Shared => "native-ram-load-shared-v3",
        }
    }

    pub fn pair(self, pair: u8) -> [Trial; 2] {
        let mut order = match self {
            Self::Mixed => [
                Trial::Admission(Admission::First),
                Trial::Admission(Admission::Second),
            ],
            Self::Shared => [Trial::Coalescing(false), Trial::Coalescing(true)],
        };
        if pair.is_multiple_of(2) {
            order.reverse();
        }
        order
    }
}

#[derive(Clone, Copy)]
pub enum Trial {
    Admission(Admission),
    Coalescing(bool),
}

impl Trial {
    pub fn admission(self) -> Admission {
        match self {
            Self::Admission(admission) => admission,
            Self::Coalescing(_) => Admission::Second,
        }
    }

    pub fn coalescing(self) -> Option<bool> {
        match self {
            Self::Admission(_) => None,
            Self::Coalescing(enabled) => Some(enabled),
        }
    }
}

#[derive(Clone, Copy)]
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
    expectation: Expectation,
}

enum Expectation {
    Mixed { first: u64, second: u64 },
    Isolated,
    Duplicate,
}

impl Phase {
    pub fn requests(&self) -> usize {
        self.bursts.iter().flatten().count()
    }

    pub fn duplicate(&self) -> bool {
        matches!(self.expectation, Expectation::Duplicate)
    }

    pub fn owner_calls(&self, trial: Trial) -> [u64; 2] {
        match self.expectation {
            Expectation::Mixed { first, second } => match trial.admission() {
                Admission::First => [first; 2],
                Admission::Second => [second; 2],
            },
            Expectation::Isolated => [self.requests() as u64; 2],
            Expectation::Duplicate if trial.coalescing() == Some(true) => {
                [SHARED_WAVES as u64, (2 * SHARED_WAVES) as u64]
            }
            Expectation::Duplicate => [(2 * SHARED_WAVES) as u64, self.requests() as u64],
        }
    }
}

pub fn corpus() -> Vec<Blob> {
    let mut state = SEED;
    (0..CORPUS_KEYS)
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
            expectation: Expectation::Mixed {
                first: 4,
                second: 8,
            },
        },
        Phase {
            name: "cold-prelude",
            bursts: vec![vec![4, 5, 6, 7], vec![8, 9, 10, 11]],
            expectation: Expectation::Mixed {
                first: 8,
                second: 8,
            },
        },
        Phase {
            name: "mixed-scan",
            bursts: scan,
            expectation: Expectation::Mixed {
                first: 160,
                second: 120,
            },
        },
        Phase {
            name: "post-scan",
            bursts: vec![vec![3], vec![0], vec![1], vec![2]],
            expectation: Expectation::Mixed {
                first: 3,
                second: 0,
            },
        },
    ]
}

pub fn shared_phases() -> [Phase; 3] {
    [
        Phase {
            name: "single-cold",
            bursts: (0..SINGLE_READS).map(|key| vec![key]).collect(),
            expectation: Expectation::Isolated,
        },
        Phase {
            name: "duplicate-cold",
            bursts: (SINGLE_READS..SINGLE_READS + SHARED_WAVES)
                .map(|key| vec![key; LANES])
                .collect(),
            expectation: Expectation::Duplicate,
        },
        Phase {
            name: "distinct-cold",
            bursts: (SINGLE_READS + SHARED_WAVES..CORPUS_KEYS)
                .step_by(LANES)
                .map(|key| (key..key + LANES).collect())
                .collect(),
            expectation: Expectation::Isolated,
        },
    ]
}

// Keep the field order of the Node JSON.stringify input. The fixed known
// answer checks the ordered lane schedule as well as all 132 object digests.
pub fn workload_hash(corpus: &[Blob], phases: &[Phase], mode: Mode) -> String {
    let hashes: HashSet<_> = corpus.iter().map(|blob| &blob.digest.hash).collect();
    assert_eq!(hashes.len(), corpus.len());
    let mut text = format!(r#"{{"capacityBytes":{RAM_BYTES}"#);
    if matches!(mode, Mode::Shared) {
        text.push_str(r#","admission":"second-hit""#);
    }
    text.push_str(r#","phases":["#);
    for (i, phase) in phases.iter().enumerate() {
        if i != 0 {
            text.push(',');
        }
        write!(
            text,
            r#"{{"name":"{}","bursts":{}"#,
            phase.name,
            serde_json::to_string(&phase.bursts).unwrap()
        )
        .unwrap();
        if let Expectation::Mixed { first, second } = phase.expectation {
            write!(text, r#","firstHit":{first},"secondHit":{second}"#).unwrap();
        }
        text.push('}');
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
pub const NODE_SHARED_HASH: &str =
    "57f4474d27628232f54c3d40d37dbb63f4c4ffa430cf4e59f281e92e8f7a6d72";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_mixed_v2_hash_and_oracle_match_the_node_workload() {
        let corpus = corpus();
        let phases = phases();
        assert_eq!(
            workload_hash(&corpus, &phases, Mode::Mixed),
            NODE_WORKLOAD_HASH
        );
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.bursts.iter().flatten().count()),
            [8, 8, 160, 4]
        );
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.owner_calls(Trial::Admission(Admission::First))),
            [[4; 2], [8; 2], [160; 2], [3; 2]]
        );
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.owner_calls(Trial::Admission(Admission::Second))),
            [[8; 2], [8; 2], [120; 2], [0; 2]]
        );
        let mut cold: Vec<_> = phases[1..3]
            .iter()
            .flat_map(|phase| phase.bursts.iter().flatten().copied())
            .filter(|key| *key >= LANES)
            .collect();
        cold.sort_unstable();
        assert_eq!(cold, (LANES..corpus.len()).collect::<Vec<_>>());
    }

    #[test]
    fn shared_v3_matches_node_and_each_phase_uses_disjoint_cold_keys() {
        let corpus = corpus();
        let phases = shared_phases();
        assert_eq!(
            workload_hash(&corpus, &phases, Mode::Shared),
            NODE_SHARED_HASH
        );
        assert_eq!(
            phases.each_ref().map(|phase| phase.requests()),
            [32, 256, 36]
        );
        for (index, phase) in phases.iter().enumerate() {
            let off = phase.owner_calls(Trial::Coalescing(false));
            let on = phase.owner_calls(Trial::Coalescing(true));
            assert_eq!(off, [[32, 32], [128, 256], [36, 36]][index]);
            assert_eq!(on, [[32, 32], [64, 128], [36, 36]][index]);
        }
        let keys: Vec<_> = phases
            .iter()
            .flat_map(|phase| phase.bursts.iter())
            .flat_map(|burst| burst.iter().copied().collect::<HashSet<_>>())
            .collect();
        assert_eq!(keys.len(), corpus.len());
        assert_eq!(
            keys.into_iter().collect::<HashSet<_>>(),
            (0..CORPUS_KEYS).collect()
        );
    }
}
