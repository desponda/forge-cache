use super::workload::{Blob, LANES, RAM_BYTES};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, fmt::Write};

pub(super) const ID: &str = "native-ram-load-v1";
pub(super) const HASH: &str = "94fb04ba4f84b54acfef7c38d79e1785ba81a7d97eadb2c08e1439129994254b";
pub(super) const WAVES: usize = 32;
pub(super) const WARMUP: [[usize; 1]; LANES] = [[0], [1], [2], [3]];

pub(super) struct Phase {
    pub name: &'static str,
    pub bursts: Vec<Vec<usize>>,
    owner_calls_enabled: u64,
}

impl Phase {
    pub(super) fn planned(&self) -> usize {
        self.bursts.iter().flatten().count()
    }

    pub(super) fn expected_owner_reads(&self, capacity: usize) -> u64 {
        if capacity == 0 {
            self.planned() as u64
        } else {
            self.owner_calls_enabled
        }
    }

    pub(super) fn allows_joins(&self, capacity: usize) -> bool {
        capacity == 0 && self.name == "hot-repeated"
    }
}

pub(super) fn pair(pair: u8) -> [usize; 2] {
    if pair.is_multiple_of(2) {
        [RAM_BYTES, 0]
    } else {
        [0, RAM_BYTES]
    }
}

fn bursts(keys: impl Fn(usize, usize) -> usize) -> Vec<Vec<usize>> {
    (0..WAVES)
        .map(|wave| (0..LANES).map(|lane| keys(wave, lane)).collect())
        .collect()
}

pub(super) fn phases() -> [Phase; 4] {
    [
        Phase {
            name: "hot-repeated",
            bursts: bursts(|wave, _| wave % LANES),
            owner_calls_enabled: 0,
        },
        Phase {
            name: "hot-distinct",
            bursts: bursts(|wave, lane| (wave + lane) % LANES),
            owner_calls_enabled: 0,
        },
        Phase {
            name: "cold-distinct",
            bursts: bursts(|wave, lane| LANES * (wave + 1) + lane),
            owner_calls_enabled: (WAVES * LANES) as u64,
        },
        Phase {
            name: "post-pollution",
            bursts: WARMUP.map(Vec::from).into(),
            owner_calls_enabled: LANES as u64,
        },
    ]
}

pub(super) fn fingerprint(corpus: &[Blob], phases: &[Phase; 4]) -> Option<String> {
    let hashes: HashSet<_> = corpus.iter().map(|item| &item.digest.hash).collect();
    if hashes.len() != corpus.len() {
        return None;
    }

    // JSON.stringify hashes object insertion order and emits digest sizes
    // as decimal strings. Keep those exact bytes in the v1 hash input.
    let mut text = format!(
        r#"{{"warmup":{},"phases":["#,
        serde_json::to_string(&WARMUP).unwrap()
    );
    for (index, phase) in phases.iter().enumerate() {
        if index != 0 {
            text.push(',');
        }
        write!(
            text,
            r#"{{"name":"{}","bursts":{},"ownerCallsEnabled":{}}}"#,
            phase.name,
            serde_json::to_string(&phase.bursts).unwrap(),
            phase.owner_calls_enabled,
        )
        .unwrap();
    }
    text.push_str(r#"],"digests":["#);
    for (index, blob) in corpus.iter().enumerate() {
        if index != 0 {
            text.push(',');
        }
        write!(
            text,
            r#"{{"hash":"{}","sizeBytes":"{}"}}"#,
            blob.digest.hash, blob.digest.size_bytes,
        )
        .unwrap();
    }
    text.push_str("]}");
    Some(format!("{:x}", Sha256::digest(text)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_v1_fingerprint_and_owner_predicates_are_fixed() {
        let corpus = super::super::workload::corpus();
        let phases = phases();
        assert_eq!(fingerprint(&corpus, &phases).as_deref(), Some(HASH));
        assert_eq!(
            phases.each_ref().map(|phase| phase.planned()),
            [128, 128, 128, 4]
        );
        assert_eq!(
            phases.each_ref().map(|phase| phase.expected_owner_reads(0)),
            [128, 128, 128, 4]
        );
        assert_eq!(
            phases
                .each_ref()
                .map(|phase| phase.expected_owner_reads(RAM_BYTES)),
            [0, 0, 128, 4]
        );
        assert_eq!(
            phases.each_ref().map(|phase| phase.allows_joins(0)),
            [true, false, false, false]
        );
        assert!(phases.iter().all(|phase| !phase.allows_joins(RAM_BYTES)));
        assert_eq!(pair(1), [0, RAM_BYTES]);
        assert_eq!(pair(2), [RAM_BYTES, 0]);
    }
}
