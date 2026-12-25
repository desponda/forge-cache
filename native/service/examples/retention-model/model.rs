//! Block-level oracle for retention_bench v1–v5. It uses fixture block IDs
//! and recomputes reachability from survivors without reading store metadata.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const TRACE_SHA256: &str = "45a66c1562c118516ce64cc32004e2ef6c6a6172510fa9fc13d1bf678252083e";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Unique = 1,
    Shared = 2,
    Tracked = 3,
    Joined = 4,
    Volatile = 5,
}

impl Mode {
    pub(super) fn parse(flag: Option<&str>) -> Option<Self> {
        match flag {
            None => Some(Self::Unique),
            Some("shared") => Some(Self::Shared),
            Some("tracked") => Some(Self::Tracked),
            Some("joined") => Some(Self::Joined),
            Some("volatile") => Some(Self::Volatile),
            _ => None,
        }
    }

    fn shared(self) -> bool {
        self != Self::Unique
    }

    fn tracked(self) -> bool {
        matches!(self, Self::Tracked | Self::Joined | Self::Volatile)
    }

    fn block_bytes(self) -> usize {
        if self.shared() { 256 * 1024 } else { 4096 }
    }

    fn actions(self, id: u8) -> usize {
        [
            if self.shared() { 3 } else { 1 },
            1,
            1,
            if self.shared() { 3 } else { 1 },
        ]
        .get(usize::from(id))
        .copied()
        .unwrap_or(0)
    }

    fn blocks(self, id: u8) -> impl Iterator<Item = u8> {
        // The shared prefixes are 0..4. Both private ranges are disjoint
        // for the workload's object IDs 0..40.
        [
            self.shared().then_some(id % 4),
            Some(id + 16),
            id.is_multiple_of(2).then_some(id + 64),
        ]
        .into_iter()
        .flatten()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Policy {
    Fifo,
    SecondChance,
}

impl Policy {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::SecondChance => "second-chance",
        }
    }
}

fn trace() -> [(&'static str, Vec<u8>); 3] {
    let cold = [0, 2, 1, 3, 4, 6, 5, 7, 8, 10, 9, 11];
    [
        (
            "hot",
            cold.into_iter().flat_map(|id| [0, 1, 4 + id]).collect(),
        ),
        ("scan", (16..28).chain([0, 1]).collect()),
        (
            "changed",
            cold.into_iter().flat_map(|id| [2, 3, 28 + id]).collect(),
        ),
    ]
}

#[derive(Default)]
struct Stats {
    hits: usize,
    hit_bytes: usize,
    admitted_bytes: usize,
    invalidations: usize,
    peak_hole_bytes: usize,
    fragmented_rejections: usize,
    evictions: usize,
    rotations: usize,
    new_chunk_bytes: usize,
    attempts: usize,
    tail: usize,
    gap: usize,
    bypasses: usize,
}

impl Stats {
    fn report(&self, mode: Mode, phase: &str, requests: usize) -> Value {
        let mut report = json!({
            "phase": phase, "requests": requests, "hits": self.hits, "hit_bytes": self.hit_bytes,
            "admitted_bytes": self.admitted_bytes, "invalidations": self.invalidations,
            "peak_hole_bytes": self.peak_hole_bytes, "fragmented_rejections": self.fragmented_rejections,
            "evictions": self.evictions, "rotations": self.rotations,
        });
        if mode.shared() {
            report["new_chunk_bytes"] = json!(self.new_chunk_bytes);
        }
        if mode.tracked() {
            report["attempts"] = json!(self.attempts);
            report["tail"] = json!(self.tail);
            report["gap"] = json!(self.gap);
            report["bypasses"] = json!(self.bypasses);
        }
        report
    }
}

#[derive(Clone, Copy, Default)]
struct Gap {
    start: usize,
    len: usize,
}

impl Gap {
    fn largest(eligible: impl Iterator<Item = bool>) -> Self {
        let mut largest = Self::default();
        let mut len = 0;
        for (block, free) in eligible.enumerate() {
            len = if free { len + 1 } else { 0 };
            // Ties retain the earliest span.
            if len > largest.len {
                largest = Self {
                    start: block + 1 - len,
                    len,
                };
            }
        }
        largest
    }
}

#[derive(Default)]
struct Resident {
    stamp: usize,
    visited: bool,
}

struct Model {
    mode: Mode,
    slots: Vec<Option<u8>>,
    live: BTreeMap<u8, Resident>,
    clock: usize,
    cursor: Gap,
}

fn end(slots: &[Option<u8>]) -> usize {
    slots
        .iter()
        .rposition(Option::is_some)
        .map_or(0, |last| last + 1)
}

impl Model {
    fn new(mode: Mode) -> Self {
        // Each object needs a private block. The block cap keeps the object,
        // reference and action-byte charges within the fixture's limits.
        let capacity = if mode.shared() { 16 } else { 12 };
        Self {
            mode,
            slots: vec![None; capacity],
            live: BTreeMap::new(),
            clock: 0,
            cursor: Gap::default(),
        }
    }

    fn used(&self) -> usize {
        self.slots.iter().flatten().count()
    }

    fn mark_cold_at_tail(&mut self, id: u8) {
        self.live.insert(
            id,
            Resident {
                stamp: self.clock,
                visited: false,
            },
        );
        self.clock += 1;
    }

    fn place(&mut self, manifest: &[u8], stats: &mut Stats) -> bool {
        let missing: Vec<_> = manifest
            .iter()
            .copied()
            .filter(|&part| !self.slots.contains(&Some(part)))
            .collect();
        let size = missing.len();
        let mut start = end(&self.slots);
        if start + size > self.slots.len() {
            let gap = if self.mode.tracked() {
                self.cursor
            } else {
                Gap::largest(self.slots[..start].iter().map(Option::is_none))
            };
            if gap.len < size {
                if self.used() + size <= self.slots.len() {
                    stats.fragmented_rejections += 1;
                }
                return false;
            }
            start = gap.start;
            if self.mode.tracked() {
                self.cursor.start += size;
                self.cursor.len -= size;
            }
        }
        for (slot, part) in self.slots[start..start + size].iter_mut().zip(missing) {
            *slot = Some(part);
        }
        stats.new_chunk_bytes += size * self.mode.block_bytes();
        true
    }

    fn reserve(&mut self, manifest: &[u8], after: &[Option<u8>], stats: &mut Stats) -> bool {
        // Removing the last owner of a shared prefix can increase demand.
        let need = manifest
            .iter()
            .filter(|&&part| !after.contains(&Some(part)))
            .count();
        let trim = end(&self.slots) - end(after);
        if trim >= need {
            self.cursor.len = 0;
            stats.tail += 1;
            return true;
        }
        if trim != 0 || self.cursor.len >= need {
            return false;
        }
        // Joined and volatile modes can use newly freed blocks plus the
        // remembered interval. An untracked hole cannot join two runs.
        let remembered = self.cursor.start..self.cursor.start + self.cursor.len;
        let joined = matches!(self.mode, Mode::Joined | Mode::Volatile);
        let gap = Gap::largest(self.slots.iter().zip(after).enumerate().map(
            |(i, (before, after))| {
                after.is_none() && (before.is_some() || joined && remembered.contains(&i))
            },
        ));
        if gap.len < need {
            return false;
        }
        self.cursor = gap;
        stats.gap += 1;
        true
    }

    fn admit(&mut self, manifest: &[u8], stats: &mut Stats) -> bool {
        if self.place(manifest, stats) {
            return true;
        }
        let tracked = self.mode.tracked();
        let limit = if tracked {
            self.live.len().min(4)
        } else {
            self.live.len()
        };
        let mut inspections = 0;
        'candidates: for _ in 0..limit {
            let victim = loop {
                if self.mode == Mode::Volatile {
                    if inspections == 8 {
                        break 'candidates;
                    }
                    inspections += 1;
                }
                let (&id, resident) = self
                    .live
                    .iter()
                    .min_by_key(|(_, resident)| resident.stamp)
                    .expect("full fixture has a candidate");
                if !resident.visited {
                    break id;
                }
                self.mark_cold_at_tail(id);
                stats.rotations += 1;
            };
            self.live.remove(&victim);
            let retained: BTreeSet<_> = self
                .live
                .keys()
                .flat_map(|&id| self.mode.blocks(id))
                .collect();
            let after: Vec<_> = self
                .slots
                .iter()
                .map(|&part| part.filter(|part| retained.contains(part)))
                .collect();
            let actions = self.mode.actions(victim);
            if tracked {
                stats.attempts += 1;
                if actions != 0 || !self.reserve(manifest, &after, stats) {
                    self.mark_cold_at_tail(victim);
                    continue;
                }
            }
            self.slots = after;
            stats.invalidations += actions;
            stats.evictions += 1;
            if self.place(manifest, stats) {
                return true;
            }
            assert!(!tracked, "tracked reservation must fit on first retry");
        }
        assert!(tracked, "offline eviction exhausted all candidates");
        stats.bypasses += 1;
        false
    }

    fn run_phase(&mut self, name: &str, ids: &[u8], policy: Policy) -> Value {
        let mut stats = Stats::default();
        for &id in ids {
            let manifest: Vec<_> = self.mode.blocks(id).collect();
            let size = manifest.len() * self.mode.block_bytes();
            if let Some(resident) = self.live.get_mut(&id) {
                resident.visited = policy == Policy::SecondChance;
                stats.hits += 1;
                stats.hit_bytes += size;
            } else if self.admit(&manifest, &mut stats) {
                self.mark_cold_at_tail(id);
                stats.admitted_bytes += size;
            }
            stats.peak_hole_bytes = stats
                .peak_hole_bytes
                .max((end(&self.slots) - self.used()) * self.mode.block_bytes());
        }
        stats.report(self.mode, name, ids.len())
    }
}

pub(super) fn report(mode: Mode, policy: Policy) -> Value {
    let trace = trace();
    let mut fingerprint = Sha256::new();
    for (_, ids) in &trace {
        fingerprint.update(ids);
    }
    let fingerprint = format!("{:x}", fingerprint.finalize());
    assert_eq!(
        fingerprint, TRACE_SHA256,
        "change the workload version when changing the trace"
    );
    let mut model = Model::new(mode);
    let phases: Vec<_> = trace
        .iter()
        .map(|(name, ids)| model.run_phase(name, ids, policy))
        .collect();
    let residents: Vec<_> = model.live.into_keys().collect();
    json!({
        "version": mode as u8, "policy": policy.label(), "trace_sha256": fingerprint,
        "phases": phases, "residents": residents,
    })
}
