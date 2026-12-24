//! Deterministic aligned-block model for bounded immutable victim selection.
use std::{cmp::Reverse, collections::VecDeque};

const BLOCK_BYTES: usize = 4096;
const WINDOW: usize = 8;
const CAPACITY: usize = 48;
const THIN: usize = 4;
const WIDE: usize = 10;
const WARM: usize = THIN + WIDE;
const TURNS: [usize; 4] = [24, 16, 8, 4];

#[derive(Clone, Copy)]
enum Policy {
    Fifo,
    SharedAware,
}

impl Policy {
    fn name(self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::SharedAware => "shared-aware",
        }
    }
}

struct Catalog {
    manifests: Vec<Vec<usize>>,
    blocks: Vec<usize>,
}

impl Catalog {
    fn fixture() -> Self {
        let mut manifests = Vec::new();
        let mut blocks = vec![4];
        for _ in 0..THIN {
            manifests.push(vec![0, blocks.len()]);
            blocks.push(1);
        }
        for length in std::iter::repeat_n(4, WIDE).chain(std::iter::repeat_n(1, TURNS[0])) {
            manifests.push(vec![blocks.len()]);
            blocks.push(length);
        }
        Self { manifests, blocks }
    }

    fn logical(&self, key: usize) -> usize {
        self.manifests[key].iter().map(|&id| self.blocks[id]).sum()
    }
}

#[derive(Clone, Copy)]
struct Extent {
    start: usize,
    refs: usize,
}

#[derive(Default)]
struct Metrics {
    requests: usize,
    hits: usize,
    probe_hits: usize,
    refused: usize,
    evictions: usize,
    candidates: usize,
    part_checks: usize,
    arena_checks: usize,
    logical_evicted: usize,
    last_owner: usize,
    tail_growth: usize,
    touched_gap: usize,
    immediate_reuse: usize,
    gap_writes: usize,
    tail_writes: usize,
    compulsory: usize,
}

impl Metrics {
    fn writes(&self) -> usize {
        self.gap_writes + self.tail_writes
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Space {
    // An offset and whether it appends at the committed end.
    fit: Option<(usize, bool)>,
    tail: usize,
    touched_gap: usize,
}

// Scan the fixed arena with a hypothetical release set, without changing the
// index. Feasibility requires one contiguous span for all missing chunks.
fn space(cells: &[Option<usize>], release: &[usize], need: usize) -> Space {
    let mut start = 0;
    let mut touched = false;
    let mut gap = None;
    let mut touched_gap = 0;
    for (offset, cell) in cells.iter().enumerate() {
        if let Some(id) = cell {
            if release.contains(id) {
                touched = true;
                continue;
            }
            let length = offset - start;
            if touched {
                touched_gap = touched_gap.max(length);
            }
            if gap.is_none() && length >= need {
                gap = Some((start, false));
            }
            start = offset + 1;
            touched = false;
        }
    }
    let tail = cells.len() - start;
    // Favor append, then the lowest fitting interior offset.
    let fit = if tail >= need {
        Some((start, true))
    } else {
        gap
    };
    Space {
        fit,
        tail,
        touched_gap,
    }
}

struct Candidate {
    key: usize,
    released: usize,
    tail_growth: usize,
    touched_gap: usize,
    need: usize,
    offset: usize,
    append: bool,
}

impl Candidate {
    fn score(&self) -> (usize, usize, Reverse<usize>) {
        (
            self.released,
            self.tail_growth.max(self.touched_gap),
            Reverse(self.need),
        )
    }
}

struct Shard<'a> {
    catalog: &'a Catalog,
    residents: Vec<bool>,
    fifo: VecDeque<usize>,
    extents: Vec<Option<Extent>>,
    cells: Vec<Option<usize>>,
    seen: Vec<bool>,
    metrics: Metrics,
}

impl<'a> Shard<'a> {
    fn new(catalog: &'a Catalog, capacity: usize) -> Self {
        Self {
            catalog,
            residents: vec![false; catalog.manifests.len()],
            fifo: VecDeque::new(),
            extents: vec![None; catalog.blocks.len()],
            cells: vec![None; capacity],
            seen: vec![false; catalog.blocks.len()],
            metrics: Metrics::default(),
        }
    }

    fn request(&mut self, policy: Policy, key: usize, probe: bool) {
        self.metrics.requests += 1;
        let parts = &self.catalog.manifests[key];
        for &id in parts {
            if !std::mem::replace(&mut self.seen[id], true) {
                self.metrics.compulsory += self.catalog.blocks[id];
            }
        }
        if self.residents[key] {
            self.metrics.hits += 1;
            self.metrics.probe_hits += usize::from(probe);
            return;
        }

        let need = self.missing(key, &[]);
        self.metrics.arena_checks += self.cells.len();
        let before = space(&self.cells, &[], need);
        if let Some((offset, append)) = before.fit {
            self.insert(key, offset, append, need);
        } else if let Some(victim) = self.choose(policy, key, before.tail) {
            // The planned write fits after this one deletion. Occupied
            // blocks in its interval must belong to the removed extents.
            let reused = self.cells[victim.offset..victim.offset + victim.need]
                .iter()
                .flatten()
                .count();
            assert!(reused <= victim.released);
            self.remove(victim.key);
            self.metrics.evictions += 1;
            self.metrics.logical_evicted += self.catalog.logical(victim.key);
            self.metrics.last_owner += victim.released;
            self.metrics.tail_growth += victim.tail_growth;
            self.metrics.touched_gap += victim.touched_gap;
            self.metrics.immediate_reuse += reused;
            self.insert(key, victim.offset, victim.append, victim.need);
        } else {
            self.metrics.refused += 1;
        }
    }

    fn missing(&self, key: usize, release: &[usize]) -> usize {
        let parts = &self.catalog.manifests[key];
        parts
            .iter()
            .enumerate()
            .filter(|&(i, id)| {
                !parts[..i].contains(id) && (self.extents[*id].is_none() || release.contains(id))
            })
            .map(|(_, &id)| self.catalog.blocks[id])
            .sum()
    }

    fn exclusive(&self, key: usize) -> Vec<usize> {
        let parts = &self.catalog.manifests[key];
        parts
            .iter()
            .enumerate()
            .filter(|&(i, id)| {
                !parts[..i].contains(id)
                    && self.extents[*id].unwrap().refs
                        == parts.iter().filter(|&part| part == id).count()
            })
            .map(|(_, &id)| id)
            .collect()
    }

    fn choose(&mut self, policy: Policy, incoming: usize, before_tail: usize) -> Option<Candidate> {
        let mut selected: Option<Candidate> = None;
        for &key in self.fifo.iter().take(WINDOW) {
            self.metrics.candidates += 1;
            self.metrics.part_checks += self.catalog.manifests[key].len();
            let release = self.exclusive(key);
            let need = self.missing(incoming, &release);
            self.metrics.arena_checks += self.cells.len();
            let after = space(&self.cells, &release, need);
            let Some((offset, append)) = after.fit else {
                continue;
            };
            let candidate = Candidate {
                key,
                released: release.iter().map(|&id| self.catalog.blocks[id]).sum(),
                tail_growth: after.tail - before_tail,
                touched_gap: after.touched_gap,
                need,
                offset,
                append,
            };
            if matches!(policy, Policy::Fifo) {
                return Some(candidate);
            }
            if selected
                .as_ref()
                .is_none_or(|old| candidate.score() > old.score())
            {
                selected = Some(candidate);
            }
        }
        selected
    }

    fn insert(&mut self, key: usize, offset: usize, append: bool, need: usize) {
        let mut cursor = offset;
        for &id in &self.catalog.manifests[key] {
            if let Some(extent) = &mut self.extents[id] {
                extent.refs += 1;
            } else {
                let end = cursor + self.catalog.blocks[id];
                let cells = &mut self.cells[cursor..end];
                assert!(cells.iter().all(Option::is_none));
                cells.fill(Some(id));
                self.extents[id] = Some(Extent {
                    start: cursor,
                    refs: 1,
                });
                cursor = end;
            }
        }
        assert_eq!(cursor - offset, need);
        if append {
            self.metrics.tail_writes += need;
        } else {
            self.metrics.gap_writes += need;
        }
        self.residents[key] = true;
        self.fifo.push_back(key);
    }

    fn remove(&mut self, key: usize) {
        for &id in &self.catalog.manifests[key] {
            let extent = self.extents[id].as_mut().unwrap();
            extent.refs -= 1;
            if extent.refs == 0 {
                let end = extent.start + self.catalog.blocks[id];
                self.cells[extent.start..end].fill(None);
                self.extents[id] = None;
            }
        }
        self.residents[key] = false;
        let index = self
            .fifo
            .iter()
            .position(|&resident| resident == key)
            .unwrap();
        self.fifo.remove(index);
    }

    // Independent of the candidate score: derive all reference counts from
    // live manifests and reconstruct the physical block ownership map.
    fn audit(&self) {
        let mut members = vec![false; self.residents.len()];
        let mut refs = vec![0; self.extents.len()];
        for &key in &self.fifo {
            assert!(!std::mem::replace(&mut members[key], true));
            for &id in &self.catalog.manifests[key] {
                refs[id] += 1;
            }
        }
        assert_eq!(members, self.residents);
        let mut rebuilt = vec![None; self.cells.len()];
        for (id, (&count, extent)) in refs.iter().zip(&self.extents).enumerate() {
            if count == 0 {
                assert!(extent.is_none());
            } else {
                let extent = extent.unwrap();
                assert_eq!(extent.refs, count);
                for cell in &mut rebuilt[extent.start..extent.start + self.catalog.blocks[id]] {
                    assert!(cell.replace(id).is_none());
                }
            }
        }
        assert_eq!(rebuilt, self.cells);
    }
}

#[derive(Clone, Copy)]
enum Workload {
    ThinReuse,
    WideReuse,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::ThinReuse => "thin-reuse",
            Self::WideReuse => "wide-reuse",
        }
    }

    fn probe(self, turn: usize) -> usize {
        match self {
            Self::ThinReuse => turn % THIN,
            Self::WideReuse => THIN + turn % WIDE,
        }
    }
}

fn replay(catalog: &Catalog, workload: Workload, policy: Policy) -> [Metrics; 4] {
    let mut shards: [Shard<'_>; 4] = std::array::from_fn(|_| {
        let mut shard = Shard::new(catalog, CAPACITY);
        for key in 0..WARM {
            shard.request(policy, key, false);
            shard.audit();
        }
        assert_eq!(shard.metrics.writes(), CAPACITY);
        assert_eq!(shard.metrics.evictions, 0);
        assert_eq!(shard.metrics.refused, 0);
        shard.metrics = Metrics::default();
        shard
    });

    for turn in 0..TURNS[0] {
        for (shard, turns) in shards.iter_mut().zip(TURNS) {
            if turn < turns {
                shard.request(policy, WARM + turn, false);
                shard.audit();
                shard.request(policy, workload.probe(turn), true);
                shard.audit();
            }
        }
    }
    shards.map(|shard| shard.metrics)
}

fn report(workload: Workload, policy: Policy, metrics: &[Metrics; 4]) {
    let sum = |metric: fn(&Metrics) -> usize| metrics.iter().map(metric).sum::<usize>();
    let bytes = |blocks| blocks * BLOCK_BYTES;
    let requests = sum(|m| m.requests);
    let hits = sum(|m| m.hits);
    let writes = sum(Metrics::writes);
    let compulsory = sum(|m| m.compulsory);
    let request_skew = metrics.iter().map(|m| m.requests).max().unwrap() as f64 / requests as f64;
    let write_skew = metrics.iter().map(Metrics::writes).max().unwrap() as f64 / writes as f64;
    println!(
        concat!(
            "workload={} policy={} requests={} hits={} hit_rate={:.4} probe_hits={} ",
            "refused={} evictions={} candidates={} candidate_parts={} arena_blocks={} ",
            "logical_evicted_bytes={} last_owner_bytes={} tail_growth_bytes={} ",
            "touched_gap_span_bytes={} immediate_reuse_bytes={} gap_write_bytes={} tail_write_bytes={} ",
            "compulsory_bytes={} payload_write_amplification={:.4} ",
            "busiest_request_share={:.4} busiest_write_share={:.4}"
        ),
        workload.name(),
        policy.name(),
        requests,
        hits,
        hits as f64 / requests as f64,
        sum(|m| m.probe_hits),
        sum(|m| m.refused),
        sum(|m| m.evictions),
        sum(|m| m.candidates),
        sum(|m| m.part_checks),
        sum(|m| m.arena_checks),
        bytes(sum(|m| m.logical_evicted)),
        bytes(sum(|m| m.last_owner)),
        bytes(sum(|m| m.tail_growth)),
        bytes(sum(|m| m.touched_gap)),
        bytes(sum(|m| m.immediate_reuse)),
        bytes(sum(|m| m.gap_writes)),
        bytes(sum(|m| m.tail_writes)),
        bytes(compulsory),
        writes as f64 / compulsory as f64,
        request_skew,
        write_skew
    );
    for (index, shard) in metrics.iter().enumerate() {
        println!(
            "workload={} policy={} shard={index} requests={} hits={} evictions={} candidates={} payload_write_bytes={}",
            workload.name(),
            policy.name(),
            shard.requests,
            shard.hits,
            shard.evictions,
            shard.candidates,
            bytes(shard.writes())
        );
    }
}

fn main() {
    println!(
        "model=reclaim-economics-v1 shards=4 block_bytes={BLOCK_BYTES} capacity_blocks_per_shard={CAPACITY} candidate_window={WINDOW}"
    );
    let catalog = Catalog::fixture();
    for workload in [Workload::ThinReuse, Workload::WideReuse] {
        for policy in [Policy::Fifo, Policy::SharedAware] {
            report(workload, policy, &replay(&catalog, workload, policy));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hypothetical_extent_can_join_an_old_gap_or_expand_tail() {
        let cells = [
            Some(0),
            Some(0),
            None,
            Some(1),
            None,
            Some(2),
            Some(2),
            None,
        ];
        assert_eq!(
            space(&cells, &[], 3),
            Space {
                fit: None,
                tail: 1,
                touched_gap: 0
            }
        );
        assert_eq!(
            space(&cells, &[1], 3),
            Space {
                fit: Some((2, false)),
                tail: 1,
                touched_gap: 3
            }
        );
        assert_eq!(
            space(&cells, &[2], 3),
            Space {
                fit: Some((4, true)),
                tail: 4,
                touched_gap: 0
            }
        );
    }

    #[test]
    fn repeated_parts_and_shared_owners_only_free_last_references() {
        let catalog = Catalog {
            manifests: vec![vec![0, 0, 1], vec![0, 2]],
            blocks: vec![2, 1, 1],
        };
        let mut shard = Shard::new(&catalog, 4);
        shard.request(Policy::Fifo, 0, false);
        shard.request(Policy::Fifo, 1, false);
        assert_eq!(catalog.logical(0), 5);
        assert_eq!(shard.extents[0].unwrap().refs, 3);
        assert_eq!(shard.exclusive(0), vec![1]);
        shard.remove(0);
        assert_eq!(shard.extents[0].unwrap().refs, 1);
        assert_eq!(shard.exclusive(1), vec![0, 2]);
        shard.audit();
    }

    #[test]
    fn a_feasible_ninth_candidate_cannot_authorize_an_eviction() {
        let catalog = Catalog {
            manifests: (0..10).map(|id| vec![id]).collect(),
            blocks: std::iter::repeat_n(1, 8).chain([2, 2]).collect(),
        };
        for policy in [Policy::Fifo, Policy::SharedAware] {
            let mut shard = Shard::new(&catalog, 10);
            for key in 0..9 {
                shard.request(policy, key, false);
            }
            assert_eq!(space(&shard.cells, &[8], 2).fit, Some((8, true)));
            shard.request(policy, 9, false);
            assert_eq!(shard.metrics.candidates, WINDOW);
            assert_eq!(shard.metrics.refused, 1);
            assert_eq!(shard.metrics.evictions, 0);
            assert_eq!(shard.fifo.len(), 9);
            shard.audit();
        }
    }

    #[test]
    fn incoming_shared_chunks_are_recounted_after_victim_selection() {
        let catalog = Catalog {
            manifests: vec![vec![0, 1], vec![0, 2]],
            blocks: vec![2, 1, 1],
        };
        let mut shard = Shard::new(&catalog, 3);
        shard.request(Policy::SharedAware, 0, false);
        shard.metrics = Metrics::default();
        shard.request(Policy::SharedAware, 1, false);
        assert_eq!(shard.metrics.compulsory, 1);
        assert_eq!(shard.metrics.writes(), 3);
        assert_eq!(shard.metrics.last_owner, 3);
        assert_eq!(shard.metrics.tail_growth, 3);
        assert_eq!(shard.metrics.immediate_reuse, 3);
        assert_eq!(shard.metrics.evictions, 1);
        shard.audit();
    }

    #[test]
    fn the_same_placement_prefers_different_victims_under_different_reuse() {
        let catalog = Catalog::fixture();
        for (workload, expected) in [
            (Workload::ThinReuse, [36, 52]),
            (Workload::WideReuse, [36, 8]),
        ] {
            for (policy, expected_hits) in [Policy::Fifo, Policy::SharedAware]
                .into_iter()
                .zip(expected)
            {
                let metrics = replay(&catalog, workload, policy);
                assert_eq!(metrics.iter().map(|m| m.hits).sum::<usize>(), expected_hits);
                assert_eq!(
                    metrics.each_ref().map(|m| m.requests),
                    TURNS.map(|turns| turns * 2)
                );
                assert_eq!(metrics.each_ref().map(|m| m.compulsory), TURNS);
            }
        }
    }
}
