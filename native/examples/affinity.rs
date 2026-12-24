//! Compare payload and routing costs for equal groups on the build corpus.
#[path = "placement_reuse/corpus.rs"]
mod corpus;

use forge_storage::split;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, hash_map::Entry};

type Hash = [u8; 32];

const GROUP_COUNTS: [usize; 4] = [1, 2, 4, 8];
const PLACEMENT_ROW_BYTES: u64 = 32 + 8 + 1;
const MANIFEST_HEADER_BYTES: u64 = 32 + 8 + 4;
const MANIFEST_CHUNK_BYTES: u64 = 32 + 4;

#[derive(Clone, Copy)]
enum Policy {
    FirstByte,
    MinChunk,
    PerChunk,
}

impl Policy {
    fn label(self) -> &'static str {
        match self {
            Self::FirstByte => "first-byte",
            Self::MinChunk => "min-chunk",
            Self::PerChunk => "per-chunk",
        }
    }

    fn catalog_bytes(self, groups: usize, objects: u64, references: u64) -> u64 {
        if groups == 1 {
            return 0;
        }
        match self {
            Self::FirstByte => 0,
            Self::MinChunk => objects * PLACEMENT_ROW_BYTES,
            Self::PerChunk => objects * MANIFEST_HEADER_BYTES + references * MANIFEST_CHUNK_BYTES,
        }
    }
}

#[derive(Clone, Copy)]
struct Chunk {
    digest: Hash,
    size: u64,
}

struct ChunkUse {
    size: u64,
    last_read: usize,
    readers: usize,
}

#[derive(Default)]
struct Group {
    bytes: u64,
    chunks: HashMap<Hash, ChunkUse>,
}

impl Group {
    fn read(&mut self, read: usize, chunk: Chunk) {
        let usage = self.chunks.entry(chunk.digest).or_insert_with(|| {
            self.bytes += chunk.size;
            ChunkUse {
                size: chunk.size,
                last_read: 0,
                readers: 0,
            }
        });
        assert_eq!(
            usage.size, chunk.size,
            "conflicting size for a chunk digest"
        );
        if usage.last_read != read {
            usage.last_read = read;
            usage.readers += 1;
        }
    }
}

struct Layout {
    policy: Policy,
    groups: Vec<Group>,
    fanout: [usize; 9],
}

impl Layout {
    fn new(policy: Policy, groups: usize) -> Self {
        Self {
            policy,
            groups: (0..groups).map(|_| Group::default()).collect(),
            fanout: [0; 9],
        }
    }

    fn read(&mut self, read: usize, digest: Hash, min_chunk: Hash, chunks: &[Chunk]) {
        let groups = self.groups.len();
        let object_home = match self.policy {
            Policy::FirstByte => Some(usize::from(digest[0]) % groups),
            Policy::MinChunk => Some(usize::from(min_chunk[0]) % groups),
            Policy::PerChunk => None,
        };
        let mut visited = 0u8;
        for chunk in chunks {
            let group = object_home.unwrap_or_else(|| usize::from(chunk.digest[0]) % groups);
            visited |= 1 << group;
            self.groups[group].read(read, *chunk);
        }
        self.fanout[visited.count_ones() as usize] += 1;
    }

    fn unique_bytes(&self) -> u64 {
        self.groups.iter().map(|group| group.bytes).sum()
    }

    fn hottest_chunk(&self) -> usize {
        self.groups
            .iter()
            .flat_map(|group| group.chunks.values())
            .map(|chunk| chunk.readers)
            .max()
            .unwrap_or(0)
    }

    fn print(&self, label: &str, objects: usize, logical: u64, references: u64) {
        let group_bytes: Vec<_> = self.groups.iter().map(|group| group.bytes).collect();
        let groups = group_bytes.len();
        let unique = self.unique_bytes();
        let peak = group_bytes.iter().copied().max().unwrap();
        let max_mean = if unique == 0 {
            0.0
        } else {
            (peak * groups as u64) as f64 / unique as f64
        };
        let group_reads: usize = self
            .fanout
            .iter()
            .enumerate()
            .map(|(n, count)| n * count)
            .sum();
        let fanout_mean = group_reads as f64 / objects as f64;
        let fanout_p95 = percentile(&self.fanout, 95);
        let fanout_max = self
            .fanout
            .iter()
            .rposition(|&count| count > 0)
            .unwrap_or(0);
        let hot_chunk_reads = self.hottest_chunk();
        let catalog = self
            .policy
            .catalog_bytes(groups, objects as u64, references);
        println!(
            "{label} groups={groups} policy={} objects={objects} logical_bytes={logical} \
             chunk_refs={references} unique_bytes={unique} group_bytes={group_bytes:?} max_mean={max_mean:.3} \
             fanout_mean={fanout_mean:.3} fanout_p95={fanout_p95} fanout_max={fanout_max} \
             hot_chunk_reads={hot_chunk_reads} catalog_bytes={catalog}",
            self.policy.label(),
        );
    }
}

fn percentile(fanout: &[usize; 9], percent: usize) -> usize {
    let rank = (fanout.iter().sum::<usize>() * percent).div_ceil(100);
    let mut count = 0;
    fanout
        .iter()
        .position(|readers| {
            count += readers;
            count >= rank
        })
        .unwrap_or(0)
}

struct Model {
    objects: HashMap<Hash, u64>,
    logical: u64,
    references: u64,
    layouts: [[Layout; 3]; GROUP_COUNTS.len()],
}

impl Model {
    fn new() -> Self {
        let layouts = GROUP_COUNTS.map(|groups| {
            [Policy::FirstByte, Policy::MinChunk, Policy::PerChunk]
                .map(|policy| Layout::new(policy, groups))
        });
        Self {
            objects: HashMap::new(),
            logical: 0,
            references: 0,
            layouts,
        }
    }

    fn read(&mut self, digest: Hash, size: u64, chunks: &[Chunk]) {
        assert_eq!(
            size,
            chunks.iter().map(|chunk| chunk.size).sum(),
            "chunk lengths must cover the object"
        );
        match self.objects.entry(digest) {
            Entry::Occupied(entry) => {
                assert_eq!(*entry.get(), size, "conflicting size for an object digest");
                return;
            }
            Entry::Vacant(entry) => {
                entry.insert(size);
            }
        }
        let min_chunk = chunks
            .iter()
            .map(|chunk| chunk.digest)
            .min()
            .unwrap_or(digest);
        let read = self.objects.len();
        self.logical += size;
        self.references += chunks.len() as u64;
        for layout in self.layouts.iter_mut().flatten() {
            layout.read(read, digest, min_chunk, chunks);
        }
    }

    fn print(&self, label: &str) {
        let lower_bound = self.layouts[0][2].unique_bytes();
        for [first, min, chunk] in &self.layouts {
            assert_eq!(chunk.unique_bytes(), lower_bound);
            for layout in [first, min, chunk] {
                assert!((lower_bound..=self.logical).contains(&layout.unique_bytes()));
                layout.print(label, self.objects.len(), self.logical, self.references);
            }
        }
    }
}

fn main() {
    let mut workload = String::new();
    let mut model = Model::new();
    let mut chunks = Vec::new();
    corpus::visit(|label, _, _, data| {
        if label != workload {
            if !workload.is_empty() {
                model.print(&workload);
                model = Model::new();
            }
            workload.clear();
            workload.push_str(label);
        }
        chunks.clear();
        chunks.extend(split(data).map(|bytes| Chunk {
            digest: Sha256::digest(bytes).into(),
            size: bytes.len() as u64,
        }));
        model.read(Sha256::digest(data).into(), data.len() as u64, &chunks);
    });
    model.print(&workload);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(prefix: u8) -> Hash {
        let mut hash = [0; 32];
        hash[0] = prefix;
        hash
    }

    fn chunk(prefix: u8, size: u64) -> Chunk {
        Chunk {
            digest: hash(prefix),
            size,
        }
    }

    fn bytes(layout: &Layout) -> Vec<u64> {
        layout.groups.iter().map(|group| group.bytes).collect()
    }

    #[test]
    fn policy_accounts_for_skew_reuse_fanout_and_repeated_references() {
        let mut model = Model::new();
        let shared = chunk(3, 10);
        let first = [chunk(4, 5), shared, shared];
        let second = [shared, chunk(6, 7)];
        model.read(hash(1), 25, &first);
        model.read(hash(2), 17, &second);
        model.read(hash(2), 17, &second);
        let [first, min, split] = &model.layouts[2];
        assert_eq!(bytes(first), [0, 15, 17, 0]);
        assert_eq!(bytes(min), [0, 0, 0, 22]);
        assert_eq!(bytes(split), [5, 0, 7, 10]);
        for [first, min, split] in &model.layouts {
            assert_eq!(split.unique_bytes(), 22);
            assert_eq!(first.fanout[1], 2);
            assert_eq!(min.fanout[1], 2);
            assert_eq!(split.hottest_chunk(), 2);
        }
        assert_eq!(split.fanout[2], 2);
        assert_eq!(first.hottest_chunk(), 1);
        assert_eq!(min.hottest_chunk(), 2);
        assert_eq!(model.objects.len(), 2);
        assert_eq!(model.logical, 42);
        assert_eq!(model.references, 5);
        assert_eq!(Policy::FirstByte.catalog_bytes(4, 2, 5), 0);
        assert_eq!(Policy::MinChunk.catalog_bytes(4, 2, 5), 82);
        assert_eq!(Policy::PerChunk.catalog_bytes(4, 2, 5), 268);
        assert_eq!(Policy::MinChunk.catalog_bytes(1, 2, 5), 0);
        assert_eq!(Policy::PerChunk.catalog_bytes(1, 2, 5), 0);
    }

    #[test]
    fn empty_objects_have_no_payload_group() {
        let mut model = Model::new();
        assert_eq!(split(b"").count(), 0);
        model.read(hash(7), 0, &[]);
        for layout in model.layouts.iter().flatten() {
            assert_eq!(layout.unique_bytes(), 0);
            assert_eq!(layout.fanout[0], 1);
            assert_eq!(layout.hottest_chunk(), 0);
        }
    }

    #[test]
    fn fanout_percentile_uses_nearest_rank() {
        let fanout = [1, 2, 16, 0, 0, 0, 0, 0, 1];
        assert_eq!(percentile(&fanout, 95), 2);
        assert_eq!(percentile(&fanout, 100), 8);
    }

    #[test]
    #[should_panic(expected = "chunk lengths must cover the object")]
    fn refuses_truncated_chunk_list() {
        Model::new().read(hash(1), 10, &[chunk(2, 9)]);
    }

    #[test]
    #[should_panic(expected = "conflicting size for a chunk digest")]
    fn refuses_conflicting_chunk_sizes() {
        Model::new().read(hash(1), 19, &[chunk(2, 9), chunk(2, 10)]);
    }

    #[test]
    #[should_panic(expected = "conflicting size for an object digest")]
    fn refuses_conflicting_object_sizes() {
        let mut model = Model::new();
        model.read(hash(1), 9, &[chunk(2, 9)]);
        model.read(hash(1), 10, &[chunk(3, 10)]);
    }
}
