//! Replay the placement_reuse prefix fixture into bounded, disposable owner stores.
#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;

use forge_service::store::{
    Store,
    inventory::{Entry, Kind},
};
use forge_storage::split;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    fs, io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
};

type Key = [u8; 32];
const VERSIONS: u8 = 32;
const BASE_SIZE: usize = 8 * 1024 * 1024;
const WIDTHS: [usize; 4] = [1, 2, 4, 8];
// Byte totals emitted by native/examples/placement_reuse.rs in WIDTHS order.
const CHECKPOINTS: [(usize, u64, [u64; 4]); 2] = [
    (
        2,
        16_777_217,
        [8_530_137, 16_777_217, 16_777_217, 16_777_217],
    ),
    (
        32,
        268_435_487,
        [12_776_007, 21_023_087, 37_517_247, 70_505_567],
    ),
];

struct Version {
    prefix: u8,
    key: Key,
    size: u64,
    chunks: Vec<(Key, u64)>,
}

fn version_bytes(buffer: &mut [u8], prefix: u8) -> &[u8] {
    if prefix == 0 {
        return &buffer[1..];
    }
    buffer[0] = prefix;
    buffer
}

fn describe(buffer: &mut [u8]) -> Vec<Version> {
    let mut keys = HashSet::new();
    (0..VERSIONS)
        .map(|prefix| {
            let bytes = version_bytes(buffer, prefix);
            let key = Sha256::digest(bytes).into();
            assert!(
                keys.insert(key),
                "duplicate fixture object at version {prefix}"
            );
            let chunks: Vec<_> = split(bytes)
                .map(|chunk| (Sha256::digest(chunk).into(), chunk.len() as u64))
                .collect();
            let size = bytes.len() as u64;
            assert_eq!(chunks.iter().map(|(_, len)| len).sum::<u64>(), size);
            Version {
                prefix,
                key,
                size,
                chunks,
            }
        })
        .collect()
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Counts {
    manifests: u64,
    parts: u64,
    chunks: u64,
    logical_bytes: u64,
    indexed_bytes: u64,
}

impl Counts {
    fn add(&mut self, owner: &Self) {
        self.manifests += owner.manifests;
        self.parts += owner.parts;
        self.chunks += owner.chunks;
        self.logical_bytes += owner.logical_bytes;
        self.indexed_bytes += owner.indexed_bytes;
    }
}

fn model(versions: &[&Version]) -> Counts {
    let mut chunks = HashMap::new();
    let mut counts = Counts::default();
    for version in versions {
        counts.manifests += 1;
        counts.parts += version.chunks.len() as u64;
        counts.logical_bytes += version.size;
        for &(key, len) in &version.chunks {
            if let Some(previous_len) = chunks.insert(key, len) {
                assert_eq!(previous_len, len);
            }
        }
    }
    counts.chunks = chunks.len() as u64;
    counts.indexed_bytes = chunks.values().sum();
    counts
}

#[derive(Default)]
struct FileBytes {
    apparent: u64,
    allocated: u64,
}

impl FileBytes {
    fn read(path: &Path) -> io::Result<Self> {
        let metadata = path.metadata()?;
        Ok(Self {
            apparent: metadata.len(),
            allocated: metadata
                .blocks()
                .checked_mul(512)
                .ok_or_else(|| io::Error::other("file allocation overflow"))?,
        })
    }

    fn add(&mut self, file: &Self) {
        self.apparent += file.apparent;
        self.allocated += file.allocated;
    }

    fn json(&self) -> Value {
        json!({ "apparent_bytes": self.apparent, "allocated_bytes": self.allocated })
    }
}

#[derive(Default)]
struct Observation {
    counts: Counts,
    segment: FileBytes,
    index: FileBytes,
}

impl Observation {
    fn add(&mut self, owner: &Self) {
        self.counts.add(&owner.counts);
        self.segment.add(&owner.segment);
        self.index.add(&owner.index);
    }

    fn json(&self) -> Value {
        json!({
            "manifests": self.counts.manifests,
            "parts": self.counts.parts,
            "unique_chunks": self.counts.chunks,
            "logical_bytes": self.counts.logical_bytes,
            "indexed_chunk_bytes": self.counts.indexed_bytes,
            "segment": self.segment.json(),
            "index": self.index.json(),
        })
    }
}

fn verify_reopened(store: &Store, versions: &[&Version], buffer: &mut [u8]) -> io::Result<Counts> {
    let mut inventory = store.inventory()?;
    let summary = *inventory.summary();
    let page = inventory.page(usize::from(VERSIONS))?;
    assert!(!page.more);
    let mut expected: Vec<_> = versions
        .iter()
        .map(|version| Entry {
            kind: Kind::Cas,
            digest: version.key,
            size: version.size,
            bytes: version.size,
            parts: version.chunks.len() as u64,
        })
        .collect();
    expected.sort_unstable_by_key(|entry| entry.digest);
    assert_eq!(page.entries, expected);
    assert_eq!(summary.actions, 0);
    assert_eq!(summary.action_bytes, 0);
    assert_eq!(summary.tail_bytes, 0);
    let indexed_bytes = summary.indexed_bytes.expect("occupancy accounting enabled");
    assert_eq!(summary.committed_end, indexed_bytes);
    for version in versions {
        let expected = version_bytes(buffer, version.prefix);
        let bytes = store
            .get(version.key, version.size)?
            .unwrap_or_else(|| panic!("missing version {} after reopening", version.prefix));
        assert!(
            bytes == expected,
            "version {} changed after reopening",
            version.prefix
        );
    }
    Ok(Counts {
        manifests: summary.objects,
        parts: summary.cas_parts,
        chunks: summary.chunks,
        logical_bytes: page.entries.iter().map(|entry| entry.bytes).sum(),
        indexed_bytes,
    })
}

fn replay_owner(
    dir: &Path,
    versions: &[&Version],
    previous: usize,
    checkpoint: usize,
    buffer: &mut [u8],
) -> io::Result<Observation> {
    let limit = model(versions);
    let open = || {
        Store::open(
            dir,
            limit.indexed_bytes.max(1),
            limit.manifests.max(1),
            limit.parts.max(1),
        )
    };
    {
        let mut store = open()?;
        for version in versions
            .iter()
            .filter(|v| (previous..checkpoint).contains(&usize::from(v.prefix)))
        {
            store.put(version.key, version_bytes(buffer, version.prefix))?;
        }
    }
    let admitted: Vec<_> = versions
        .iter()
        .copied()
        .take_while(|v| usize::from(v.prefix) < checkpoint)
        .collect();
    let expected = model(&admitted);
    let counts = {
        let mut reopened = open()?;
        reopened.enable_occupancy()?;
        verify_reopened(&reopened, &admitted, buffer)?
    };
    assert_eq!(
        counts,
        expected,
        "owner {} at {checkpoint} versions",
        dir.display()
    );
    let segment = FileBytes::read(&dir.join("payload.v1.seg"))?;
    let index = FileBytes::read(&dir.join("index.v1.redb"))?;
    assert_eq!(segment.apparent, expected.indexed_bytes);
    Ok(Observation {
        counts,
        segment,
        index,
    })
}

fn main() -> io::Result<()> {
    let mut buffer = vec![0; BASE_SIZE + 1];
    let mut state = 42u32;
    for byte in &mut buffer[1..] {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        *byte = (state >> 24) as u8;
    }
    let versions = describe(&mut buffer);
    assert_eq!(versions[0].chunks.len(), 99);

    for (width_index, width) in WIDTHS.into_iter().enumerate() {
        let root = cas_dir::Dir::new();
        fs::set_permissions(&root.0, fs::Permissions::from_mode(0o700))?;
        let mut owners = vec![Vec::new(); width];
        for version in &versions {
            // Equal-weight initial placement uses the little-endian 16-bit bucket.
            // With these widths its modulus equals the model's low-byte modulus.
            let bucket = u16::from_le_bytes([version.key[0], version.key[1]]);
            owners[usize::from(bucket) % width].push(version);
        }
        for owner in 0..width {
            fs::create_dir(root.0.join(owner.to_string()))?;
        }
        let mut previous = 0;
        for (checkpoint, logical_bytes, model_bytes) in CHECKPOINTS {
            let mut total = Observation::default();
            for (owner, versions) in owners.iter().enumerate() {
                let dir = root.0.join(owner.to_string());
                let observed = replay_owner(&dir, versions, previous, checkpoint, &mut buffer)
                    .map_err(|error| {
                        io::Error::other(format!(
                            "{width} owners, owner {owner}, {checkpoint} versions: {error}"
                        ))
                    })?;
                println!(
                    "{}",
                    json!({
                        "owners": width, "owner": owner, "versions": checkpoint,
                        "observed": observed.json(),
                    })
                );
                total.add(&observed);
            }
            let expected = model_bytes[width_index];
            assert_eq!(total.counts.manifests, checkpoint as u64);
            assert_eq!(total.counts.logical_bytes, logical_bytes);
            assert_eq!(total.counts.indexed_bytes, expected);
            assert_eq!(total.segment.apparent, expected);
            println!(
                "{}",
                json!({
                    "owners": width, "versions": checkpoint, "model_indexed_chunk_bytes": expected,
                    "observed": total.json(),
                })
            );
            previous = checkpoint;
        }
    }
    Ok(())
}
