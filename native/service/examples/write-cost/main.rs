use forge_service::store::inventory::{FileObservation, InventoryFiles};
use forge_service::store::{Placement, RetainingStore, RetentionPolicy, Store};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;

const BLOCK: usize = 256 * 1024;
const BLOB: usize = 2 * BLOCK;
const RESIDENTS: usize = 8;
const DUPLICATES: usize = 64;
const HOT_HITS: usize = 128;
const REPLACEMENTS: usize = 64;
const CAPACITY: u64 = ((RESIDENTS + 1) * BLOCK) as u64;

struct Blob {
    key: [u8; 32],
    data: Vec<u8>,
}

impl Blob {
    fn new(id: usize) -> Self {
        let mut data = vec![1; BLOCK];
        data.resize(BLOB, u8::try_from(id + 2).unwrap());
        assert!(forge_storage::split(&data).eq(data.chunks(BLOCK)));
        Self {
            key: Sha256::digest(&data).into(),
            data,
        }
    }

    fn verify(&self, result: Option<Vec<u8>>) {
        assert!(
            result.as_deref() == Some(self.data.as_slice()),
            "missing or incorrect bytes for fixture object {:02x?}",
            self.key,
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Writes {
    wchar: u64,
    syscw: u64,
}

impl Writes {
    fn sample() -> io::Result<Self> {
        let counters = fs::read_to_string("/proc/self/io")?;
        let read = |name| {
            counters
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| value.trim().parse::<u64>().ok())
                .ok_or_else(|| io::Error::other(format!("missing or invalid /proc/self/io {name}")))
        };
        Ok(Self {
            wchar: read("wchar")?,
            syscw: read("syscw")?,
        })
    }

    fn since(&self, before: Self) -> Self {
        Self {
            wchar: self
                .wchar
                .checked_sub(before.wchar)
                .expect("wchar regressed"),
            syscw: self
                .syscw
                .checked_sub(before.syscw)
                .expect("syscw regressed"),
        }
    }
}

fn footprint(files: &InventoryFiles) -> Value {
    fn file(sample: FileObservation) -> Value {
        json!({
            "apparent_bytes": sample.apparent_bytes.expect("missing store file"),
            "allocated_bytes": sample.allocated_bytes.expect("missing file allocation"),
        })
    }
    let sample = files.observe();
    json!({"segment": file(sample.segment), "index": file(sample.index)})
}

fn measure(
    files: &InventoryFiles,
    run: impl FnOnce() -> io::Result<()>,
) -> io::Result<(Writes, Value)> {
    let before = footprint(files);
    let start = Writes::sample()?;
    run()?;
    let writes = Writes::sample()?.since(start);
    let after = footprint(files);
    Ok((writes, json!({"before": before, "after": after})))
}

fn phase(
    name: &str,
    uploads: usize,
    hits: usize,
    new_chunks: usize,
    writes: Writes,
    footprint: Value,
) -> Value {
    let new_chunk_bytes = new_chunks * BLOCK;
    json!({
        "phase": name,
        "uploads": uploads,
        "logical_upload_bytes": uploads * BLOB,
        "verified_hits": hits,
        "logical_read_bytes": hits * BLOB,
        "new_chunk_payload_bytes": new_chunk_bytes,
        "wchar": writes.wchar,
        "syscw": writes.syscw,
        "wchar_per_new_chunk_payload_byte": std::num::NonZeroUsize::new(new_chunk_bytes)
            .map(|n| writes.wchar as f64 / n.get() as f64),
        "footprint": footprint,
    })
}

fn fingerprints(dir: &Path) -> io::Result<[[u8; 32]; 2]> {
    fn fingerprint(path: &Path) -> io::Result<[u8; 32]> {
        const LIMIT: u64 = 64 * 1024 * 1024;
        let mut file = File::open(path)?.take(LIMIT + 1);
        let mut hash = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        assert_ne!(file.limit(), 0, "store file exceeds fingerprint limit");
        Ok(hash.finalize().into())
    }

    Ok([
        fingerprint(&dir.join("payload.v1.seg"))?,
        fingerprint(&dir.join("index.v1.redb"))?,
    ])
}

fn verify_survivors(store: &Store, blobs: &[Blob]) -> io::Result<()> {
    let summary = store.inventory_summary()?;
    assert_eq!(summary.objects, RESIDENTS as u64);
    assert_eq!(summary.chunks, (RESIDENTS + 1) as u64);
    assert_eq!(summary.cas_parts, (2 * RESIDENTS) as u64);
    assert_eq!(summary.actions, 0);
    assert_eq!(summary.indexed_bytes, Some(CAPACITY));
    assert_eq!(summary.committed_end, CAPACITY);
    assert_eq!(summary.tail_bytes, 0);
    for (id, blob) in blobs.iter().enumerate() {
        let present = id == 0 || id > REPLACEMENTS;
        let expected = present.then_some(blob.data.as_slice());
        assert!(
            store.get(blob.key, BLOB as u64)?.as_deref() == expected,
            "unexpected bytes or presence for fixture object {id}",
        );
    }
    Ok(())
}

fn main() -> io::Result<()> {
    // Check counter availability before creating files or building the fixture.
    Writes::sample()?;
    let blobs: Vec<_> = (0..RESIDENTS + REPLACEMENTS).map(Blob::new).collect();
    let dir = cas_dir::Dir::new();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700))?;
    let open = || {
        Store::open(&dir.0, CAPACITY, 32, 64)?.into_retaining(
            |_| Err(io::Error::other("unexpected action in CAS-only fixture")),
            RetentionPolicy::SecondChance,
        )
    };
    let mut store = open()?;
    let files = store.store().inventory_files().clone();

    let (writes, space) = measure(&files, || {
        for blob in &blobs[..RESIDENTS] {
            assert_eq!(
                store.put(blob.key, &blob.data)?.placement,
                Placement::Stored
            );
        }
        Ok(())
    })?;
    let new = phase("new", RESIDENTS, 0, RESIDENTS + 1, writes, space);
    for blob in &blobs[..RESIDENTS] {
        blob.verify(store.store().get(blob.key, BLOB as u64)?);
    }

    let (writes, space) = measure(&files, || {
        for id in 0..DUPLICATES {
            let blob = &blobs[id % RESIDENTS];
            assert_eq!(
                store.put(blob.key, &blob.data)?.placement,
                Placement::Stored
            );
        }
        Ok(())
    })?;
    let duplicate = phase("duplicate", DUPLICATES, 0, 0, writes, space);
    for blob in &blobs[..RESIDENTS] {
        blob.verify(store.store().get(blob.key, BLOB as u64)?);
    }

    let hot = &blobs[0];
    let verify_hot = |store: &RetainingStore| -> io::Result<()> {
        hot.verify(store.get(hot.key, BLOB as u64)?);
        Ok(())
    };
    let before = fingerprints(&dir.0)?;
    let (writes, space) = measure(&files, || {
        for _ in 0..HOT_HITS {
            verify_hot(&store)?;
        }
        Ok(())
    })?;
    assert_eq!(writes, Writes { wchar: 0, syscw: 0 });
    assert_eq!(fingerprints(&dir.0)?, before);
    let hot_hits = phase("hot", 0, HOT_HITS, 0, writes, space);

    let mut rotations = 0;
    let mut gap_replacements = 0;
    let (writes, space) = measure(&files, || {
        for (offset, blob) in blobs[RESIDENTS..].iter().enumerate() {
            verify_hot(&store)?;
            let placed = store.put(blob.key, &blob.data)?;
            let victim = match placed.placement {
                Placement::Tail(victim) => victim,
                Placement::Gap(victim) => {
                    gap_replacements += 1;
                    victim
                }
                other => panic!("expected a replacement for pressure insert {offset}: {other:?}"),
            };
            // Only reads of object zero set a popularity bit. Repeated reads
            // restore that bit after rotations and keep cold objects in order.
            assert_eq!(victim, blobs[offset + 1].key, "victim for insert {offset}");
            rotations += placed.rotations;
            blob.verify(store.store().get(blob.key, BLOB as u64)?);
        }
        Ok(())
    })?;
    assert!(rotations > 0, "no second-chance rotations");
    let churn = phase(
        "pressure",
        REPLACEMENTS,
        2 * REPLACEMENTS,
        REPLACEMENTS,
        writes,
        space,
    );

    verify_survivors(store.store(), &blobs)?;
    drop(store);
    verify_survivors(open()?.store(), &blobs)?;
    println!(
        "{}",
        json!({
            "schema_version": 1,
            "retention": "second-chance",
            "quota_bytes": CAPACITY,
            "blob_bytes": BLOB,
            "chunk_bytes": BLOCK,
            "pressure_rotations": rotations,
            "pressure_gap_replacements": gap_replacements,
            "pressure_tail_replacements": REPLACEMENTS - gap_replacements,
            "verified_residents": RESIDENTS,
            "verified_evictions": REPLACEMENTS,
            "verified_after_reopen": true,
            "phases": [new, duplicate, hot_hits, churn],
        })
    );
    Ok(())
}
