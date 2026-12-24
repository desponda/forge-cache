//! Bounded, self-checking index and segmented-payload cost fixtures.
use forge_service::store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::env;
use std::fs;
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

type Key = [u8; 32];
const MIB: usize = 1 << 20;
const SEED: u64 = 0x93d6_1778_5eed_0042;
const MAX_CASE_OBJECTS: usize = 16_384;
const MAX_CASE_BYTES: usize = 64 * MIB;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> io::Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(Error::other)?
            .as_nanos();
        let path = env::temp_dir().join(format!("forge-index-cost-{}-{nonce}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700).create(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct Case {
    name: String,
    seed: u64,
    objects: Vec<Vec<u8>>,
}

fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    let mut result = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        result.push((state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 56) as u8);
    }
    result
}

fn key(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

fn cases() -> Vec<Case> {
    let mut result = Vec::new();
    for (size_case, size) in [1usize, 8, 32, 128, 1024, 8192, 16384, 65536, 131072, 262144]
        .into_iter()
        .enumerate()
    {
        let case_seed = SEED.wrapping_add(size_case as u64 * 0x9e37_79b9);
        let objects = (0..32)
            .map(|id| {
                if size == 1 {
                    vec![id as u8]
                } else {
                    bytes(case_seed ^ id as u64, size)
                }
            })
            .collect();
        result.push(Case {
            name: format!("random_{size}_bytes"),
            seed: case_seed,
            objects,
        });
    }

    let tiny_seed = SEED ^ 0x7469_6e79;
    result.push(Case {
        name: "tiny_256x16_bytes".to_owned(),
        seed: tiny_seed,
        objects: (0..256)
            .map(|id| bytes(tiny_seed ^ id as u64, 16))
            .collect(),
    });
    for count in [4096usize, 16384] {
        let count_seed = SEED ^ count as u64;
        result.push(Case {
            name: format!("tiny_{count}x16_bytes"),
            seed: count_seed,
            objects: (0..count)
                .map(|id| bytes(count_seed ^ id as u64, 16))
                .collect(),
        });
    }

    let shifted_seed = SEED ^ 0x7072_6566_6978;
    let shared = bytes(shifted_seed, 512 * 1024);
    let shifted = (0..16)
        .map(|id| {
            let mut object = bytes(shifted_seed ^ (id as u64 + 1), id + 1);
            object.extend_from_slice(&shared);
            object.extend_from_slice(&bytes(shifted_seed.wrapping_add(id as u64), 4096));
            object
        })
        .collect();
    result.push(Case {
        name: "prefix_shifted_shared_body".to_owned(),
        seed: shifted_seed,
        objects: shifted,
    });

    let sharing_seed = SEED ^ 0x7368_6172_6564;
    let common_prefix = bytes(sharing_seed, 512 * 1024);
    let shared = (0..16)
        .map(|id| {
            let mut object = common_prefix.clone();
            object.extend_from_slice(&bytes(sharing_seed.wrapping_add(id as u64), 4096));
            object
        })
        .collect();
    result.push(Case {
        name: "high_sharing_common_prefix".to_owned(),
        seed: sharing_seed,
        objects: shared,
    });
    result
}

struct Expected {
    logical_bytes: u64,
    segment_bytes: u64,
    parts: u64,
    unique_chunks: u64,
}

fn expected(case: &Case) -> io::Result<Expected> {
    let mut chunks = HashMap::<Key, u32>::new();
    let mut parts = 0u64;
    let mut logical_bytes = 0u64;
    let mut object_keys = HashMap::<Key, ()>::new();
    for object in &case.objects {
        if object_keys.insert(key(object), ()).is_some() {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "fixture contains duplicate whole objects",
            ));
        }
        logical_bytes += object.len() as u64;
        for chunk in forge_storage::split(object) {
            parts += 1;
            let chunk_key = key(chunk);
            if let Some(previous) = chunks.insert(chunk_key, chunk.len() as u32) {
                if previous != chunk.len() as u32 {
                    return Err(Error::new(ErrorKind::InvalidData, "digest length conflict"));
                }
            }
        }
    }
    let segment_bytes = chunks.values().map(|len| u64::from(*len)).sum();
    Ok(Expected {
        logical_bytes,
        segment_bytes,
        parts,
        unique_chunks: chunks.len() as u64,
    })
}

fn check_file_observation(
    observation: forge_service::store::inventory::FileObservation,
    label: &str,
) -> io::Result<(u64, u64)> {
    let apparent = observation
        .apparent_bytes
        .ok_or_else(|| Error::other(format!("missing {label} file observation")))?;
    let allocated = observation
        .allocated_bytes
        .ok_or_else(|| Error::other(format!("missing {label} allocation observation")))?;
    Ok((apparent, allocated))
}

fn closed_empty_index(root: &Path) -> io::Result<(u64, u64)> {
    let dir = root.join("empty-baseline");
    fs::create_dir(&dir)?;
    let store = Store::open(
        &dir,
        MAX_CASE_BYTES as u64,
        MAX_CASE_OBJECTS as u64,
        1 << 16,
    )?;
    let files = store.inventory_files().clone();
    drop(store);
    check_file_observation(files.observe().index, "empty closed index")
}

fn measure(case: &Case, root: &Path, empty_index: (u64, u64)) -> io::Result<serde_json::Value> {
    if case.objects.len() > MAX_CASE_OBJECTS {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "case object bound exceeded",
        ));
    }
    let expected = expected(case)?;
    if expected.segment_bytes > MAX_CASE_BYTES as u64 || expected.parts == 0 {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "case payload bound exceeded",
        ));
    }
    let dir = root.join(&case.name);
    fs::create_dir(&dir)?;
    let mut store = Store::open(
        &dir,
        expected.segment_bytes,
        case.objects.len() as u64,
        expected.parts,
    )?;
    let files = store.inventory_files().clone();
    let before_observed = files.observe();
    let (index_before, index_allocated_before) =
        check_file_observation(before_observed.index, "initial index")?;
    let (segment_before, segment_allocated_before) =
        check_file_observation(before_observed.segment, "initial segment")?;
    if segment_before != 0 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "new segment is not empty",
        ));
    }

    let keys: Vec<_> = case.objects.iter().map(|object| key(object)).collect();
    let mut start = 0;
    while start < case.objects.len() {
        let mut end = start;
        let mut batch_bytes = 0usize;
        while end < case.objects.len()
            && end - start < 4096
            && batch_bytes + case.objects[end].len() <= 3 * MIB
        {
            batch_bytes += case.objects[end].len();
            end += 1;
        }
        if end == start {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "one fixture item exceeds batch limit",
            ));
        }
        let batch: Vec<_> = case.objects[start..end]
            .iter()
            .zip(&keys[start..end])
            .map(|(object, object_key)| (*object_key, object.as_slice()))
            .collect();
        for result in store.put_batch(&batch)? {
            result?;
        }
        start = end;
    }
    for object in &case.objects {
        if store.get(key(object), object.len() as u64)?.as_deref() != Some(object.as_slice()) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "pre-close byte verification failed",
            ));
        }
    }
    store.enable_occupancy()?;
    let summary = store.inventory_summary()?;
    let audit = store.audit(None)?;
    if summary.objects != case.objects.len() as u64
        || summary.chunks != expected.unique_chunks
        || summary.indexed_bytes != Some(expected.segment_bytes)
        || summary.committed_end != expected.segment_bytes
        || audit.parts != expected.parts
        || audit.end != expected.segment_bytes
        || summary.bytes_quota.used != expected.segment_bytes
        || summary.objects_quota.used != case.objects.len() as u64
        || summary.parts_quota.used != expected.parts
        || summary.bytes_quota.limit != expected.segment_bytes
        || summary.objects_quota.limit != case.objects.len() as u64
        || summary.parts_quota.limit != expected.parts
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "Store accounting differs from independent fixture totals",
        ));
    }

    let before_close = files.observe();
    let (index_open, index_allocated_open) =
        check_file_observation(before_close.index, "open index")?;
    let (segment_open, segment_allocated_open) =
        check_file_observation(before_close.segment, "open segment")?;
    drop(store);
    let after_close = files.observe();
    let (index_after, index_allocated_after) =
        check_file_observation(after_close.index, "closed index")?;
    let (segment_after, segment_allocated_after) =
        check_file_observation(after_close.segment, "closed segment")?;
    if segment_after != expected.segment_bytes || segment_open != expected.segment_bytes {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "segmented payload file length differs from unique chunk bytes",
        ));
    }

    let reopened = Store::open(
        &dir,
        expected.segment_bytes,
        case.objects.len() as u64,
        expected.parts,
    )?;
    for object in &case.objects {
        if reopened.get(key(object), object.len() as u64)?.as_deref() != Some(object.as_slice()) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "post-close byte verification failed",
            ));
        }
    }
    let reopened_summary = reopened.inventory_summary()?;
    if reopened_summary.bytes_quota.used != expected.segment_bytes
        || reopened_summary.objects_quota.used != case.objects.len() as u64
        || reopened_summary.parts_quota.used != expected.parts
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "reopened quota totals differ from fixture totals",
        ));
    }
    drop(reopened);

    let index_delta = i128::from(index_after) - i128::from(index_before);
    let index_allocated_delta =
        i128::from(index_allocated_after) - i128::from(index_allocated_before);
    let index_growth_above_empty = i128::from(index_after) - i128::from(empty_index.0);
    let index_allocated_growth_above_empty =
        i128::from(index_allocated_after) - i128::from(empty_index.1);
    Ok(json!({
        "type": "case",
        "name": case.name,
        "seed": format!("0x{:016x}", case.seed),
        "objects": case.objects.len(),
        "logical_bytes": expected.logical_bytes,
        "parts": expected.parts,
        "unique_chunks": expected.unique_chunks,
        "indexed_payload_bytes": expected.segment_bytes,
        "segment_file_bytes_before_open_writes": segment_before,
        "segment_file_bytes_before_close": segment_open,
        "segment_file_bytes_after_close": segment_after,
        "segment_allocated_bytes_before_open_writes": segment_allocated_before,
        "segment_allocated_bytes_before_close": segment_allocated_open,
        "segment_allocated_bytes_after_close": segment_allocated_after,
        "index_file_bytes_before_open_writes": index_before,
        "index_file_bytes_before_close": index_open,
        "index_file_bytes_after_close": index_after,
        "index_allocated_bytes_before_open_writes": index_allocated_before,
        "index_allocated_bytes_before_close": index_allocated_open,
        "index_allocated_bytes_after_close": index_allocated_after,
        "empty_index_file_bytes_after_close": empty_index.0,
        "empty_index_allocated_bytes_after_close": empty_index.1,
        "index_growth_bytes_apparent": index_delta,
        "index_growth_bytes_allocated": index_allocated_delta,
        "index_growth_apparent_bytes_per_object": index_delta / case.objects.len() as i128,
        "index_growth_allocated_bytes_per_object": index_allocated_delta / case.objects.len() as i128,
        "index_growth_above_empty_bytes_apparent": index_growth_above_empty,
        "index_growth_above_empty_bytes_allocated": index_allocated_growth_above_empty,
        "index_growth_above_empty_apparent_bytes_per_object": index_growth_above_empty / case.objects.len() as i128,
        "index_allocated_exceeds_segment_allocated": index_allocated_after > segment_allocated_after,
        "byte_checks_before_and_after_close": true,
        "object_and_part_quotas_exactly_filled": true,
    }))
}

fn check_limits(root: &Path) -> io::Result<serde_json::Value> {
    let byte_dir = root.join("limit-bytes");
    fs::create_dir(&byte_dir)?;
    let mut byte_store = Store::open(&byte_dir, 3, 4, 8)?;
    let prior = b"old";
    byte_store.put(key(prior), prior)?;
    let segment_before_refusal = byte_store
        .inventory_files()
        .observe()
        .segment
        .apparent_bytes;
    let four = b"four";
    if byte_store.put(key(four), four).err().map(|e| e.kind()) != Some(ErrorKind::StorageFull)
        || byte_store
            .inventory_files()
            .observe()
            .segment
            .apparent_bytes
            != segment_before_refusal
        || byte_store.get(key(prior), prior.len() as u64)?.as_deref() != Some(prior.as_slice())
        || byte_store.get(key(four), 4)?.is_some()
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "byte quota refusal changed prior data or appended payload",
        ));
    }
    drop(byte_store);

    let object_dir = root.join("limit-objects");
    fs::create_dir(&object_dir)?;
    let mut object_store = Store::open(&object_dir, 128, 1, 8)?;
    let first = b"one";
    let second = b"two";
    object_store.put(key(first), first)?;
    let segment_before_object_refusal = object_store
        .inventory_files()
        .observe()
        .segment
        .apparent_bytes;
    if object_store
        .put(key(second), second)
        .err()
        .map(|e| e.kind())
        != Some(ErrorKind::StorageFull)
        || object_store
            .inventory_files()
            .observe()
            .segment
            .apparent_bytes
            != segment_before_object_refusal
        || object_store.get(key(first), first.len() as u64)?.as_deref() != Some(first.as_slice())
        || object_store
            .get(key(second), second.len() as u64)?
            .is_some()
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "object quota refusal changed prior content",
        ));
    }
    drop(object_store);

    let part_dir = root.join("limit-parts");
    fs::create_dir(&part_dir)?;
    let mut part_store = Store::open(&part_dir, 512 * 1024, 8, 1)?;
    let single = b"single-part";
    let multi = bytes(SEED ^ 0x7061_7274, 256 * 1024 + 1);
    if forge_storage::split(&multi).count() < 2 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "part-limit fixture did not split",
        ));
    }
    part_store.put(key(single), single)?;
    let segment_before_part_refusal = part_store
        .inventory_files()
        .observe()
        .segment
        .apparent_bytes;
    if part_store.put(key(&multi), &multi).err().map(|e| e.kind()) != Some(ErrorKind::StorageFull)
        || part_store
            .inventory_files()
            .observe()
            .segment
            .apparent_bytes
            != segment_before_part_refusal
        || part_store.get(key(single), single.len() as u64)?.as_deref() != Some(single.as_slice())
        || part_store.get(key(&multi), multi.len() as u64)?.is_some()
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "part quota refusal changed prior content",
        ));
    }
    Ok(json!({
        "type": "limit_checks",
        "byte_limit_refusal_preserved_store": true,
        "object_limit_refusal_preserved_store": true,
        "part_limit_refusal_preserved_store": true,
        "part_probe_chunks": forge_storage::split(&multi).count(),
    }))
}

fn main() -> io::Result<()> {
    if env::args_os().len() != 1 {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "this bounded fixture takes no arguments",
        ));
    }
    let scratch = Scratch::new()?;
    println!(
        "{}",
        json!({
            "type": "run",
            "seed": format!("0x{SEED:016x}"),
            "max_case_objects": MAX_CASE_OBJECTS,
            "max_case_bytes": MAX_CASE_BYTES,
            "index_bytes_source": "index.v1.redb metadata length and allocated blocks after Store close",
            "segment_bytes_source": "payload.v1.seg file length; not drive writes",
        })
    );
    let empty_index = closed_empty_index(scratch.path())?;
    let mut random_cases = Vec::new();
    for case in cases() {
        let measurement = measure(&case, scratch.path(), empty_index)?;
        if case.name.starts_with("random_") {
            random_cases.push(measurement.clone());
        }
        println!("{measurement}");
    }
    let crossover = random_cases.iter().find(|row| {
        row["segment_allocated_bytes_after_close"]
            .as_u64()
            .zip(row["index_allocated_bytes_after_close"].as_u64())
            .is_some_and(|(segment, index)| segment > index)
    });
    println!(
        "{}",
        json!({
            "type": "crossover",
            "first_random_object_size_where_payload_exceeds_total_index_allocation": crossover.map(|row| row["name"].clone()),
        })
    );
    println!("{}", check_limits(scratch.path())?);
    Ok(())
}
