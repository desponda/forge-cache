//! Independent post-run oracle for stopped readwidth-load owner stores.
use super::Result;
use forge_service::store::{
    Store,
    inventory::{Entry, Kind, Summary},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
};

mod restart;
#[allow(unused_imports)] // The caller is wired by the restart workstream.
pub(super) use restart::verify_restart;

const SEED: u32 = 42;
const BUCKETS: usize = 4;
const STORED_PER_BUCKET: usize = 12;
const ABSENT_PER_BUCKET: usize = 4;
const MAX_BYTES: u64 = 8 << 20;
const MAX_OBJECTS: u64 = 256;
const MAX_PARTS: u64 = 1024;
const PAGE: usize = 32;
const SIZES: [usize; 2] = [8 << 10, 32 << 10];

type Key = [u8; 32];
type Contents = BTreeMap<Key, Vec<u8>>;

#[derive(Debug)]
struct OwnerPath {
    group: usize,
    member: usize,
    path: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ModelSummary {
    objects: u64,
    parts: u64,
    chunks: u64,
    bytes: u64,
}

fn digest(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

fn next(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

fn owner_path(path: &Path) -> Result<OwnerPath> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("owner path has no UTF-8 name")?;
    let rest = name
        .strip_prefix("owner-")
        .ok_or("invalid owner path name")?;
    let (group, member) = rest.split_once('-').ok_or("invalid owner path name")?;
    if member.contains('-') {
        return Err("invalid owner path name".into());
    }
    Ok(OwnerPath {
        group: group.parse()?,
        member: member.parse()?,
        path: path.to_path_buf(),
    })
}

fn groups(paths: &[PathBuf]) -> Result<Vec<[PathBuf; 3]>> {
    if paths.is_empty() || paths.len() > 12 || paths.len() % 3 != 0 {
        return Err("expected one, two or four complete owner triples".into());
    }
    let mut grouped: BTreeMap<usize, [Option<PathBuf>; 3]> = BTreeMap::new();
    for path in paths {
        let owner = owner_path(path)?;
        if owner.member >= 3 {
            return Err("owner member index is outside its triple".into());
        }
        let triple = grouped.entry(owner.group).or_insert([None, None, None]);
        if triple[owner.member].replace(owner.path).is_some() {
            return Err("duplicate owner member path".into());
        }
    }
    let count = grouped.len();
    if !matches!(count, 1 | 2 | 4) || grouped.keys().copied().ne(0..count) {
        return Err("owner group indices are missing or unsupported".into());
    }
    grouped
        .into_values()
        .map(|triple| {
            let [a, b, c] = triple;
            Ok([
                a.ok_or("owner group is missing member zero")?,
                b.ok_or("owner group is missing member one")?,
                c.ok_or("owner group is missing member two")?,
            ])
        })
        .collect()
}

fn expected(size: usize, group_count: usize) -> Result<Vec<Contents>> {
    if !SIZES.contains(&size) {
        return Err(format!("unsupported readwidth payload size {size}").into());
    }
    if !matches!(group_count, 1 | 2 | 4) {
        return Err("unsupported placement group count".into());
    }
    let mut buckets: [usize; BUCKETS] = [0; BUCKETS];
    let mut contents: Vec<Contents> = (0..group_count).map(|_| BTreeMap::new()).collect();
    let mut found = [0; BUCKETS];

    for nonce in 0..4096u32 {
        let mut state = SEED.wrapping_add(nonce);
        let mut data = vec![0; size];
        data[..4].copy_from_slice(&nonce.to_le_bytes());
        for word in data[4..].as_chunks_mut::<4>().0 {
            *word = next(&mut state).to_le_bytes();
        }
        let key = digest(&data);
        let bucket = usize::from(key[0]) % BUCKETS;
        if buckets[bucket] == STORED_PER_BUCKET + ABSENT_PER_BUCKET {
            continue;
        }
        if buckets[bucket] < STORED_PER_BUCKET {
            let group = bucket % group_count;
            if contents[group].insert(key, data).is_some() {
                return Err("duplicate digest in independent workload model".into());
            }
            found[bucket] += 1;
        }
        buckets[bucket] += 1;
        if buckets
            .iter()
            .all(|count| *count == STORED_PER_BUCKET + ABSENT_PER_BUCKET)
        {
            break;
        }
    }
    if buckets
        .iter()
        .any(|count| *count != STORED_PER_BUCKET + ABSENT_PER_BUCKET)
        || found.iter().any(|count| *count != STORED_PER_BUCKET)
    {
        return Err("independent workload model did not fill all placement buckets".into());
    }
    Ok(contents)
}

fn model_summary(contents: &Contents) -> Result<ModelSummary> {
    let mut parts = 0u64;
    let mut chunks = HashMap::<Key, u32>::new();
    for data in contents.values() {
        for chunk in forge_storage::split(data) {
            parts += 1;
            let key = digest(chunk);
            if let Some(previous) = chunks.insert(key, chunk.len() as u32) {
                if previous != chunk.len() as u32 {
                    return Err("independent chunk digest length conflict".into());
                }
            }
        }
    }
    Ok(ModelSummary {
        objects: contents.len() as u64,
        parts,
        chunks: chunks.len() as u64,
        bytes: chunks.values().map(|length| u64::from(*length)).sum(),
    })
}

fn read_owner(path: &Path, group: usize, groups: usize) -> Result<(Contents, Summary)> {
    let store = Store::open(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)?;
    if !store.pending_repairs(None)?.is_empty() {
        return Err(format!("owner {path:?} still has pending repair debt").into());
    }
    let mut inventory = store.inventory()?;
    let summary = *inventory.summary();
    if summary != store.inventory_summary()? {
        return Err(format!("owner {path:?} inventory summary changed during read").into());
    }
    let mut contents = Contents::new();
    let mut parts = 0u64;
    loop {
        let page = inventory.page(PAGE)?;
        for entry in page.entries {
            verify_entry(&store, &entry, group, groups, &mut contents)?;
            parts = parts
                .checked_add(entry.parts)
                .ok_or("owner part total overflow")?;
        }
        if !page.more {
            break;
        }
    }
    if contents.is_empty() {
        return Err(format!("owner group {group} contains no objects").into());
    }
    if summary.objects != contents.len() as u64
        || summary.actions != 0
        || summary.action_bytes != 0
        || summary.cas_parts != parts
        || summary
            .indexed_bytes
            .is_some_and(|bytes| bytes != summary.bytes_quota.used)
        || summary.objects_quota.used != summary.objects
        || summary.parts_quota.used != summary.cas_parts
        || summary.bytes_quota.used != summary.committed_end
        || summary.tail_bytes != 0
        || !summary.segment_writable
        || summary.bytes_quota.limit != MAX_BYTES
        || summary.objects_quota.limit != MAX_OBJECTS
        || summary.parts_quota.limit != MAX_PARTS
    {
        return Err(format!("owner {path:?} storage summary is inconsistent").into());
    }
    Ok((contents, summary))
}

fn verify_entry(
    store: &Store,
    entry: &Entry,
    group: usize,
    groups: usize,
    contents: &mut Contents,
) -> Result<()> {
    if entry.kind != Kind::Cas || usize::from(entry.digest[0]) % BUCKETS % groups != group {
        return Err(format!("owner group {group} contains a misplaced or non-CAS entry").into());
    }
    let bytes = store
        .get(entry.digest, entry.size)?
        .ok_or_else(|| format!("owner group {group} is missing an indexed object"))?;
    if bytes.len() as u64 != entry.size || digest(&bytes) != entry.digest {
        return Err(format!("owner group {group} returned incorrect object bytes").into());
    }
    if contents.insert(entry.digest, bytes).is_some() {
        return Err(format!("owner group {group} contains a duplicate digest").into());
    }
    Ok(())
}

/// Reopen all stopped owners and compare each replica triple with the fixed
/// deterministic workload, placement rule, verified bytes and store totals.
pub(super) fn verify(paths: &[PathBuf]) -> Result<Value> {
    let grouped = groups(paths)?;
    let first_path = &grouped[0][0];
    let (first_contents, first_summary) = read_owner(first_path, 0, grouped.len())?;
    let size = first_contents
        .values()
        .next()
        .map(Vec::len)
        .ok_or("first owner group is empty")?;
    if first_contents.values().any(|bytes| bytes.len() != size) {
        return Err("owner contains mixed object sizes".into());
    }
    let model = expected(size, grouped.len())?;
    let mut results = Vec::with_capacity(grouped.len());

    for (group, triple) in grouped.iter().enumerate() {
        let expected_contents = &model[group];
        if expected_contents.is_empty() {
            return Err(format!("expected group {group} is empty").into());
        }
        let expected_summary = model_summary(expected_contents)?;
        let mut group_summary = None;
        for (member, path) in triple.iter().enumerate() {
            let (contents, summary) = if group == 0 && member == 0 {
                (first_contents.clone(), first_summary)
            } else {
                read_owner(path, group, grouped.len())?
            };
            if contents != *expected_contents {
                return Err(format!(
                    "owner group {group} member {member} differs from expected placement contents"
                )
                .into());
            }
            if summary.objects != expected_summary.objects
                || summary.cas_parts != expected_summary.parts
                || summary.chunks != expected_summary.chunks
                || summary.bytes_quota.used != expected_summary.bytes
            {
                return Err(format!(
                    "owner group {group} member {member} differs from independent summary totals"
                )
                .into());
            }
            if let Some(previous) = group_summary {
                if previous != summary {
                    return Err(format!("owner group {group} replica summaries differ").into());
                }
            } else {
                group_summary = Some(summary);
            }
        }
        let summary = group_summary.ok_or("empty owner group")?;
        results.push(json!({
            "group": group,
            "replicas": triple.len(),
            "objectsPerReplica": summary.objects,
            "partsPerReplica": summary.cas_parts,
            "chunksPerReplica": summary.chunks,
            "uniquePayloadBytesPerReplica": summary.bytes_quota.used,
        }));
    }
    Ok(json!({
        "type": "storage_verdict",
        "groups": grouped.len(),
        "owners": paths.len(),
        "bytesPerObject": size,
        "verifiedCopies": model.iter().map(BTreeMap::len).sum::<usize>() * 3,
        "groupsVerified": results,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::DirBuilderExt,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            loop {
                let path = std::env::temp_dir().join(format!(
                    "forge-readwidth-verdict-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
                let mut builder = fs::DirBuilder::new();
                match builder.mode(0o700).create(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("create test directory: {error}"),
                }
            }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_owner(path: &Path, contents: &Contents) {
        fs::create_dir(path).unwrap();
        let mut store = Store::open(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
        for (key, bytes) in contents {
            store.put(*key, bytes).unwrap();
        }
    }

    fn owner_paths(root: &Path, group_count: usize) -> Vec<PathBuf> {
        (0..group_count)
            .flat_map(|group| {
                (0..3).map(move |member| root.join(format!("owner-{group}-{member}")))
            })
            .collect()
    }

    #[test]
    fn independent_model_has_expected_placements_and_size_bounds() {
        for size in SIZES {
            for group_count in [1, 2, 4] {
                let groups = expected(size, group_count).unwrap();
                assert_eq!(groups.len(), group_count);
                assert_eq!(
                    groups.iter().map(BTreeMap::len).sum::<usize>(),
                    BUCKETS * STORED_PER_BUCKET
                );
                for (group, objects) in groups.iter().enumerate() {
                    assert!(!objects.is_empty());
                    assert!(
                        objects
                            .keys()
                            .all(|key| usize::from(key[0]) % BUCKETS % group_count == group)
                    );
                }
            }
        }
    }

    #[test]
    fn rejects_empty_incomplete_duplicate_and_misnamed_owner_inputs() {
        assert!(verify(&[]).is_err());
        let path = |name: &str| PathBuf::from("/tmp").join(name);
        assert!(verify(&[path("owner-0-0")]).is_err());
        assert!(verify(&[path("owner-0-0"), path("owner-0-1"), path("owner-0-1"),]).is_err());
        assert!(verify(&[path("owner-0-0"), path("owner-0-1"), path("not-an-owner"),]).is_err());
    }

    #[test]
    fn verifies_exact_contents_and_summary_for_every_replica() {
        let root = TestDir::new();
        let model = expected(SIZES[0], 2).unwrap();
        let paths = owner_paths(&root.0, 2);
        for (group, contents) in model.iter().enumerate() {
            for member in 0..3 {
                write_owner(&paths[group * 3 + member], contents);
            }
        }
        let result = verify(&paths).unwrap();
        assert_eq!(result["groups"], 2);
        assert_eq!(result["owners"], 6);
        assert_eq!(result["bytesPerObject"], SIZES[0]);
        assert_eq!(result["verifiedCopies"], BUCKETS * STORED_PER_BUCKET * 3);
    }

    #[test]
    fn rejects_missing_copy_and_wrong_group_placement() {
        let model = expected(SIZES[0], 2).unwrap();
        let root = TestDir::new();
        let paths = owner_paths(&root.0, 2);
        for (group, contents) in model.iter().enumerate() {
            for member in 0..3 {
                let mut copy = contents.clone();
                if group == 0 && member == 2 {
                    copy.pop_first();
                }
                write_owner(&paths[group * 3 + member], &copy);
            }
        }
        assert!(verify(&paths).is_err());

        let empty_root = TestDir::new();
        let empty_paths = owner_paths(&empty_root.0, 2);
        let empty = Contents::new();
        for (group, contents) in model.iter().enumerate() {
            for member in 0..3 {
                let copy = if group == 1 { &empty } else { contents };
                write_owner(&empty_paths[group * 3 + member], copy);
            }
        }
        assert!(verify(&empty_paths).is_err());

        let wrong_root = TestDir::new();
        let wrong_paths = owner_paths(&wrong_root.0, 2);
        for group in 0..2 {
            for member in 0..3 {
                let mut copy = model[group].clone();
                if group == 0 && member == 0 {
                    let (wrong_key, wrong_bytes) = model[1].first_key_value().unwrap();
                    copy.insert(*wrong_key, wrong_bytes.clone());
                }
                write_owner(&wrong_paths[group * 3 + member], &copy);
            }
        }
        assert!(verify(&wrong_paths).is_err());
    }
}
