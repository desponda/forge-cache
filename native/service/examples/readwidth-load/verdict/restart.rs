//! Storage oracle for the mixed corpus after one owner leaves and returns.
use super::{
    BUCKETS, Contents, MAX_BYTES, MAX_OBJECTS, MAX_PARTS, ModelSummary, Result, digest,
    model_summary, read_owner,
};

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

const GROUPS: usize = 4;
const MEMBERS: usize = 3;
const SEEDS_PER_GROUP: usize = 8;
const WRITERS: usize = 2;
const QUICK_ROUNDS: usize = 8;
const FULL_ROUNDS: usize = 64;
const SENTINEL_BYTES: usize = 32 << 10;

type Key = [u8; 32];

struct MixedModel {
    objects: [Contents; GROUPS],
    seeds: [BTreeSet<Key>; GROUPS],
    candidates: [BTreeSet<Key>; GROUPS],
    sentinel: (Key, Vec<u8>),
}

fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn sentinel() -> Result<(Key, Vec<u8>)> {
    let mut bytes = vec![0x61; SENTINEL_BYTES];
    for nonce in 0..64u32 {
        bytes[..4].copy_from_slice(&nonce.to_le_bytes());
        let key = digest(&bytes);
        if usize::from(key[0]) % GROUPS == 0 {
            return Ok((key, bytes));
        }
    }
    Err("could not regenerate sentinel placement".into())
}

fn mixed_model(quick: bool) -> Result<MixedModel> {
    let rounds = if quick { QUICK_ROUNDS } else { FULL_ROUNDS };
    let count = SEEDS_PER_GROUP + WRITERS * rounds;
    let size = if quick { 8 << 10 } else { 32 << 10 };
    let mut objects: [Contents; GROUPS] = std::array::from_fn(|_| BTreeMap::new());
    let mut ordered: [Vec<Key>; GROUPS] = std::array::from_fn(|_| Vec::with_capacity(count));

    for nonce in 0..4096u64 {
        let mut bytes = vec![0; size];
        bytes[..8].copy_from_slice(&(nonce | (0x4d58 << 48)).to_le_bytes());
        let mut state = nonce ^ 0x5a88_ef40_fc33_1d2b;
        for word in bytes[8..].as_chunks_mut::<8>().0 {
            *word = next(&mut state).to_le_bytes();
        }
        let key = digest(&bytes);
        let group = usize::from(key[0]) % GROUPS;
        if ordered[group].len() < count {
            if objects[group].insert(key, bytes).is_some() {
                return Err("duplicate mixed restart corpus digest".into());
            }
            ordered[group].push(key);
        }
        if ordered.iter().all(|entries| entries.len() == count) {
            break;
        }
    }
    if ordered.iter().any(|entries| entries.len() != count) {
        return Err("could not balance mixed restart corpus".into());
    }

    let seeds =
        std::array::from_fn(|group| ordered[group][..SEEDS_PER_GROUP].iter().copied().collect());
    let candidates =
        std::array::from_fn(|group| ordered[group][SEEDS_PER_GROUP..].iter().copied().collect());
    let sentinel = sentinel()?;
    if usize::from(sentinel.0[0]) % BUCKETS != 0
        || objects[0].insert(sentinel.0, sentinel.1.clone()).is_some()
    {
        return Err("sentinel conflicts with mixed restart corpus".into());
    }
    Ok(MixedModel {
        objects,
        seeds,
        candidates,
        sentinel,
    })
}

fn owners(paths: &[PathBuf]) -> Result<[[PathBuf; MEMBERS]; GROUPS]> {
    if paths.len() != GROUPS * MEMBERS {
        return Err("restart verdict requires twelve owner paths in slot order".into());
    }
    Ok(std::array::from_fn(|group| {
        std::array::from_fn(|member| paths[group * MEMBERS + member].clone())
    }))
}

fn compare_summary(
    actual: &Contents,
    summary: &forge_service::store::inventory::Summary,
) -> Result<ModelSummary> {
    let model = model_summary(actual)?;
    if summary.objects != model.objects
        || summary.cas_parts != model.parts
        || summary.chunks != model.chunks
        || summary.bytes_quota.used != model.bytes
        || summary
            .indexed_bytes
            .is_some_and(|bytes| bytes != model.bytes)
        || summary.objects_quota.used != model.objects
        || summary.parts_quota.used != model.parts
        || summary.bytes_quota.limit != MAX_BYTES
        || summary.objects_quota.limit != MAX_OBJECTS
        || summary.parts_quota.limit != MAX_PARTS
    {
        return Err("restart owner summary differs from independent content totals".into());
    }
    Ok(model)
}

/// Verify all stopped restart owners. Acked writes are required everywhere;
/// an unacknowledged candidate may be absent or appear on only some replicas.
pub fn verify_restart(
    paths: &[PathBuf],
    quick: bool,
    acknowledged_write_hashes: &[Key],
) -> Result<Value> {
    let paths = owners(paths)?;
    let model = mixed_model(quick)?;
    let acknowledged: BTreeSet<Key> = acknowledged_write_hashes.iter().copied().collect();
    let all_candidates: BTreeSet<Key> = model
        .candidates
        .iter()
        .flat_map(|set| set.iter().copied())
        .collect();
    if acknowledged.len() != acknowledged_write_hashes.len()
        || !acknowledged.is_subset(&all_candidates)
    {
        return Err("expected unique acknowledgements from measured writes".into());
    }

    let mut actual = Vec::with_capacity(GROUPS * MEMBERS);
    for (group, triple) in paths.iter().enumerate() {
        for path in triple {
            let (contents, summary) = read_owner(path, group, GROUPS)?;
            compare_summary(&contents, &summary)?;
            if contents
                .iter()
                .any(|(key, bytes)| model.objects[group].get(key) != Some(bytes))
            {
                return Err(format!(
                    "restart owner group {group} contains unknown or incorrect bytes"
                )
                .into());
            }
            for key in &model.seeds[group] {
                if !contents.contains_key(key) {
                    return Err(format!(
                        "restart owner group {group} is missing a seeded corpus object"
                    )
                    .into());
                }
            }
            if group == 0 && contents.get(&model.sentinel.0) != Some(&model.sentinel.1) {
                return Err("restart sentinel is not present on every group-zero owner".into());
            }
            actual.push(contents);
        }
    }

    let mut full_candidates = 0usize;
    let mut partial_candidates = 0usize;
    let mut absent_candidates = 0usize;
    for group in 0..GROUPS {
        for key in &model.candidates[group] {
            let copies = (0..MEMBERS)
                .filter(|member| actual[group * MEMBERS + member].contains_key(key))
                .count();
            if acknowledged.contains(key) && copies != MEMBERS {
                return Err(format!(
                    "acknowledged restart write lacks a full replica set: {key:?}"
                )
                .into());
            }
            match copies {
                MEMBERS => full_candidates += 1,
                0 => absent_candidates += 1,
                _ => partial_candidates += 1,
            }
        }
    }

    Ok(json!({
        "type": "restart_storage_verdict",
        "groups": GROUPS,
        "owners": paths.len() * MEMBERS,
        "quick": quick,
        "seedCopies": GROUPS * SEEDS_PER_GROUP * MEMBERS,
        "acknowledgedWrites": acknowledged.len(),
        "fullCandidateKeys": full_candidates,
        "partialCandidateKeys": partial_candidates,
        "absentCandidateKeys": absent_candidates,
        "sentinelCopies": MEMBERS,
        "allOwnerSummariesMatchIndependentContents": true,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_service::store::Store;
    use std::path::Path;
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
                    "forge-readwidth-restart-verdict-{}-{}",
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

    fn make_stores(
        root: &Path,
        model: &MixedModel,
        acked: Key,
        omit_ack_member: Option<usize>,
    ) -> Vec<PathBuf> {
        let partial = *model.candidates[2].first().unwrap();
        let mut paths = Vec::with_capacity(GROUPS * MEMBERS);
        for group in 0..GROUPS {
            for member in 0..MEMBERS {
                let path = root.join(format!("owner-{}", group * MEMBERS + member));
                std::fs::create_dir(&path).unwrap();
                let mut store = Store::open(&path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
                for key in &model.seeds[group] {
                    store.put(*key, &model.objects[group][key]).unwrap();
                }
                if group == 0 {
                    store.put(model.sentinel.0, &model.sentinel.1).unwrap();
                }
                if group == 1 && omit_ack_member != Some(member) {
                    store.put(acked, &model.objects[group][&acked]).unwrap();
                }
                if group == 2 && member < 2 {
                    store.put(partial, &model.objects[group][&partial]).unwrap();
                }
                paths.push(path);
            }
        }
        paths
    }

    #[test]
    fn mixed_restart_model_has_seed_and_candidate_sets_per_group() {
        for quick in [true, false] {
            let model = mixed_model(quick).unwrap();
            let rounds = if quick { QUICK_ROUNDS } else { FULL_ROUNDS };
            for group in 0..GROUPS {
                assert_eq!(model.seeds[group].len(), SEEDS_PER_GROUP);
                assert_eq!(model.candidates[group].len(), WRITERS * rounds);
                assert_eq!(
                    model.objects[group].len(),
                    SEEDS_PER_GROUP + WRITERS * rounds + usize::from(group == 0)
                );
                assert!(
                    model.objects[group]
                        .keys()
                        .all(|key| usize::from(key[0]) % GROUPS == group)
                );
            }
            assert_eq!(usize::from(model.sentinel.0[0]) % GROUPS, 0);
            assert_eq!(model.sentinel.1.len(), SENTINEL_BYTES);
        }
    }

    #[test]
    fn restart_paths_require_the_exact_twelve_slot_layout() {
        assert!(owners(&[]).is_err());
        assert!(owners(&vec![PathBuf::from("owner"); GROUPS * MEMBERS - 1]).is_err());
    }

    #[test]
    fn acknowledged_restart_writes_require_three_copies_but_unacked_may_be_partial() {
        let model = mixed_model(true).unwrap();
        let acked = *model.candidates[1].first().unwrap();
        let root = TestDir::new();
        let paths = make_stores(&root.0, &model, acked, None);
        let result = verify_restart(&paths, true, &[acked]).unwrap();
        assert!(verify_restart(&paths, true, &[model.sentinel.0]).is_err());
        assert!(verify_restart(&paths, true, &[*model.seeds[1].first().unwrap()]).is_err());
        assert!(verify_restart(&paths, true, &[acked, acked]).is_err());
        assert_eq!(result["acknowledgedWrites"], 1);
        assert_eq!(result["partialCandidateKeys"], 1);
        assert_eq!(result["sentinelCopies"], MEMBERS);
    }

    #[test]
    fn rejects_acknowledged_restart_write_missing_one_replica() {
        let model = mixed_model(true).unwrap();
        let acked = *model.candidates[1].first().unwrap();
        let root = TestDir::new();
        let paths = make_stores(&root.0, &model, acked, Some(2));
        assert!(verify_restart(&paths, true, &[acked]).is_err());
    }
}
