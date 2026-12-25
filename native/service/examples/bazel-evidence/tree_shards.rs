//! Audit the small fixture's closure independently of router reads and routing code.
use super::{MAX_DESCRIPTOR, OWNERS, digest, expected_files, hash, open, read, verify_tree};
use crate::evidence::Result;
use crate::wire::build::bazel::remote::execution::v2::{Digest, OutputDirectory};
use forge_service::store::Store;
use std::{collections::BTreeMap, path::Path};

type Closure = BTreeMap<[u8; 32], (Digest, Vec<u8>)>;

fn group(hash: [u8; 32]) -> usize {
    // The initial equal two-group layout routes on the low bit of the
    // little-endian digest prefix. Keep this oracle separate from placement.rs.
    usize::from(hash[0] & 1)
}

fn record(closure: &mut Closure, key: &Digest, bytes: &[u8]) -> Result<()> {
    if digest(bytes) != *key {
        return Err(format!("fixture bytes do not match {}", key.hash));
    }
    closure
        .entry(hash(key)?)
        .or_insert_with(|| (key.clone(), bytes.to_vec()));
    Ok(())
}

pub(super) fn check(root: &Path, directories: &[OutputDirectory; 2], phase: &str) -> Result<()> {
    let mut closure = Closure::new();
    let mut seen = [false; 2];
    let mut crosses_groups = false;
    for directory in directories {
        let descriptor = directory
            .tree_digest
            .as_ref()
            .ok_or("Bazel action did not publish a Tree digest")?;
        let assigned_group = group(hash(descriptor)?);
        let owner = OWNERS[assigned_group * 3];
        let bytes = read(&open(&root.join(owner))?, descriptor, MAX_DESCRIPTOR)
            .map_err(|error| format!("{phase}: {owner}: Tree {}: {error}", descriptor.hash))?;
        record(&mut closure, descriptor, &bytes)?;
        let revision = verify_tree(directory, &bytes, true, |key, bytes| {
            record(&mut closure, key, bytes)
        })?;
        if std::mem::replace(&mut seen[revision], true) {
            return Err(format!("{phase}: duplicate fixture Tree revision"));
        }
        for leaf in expected_files(revision == 1)[..3]
            .iter()
            .filter(|file| !file.bytes.is_empty())
        {
            crosses_groups |= group(hash(&digest(leaf.bytes))?) != assigned_group;
        }
    }
    if !crosses_groups {
        return Err(format!(
            "{phase}: no Tree descriptor and descendant span groups"
        ));
    }

    for (index, owner) in OWNERS.iter().enumerate() {
        let store = open(&root.join(owner))?;
        check_owner(&store, index / 3, &closure)
            .map_err(|error| format!("{phase}: {owner}: {error}"))?;
    }
    let objects = closure
        .values()
        .filter(|(_, bytes)| !bytes.is_empty())
        .count();
    println!(
        "recovery: {phase}: verified {objects} unique nonempty closure objects across two groups, {} assigned copies and {} off-group absences",
        objects * 3,
        objects * 3
    );
    Ok(())
}

fn check_owner(store: &Store, owner_group: usize, closure: &Closure) -> Result<()> {
    let page = store
        .cas_page_after(None)
        .map_err(|error| error.to_string())?;
    if page.more {
        return Err("Tree fixture exceeds its bounded 128-row inventory".into());
    }
    for (&hash, (key, expected)) in closure {
        let entry = page.entries.iter().find(|row| row.digest == hash);
        if expected.is_empty() {
            if entry.is_some() || !read(store, key, 0)?.is_empty() {
                return Err("expected the implicit empty CAS object".into());
            }
        } else if owner_group == group(hash) {
            if entry.map(|row| row.size) != Some(expected.len() as u64) {
                return Err(format!(
                    "assigned object {} missing or wrong size",
                    key.hash
                ));
            }
            if read(store, key, expected.len())? != *expected {
                return Err(format!("wrong bytes for assigned object {}", key.hash));
            }
        } else if entry.is_some() {
            return Err(format!("off-group object {} is present", key.hash));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::Scratch;

    #[test]
    fn equal_group_oracle_uses_only_low_bit_of_first_byte() {
        assert_eq!(group([0; 32]), 0);
        assert_eq!(group([255; 32]), 1);
        let mut prefix = [255; 32];
        prefix[0] = 128;
        assert_eq!(group(prefix), 0);
    }

    #[test]
    fn owner_audit_rejects_missing_and_extra_copies_independently() {
        let seed = expected_files(false);
        let mut closure = Closure::new();
        for file in &seed[..3] {
            record(&mut closure, &digest(file.bytes), file.bytes).unwrap();
        }
        let data = hash(&digest(seed[0].bytes)).unwrap();
        let script = hash(&digest(seed[2].bytes)).unwrap();
        assert_eq!(group(data), 0);
        assert_eq!(group(script), 1);

        let root = Scratch::new(&std::env::temp_dir()).unwrap();
        let mut store = Store::open(root.path(), 1 << 20, 32, 32).unwrap();
        // Seed the CAS table without creating either expected nonempty row.
        let unrelated = b"fixture input";
        store
            .put(hash(&digest(unrelated)).unwrap(), unrelated)
            .unwrap();
        let missing = check_owner(&store, 0, &closure).unwrap_err();
        assert!(missing.contains("missing or wrong size"), "{missing}");

        store.put(data, seed[0].bytes).unwrap();
        check_owner(&store, 0, &closure).unwrap();
        store.put(script, seed[2].bytes).unwrap();
        let extra = check_owner(&store, 0, &closure).unwrap_err();
        assert!(extra.contains("off-group"), "{extra}");
        assert!(extra.contains(&digest(seed[2].bytes).hash), "{extra}");
    }
}
