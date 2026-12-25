//! Reopen one stopped owner at a time and validate every indexed payload.
use super::{
    Result,
    fixture::{Blob, Fixture},
    oracle::{Cohort, Key, Ledger, Placement, Rows, SourceAudit},
    traffic::Lane,
};
use forge_service::store::{Store, inventory::Kind};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

const SOURCE_GROUPS: usize = 2;
const OWNERS: usize = 9;
const MEMBERS: usize = 3;
const WEIGHT: u16 = 2;
const STORE_BYTES: u64 = 32 << 20;
const STORE_OBJECTS: u64 = 1024;
const STORE_PARTS: u64 = 4096;

pub(super) struct Counters {
    pub(super) scanned_entries: usize,
    pub(super) moved_objects: usize,
    pub(super) logical_bytes: usize,
    pub(super) caught_up: usize,
    pub(super) staged_bytes: u64,
}

pub(super) struct Before<'a> {
    ledger: Ledger<'a>,
    sources: SourceAudit,
    ids: Vec<Key>,
    post: [Option<&'a Blob>; SOURCE_GROUPS],
    pub(super) counters: Counters,
}

fn record<'a>(
    ledger: &mut Ledger<'a>,
    cohort: Cohort,
    blob: &'a Blob,
    acknowledged: bool,
) -> Result<()> {
    let mut key = [0; 32];
    let hash = blob.digest.hash.as_bytes();
    if hash.len() != key.len() * 2 {
        return Err("invalid fixture digest length".into());
    }
    for (byte, pair) in key.iter_mut().zip(hash.as_chunks::<2>().0) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
    }
    if blob.digest.size_bytes != blob.bytes.len() as i64
        || ledger.before.route(&key) != blob.group
        || (ledger.after.route(&key) != blob.group) != blob.moves
    {
        return Err("fixture digest, size or placement disagrees with the oracle".into());
    }
    ledger.record(cohort, key, &blob.bytes, acknowledged)?;
    Ok(())
}

pub(super) fn before<'a>(
    fixture: &'a Fixture,
    lanes: &[Lane],
    owners: &[PathBuf],
    post_indices: [Option<usize>; SOURCE_GROUPS],
) -> Result<Before<'a>> {
    let mut ledger = Ledger::new(Placement::initial(SOURCE_GROUPS)?, WEIGHT)?;
    for blob in fixture
        .seed
        .iter()
        .flatten()
        .chain(&fixture.hot)
        .chain(&fixture.late)
    {
        record(&mut ledger, Cohort::Before, blob, true)?;
    }

    let mut writers = [None; SOURCE_GROUPS];
    for lane in lanes.iter().filter(|lane| lane.writes) {
        let slot = writers
            .get_mut(lane.group)
            .ok_or("unknown foreground writer group")?;
        if slot.replace(lane).is_some() {
            return Err("duplicate foreground writer group".into());
        }
    }
    let mut post = [None; SOURCE_GROUPS];
    for (group, writer) in writers.into_iter().enumerate() {
        let writer = writer.ok_or("missing foreground writer group")?;
        let fresh = &fixture.fresh[group];
        let attempted = fresh
            .get(..writer.attempts())
            .ok_or("foreground attempt outside corpus")?;
        let mut acked = writer.acknowledged().peekable();
        for (index, blob) in attempted.iter().enumerate() {
            let acknowledged = acked.next_if_eq(&index).is_some();
            record(&mut ledger, Cohort::Before, blob, acknowledged)?;
        }
        if acked.next().is_some() {
            return Err("write acknowledgement outside attempted prefix".into());
        }
        if let Some(index) = post_indices[group] {
            if index < attempted.len() {
                return Err("post-cutover write already attempted before growth".into());
            }
            post[group] = Some(
                fresh
                    .get(index)
                    .ok_or("post-cutover index outside fixture")?,
            );
        }
    }
    snapshot(ledger, owners, post)
}

fn snapshot<'a>(
    ledger: Ledger<'a>,
    owners: &[PathBuf],
    post: [Option<&'a Blob>; SOURCE_GROUPS],
) -> Result<Before<'a>> {
    let (mut snapshots, ids) = read_owners(owners, &ledger)?;
    let stage = snapshots.pop().ok_or("missing staged triple")?;
    let sources = ledger.verify_sources(snapshots)?;
    let counters = Counters {
        scanned_entries: sources.scanned_entries,
        moved_objects: sources.moving.len(),
        logical_bytes: usize::try_from(sources.logical_bytes)?,
        caught_up: sources.verify_stage(&stage)?,
        staged_bytes: stage[0]
            .iter()
            .filter(|(key, _)| stage[1].contains_key(*key) && stage[2].contains_key(*key))
            .map(|(_, size)| *size)
            .sum(),
    };
    Ok(Before {
        ledger,
        sources,
        ids,
        post,
        counters,
    })
}

impl<'a> Before<'a> {
    pub(super) fn postcutover(&self) -> impl Iterator<Item = &'a Blob> + '_ {
        self.post.iter().flatten().copied()
    }

    pub(super) fn verify_after(mut self, owners: &[PathBuf]) -> Result<usize> {
        for blob in self.post.into_iter().flatten() {
            record(&mut self.ledger, Cohort::After, blob, true)?;
        }
        let (snapshots, ids) = read_owners(owners, &self.ledger)?;
        if ids != self.ids {
            return Err("owner identities changed across the cutover".into());
        }
        self.ledger.verify_after(&self.sources, &snapshots)?;
        Ok(snapshots.iter().flatten().map(Rows::len).sum())
    }
}

fn read_owners(paths: &[PathBuf], ledger: &Ledger<'_>) -> Result<(Vec<[Rows; MEMBERS]>, Vec<Key>)> {
    if paths.len() != OWNERS {
        return Err("expected six source paths and three target paths".into());
    }
    let mut groups = Vec::with_capacity(OWNERS / MEMBERS);
    let mut ids = Vec::with_capacity(OWNERS);
    let mut seen = BTreeSet::new();
    for triple in paths.as_chunks::<MEMBERS>().0 {
        let mut replicas: [Rows; MEMBERS] = std::array::from_fn(|_| Rows::new());
        for (replica, path) in replicas.iter_mut().zip(triple) {
            let (id, rows) = read_owner(path, ledger)
                .map_err(|error| format!("audit owner {}: {error}", path.display()))?;
            if !seen.insert(id) {
                return Err(format!("duplicate owner identity at {}", path.display()).into());
            }
            ids.push(id);
            *replica = rows;
        }
        groups.push(replicas);
    }
    Ok((groups, ids))
}

fn read_owner(path: &Path, ledger: &Ledger<'_>) -> Result<(Key, Rows)> {
    if !fs::symlink_metadata(path)?.is_dir()
        || !fs::symlink_metadata(path.join("index.v1.redb"))?.is_file()
        || !fs::symlink_metadata(path.join("payload.v1.seg"))?.is_file()
    {
        return Err("expected an existing owner store".into());
    }
    let store = Store::open(path, STORE_BYTES, STORE_OBJECTS, STORE_PARTS)?;
    let id = store.member_id()?.ok_or("owner has no storage identity")?;
    let mut inventory = store.inventory()?;
    let summary = *inventory.summary();
    if summary.actions != 0 || summary.tail_bytes != 0 || !summary.segment_writable {
        return Err("owner has an action, unpublished tail or fenced segment".into());
    }
    let mut rows = Rows::new();
    let mut parts = 0;
    loop {
        let page = inventory.page(32)?;
        for item in page.entries {
            if item.kind != Kind::Cas || item.bytes != item.size {
                return Err("unexpected non-CAS inventory row or inconsistent size".into());
            }
            let expected = ledger
                .expected_payload(&item.digest)
                .ok_or("unexpected inventory digest")?;
            if expected.len() as u64 != item.size {
                return Err("inventory size differs from the fixture".into());
            }
            if store.get(item.digest, item.size)?.as_deref() != Some(expected) {
                return Err("stored bytes differ from the fixture".into());
            }
            if rows.insert(item.digest, item.size).is_some() {
                return Err("duplicate inventory digest".into());
            }
            parts += item.parts;
        }
        if !page.more {
            break;
        }
    }
    if rows.len() as u64 != summary.objects || parts != summary.cas_parts {
        return Err("inventory counts disagree with owner summary".into());
    }
    Ok((id, rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};

    fn write(path: &Path, blob: &Blob) {
        let mut store = Store::open(path, STORE_BYTES, STORE_OBJECTS, STORE_PARTS).unwrap();
        store
            .put(Sha256::digest(&blob.bytes).into(), &blob.bytes)
            .unwrap();
    }

    #[test]
    fn reopened_audit_counts_source_union_and_requires_each_final_copy() {
        let fixture = Fixture::new(false);
        let moving = &fixture.late[0];
        let uncertain = &fixture.late[1];
        let stationary = &fixture.hot[0];
        let new = fixture.fresh[1].last().unwrap();
        assert!(!new.moves);
        let mut ledger = Ledger::new(Placement::initial(2).unwrap(), WEIGHT).unwrap();
        record(&mut ledger, Cohort::Before, moving, true).unwrap();
        record(&mut ledger, Cohort::Before, stationary, true).unwrap();
        record(&mut ledger, Cohort::Before, uncertain, false).unwrap();

        let root = Dir::new();
        let owners: Vec<_> = (0..OWNERS)
            .map(|index| root.0.join(format!("owner-{index}")))
            .collect();
        for owner in &owners {
            fs::create_dir(owner).unwrap();
            Store::open(owner, STORE_BYTES, STORE_OBJECTS, STORE_PARTS)
                .unwrap()
                .ensure_member_id()
                .unwrap();
        }
        for owner in &owners[..3] {
            write(owner, moving);
            write(owner, stationary);
        }
        write(&owners[4], uncertain);
        write(&owners[6], moving);
        write(&owners[7], moving);
        let audit = snapshot(ledger, &owners, [None, Some(new)]).unwrap();
        assert_eq!(audit.counters.scanned_entries, 7);
        assert_eq!(audit.counters.moved_objects, 2);
        assert_eq!(
            audit.counters.logical_bytes,
            moving.bytes.len() + uncertain.bytes.len()
        );
        assert_eq!(audit.counters.caught_up, 2);
        assert_eq!(
            audit
                .postcutover()
                .map(|blob| &blob.digest)
                .collect::<Vec<_>>(),
            [&new.digest]
        );

        // Replay finish-growth's visible effects, retaining the historical source.
        for owner in &owners[6..] {
            write(owner, moving);
            write(owner, uncertain);
        }
        for owner in &owners[3..5] {
            write(owner, new);
        }
        let error = audit.verify_after(&owners).unwrap_err().to_string();
        assert!(
            error.contains("acknowledged post-growth key missing"),
            "{error}"
        );
    }

    #[test]
    fn verifies_exact_bytes_when_reopening_a_nonempty_owner() {
        let fixture = Fixture::new(false);
        let blob = &fixture.hot[0];
        let mut ledger = Ledger::new(Placement::initial(2).unwrap(), WEIGHT).unwrap();
        record(&mut ledger, Cohort::Before, blob, true).unwrap();
        let root = Dir::new();
        // A missing pair must never be materialized by an offline audit.
        assert!(read_owner(&root.0, &ledger).is_err());
        assert!(fs::read_dir(&root.0).unwrap().next().is_none());
        Store::open(&root.0, STORE_BYTES, STORE_OBJECTS, STORE_PARTS)
            .unwrap()
            .ensure_member_id()
            .unwrap();
        write(&root.0, blob);
        assert_eq!(read_owner(&root.0, &ledger).unwrap().1.len(), 1);

        use std::os::unix::fs::FileExt;
        let segment = fs::OpenOptions::new()
            .write(true)
            .open(root.0.join("payload.v1.seg"))
            .unwrap();
        segment.write_all_at(&[blob.bytes[0] ^ 1], 0).unwrap();
        segment.sync_all().unwrap();
        assert!(read_owner(&root.0, &ledger).is_err());
    }
}

#[cfg(test)]
#[path = "audit/checks.rs"]
mod checks;
