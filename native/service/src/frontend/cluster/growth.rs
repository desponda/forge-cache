//! Append one three-way shard while the router and owners are stopped.
//! The only publication point is the atomic membership replacement.
use super::{
    Placement, layout,
    members::{Members, lock},
    read_layout,
    rebuild::{check_actions, open_actions, scan, sync_target},
};
use crate::{Store, existing_store, open_store};
use forge_service::store::inventory::Kind;
use std::{error::Error, fs, path::Path};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub(crate) fn inspect(dir: &str) -> Result<()> {
    let root = Path::new(dir);
    let _guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::load(root, &base)?;
    let current = members
        .placements(&base)?
        .pop()
        .ok_or("missing placement")?;
    println!("generation={}", members.generation);
    for (i, (ports, weight)) in members
        .ports(&base)?
        .iter()
        .zip(current.weights())
        .enumerate()
    {
        let [a, b, c] = ports;
        let count = current
            .buckets()
            .iter()
            .filter(|&&v| usize::from(v) == i)
            .count();
        println!("group={i} ports={a},{b},{c} weight={weight} buckets={count}");
    }
    Ok(())
}

pub(crate) fn plan(dir: &str, weight: u16) -> Result<()> {
    let root = Path::new(dir);
    let _guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::load(root, &base)?;
    let current = members
        .placements(&base)?
        .pop()
        .ok_or("missing placement")?;
    let next = current.append(weight)?;
    let mut count = vec![0; current.weights().len()];
    for (&old, &new) in current.buckets().iter().zip(next.buckets()) {
        if old != new {
            count[usize::from(old)] += 1;
        }
    }
    println!(
        "generation={} weights={:?} moved_buckets={} total_buckets={} from_groups={:?}",
        members.generation,
        next.weights(),
        count.iter().sum::<usize>(),
        next.buckets().len(),
        count
    );
    Ok(())
}

// Flush before a batch reaches either bound. Large objects use the
// single-object path. No page or batch is retained across source stores.
#[derive(Default)]
struct Batch {
    items: Vec<([u8; 32], Vec<u8>)>,
    bytes: usize,
}

impl Batch {
    fn flush(&mut self, targets: &mut [Store]) -> Result<()> {
        if self.items.is_empty() {
            return Ok(());
        }
        let parts: Vec<_> = self
            .items
            .iter()
            .map(|(key, data)| (*key, data.as_slice()))
            .collect();
        for target in targets {
            for result in target.put_batch(&parts)? {
                result?;
            }
        }
        self.items.clear();
        self.bytes = 0;
        Ok(())
    }

    fn push(&mut self, targets: &mut [Store], key: [u8; 32], data: Vec<u8>) -> Result<()> {
        const MAX: usize = 3 << 20;
        if self.bytes + data.len() > MAX || self.items.len() == 128 {
            self.flush(targets)?;
        }
        if data.len() > MAX {
            for target in targets {
                target.put(key, &data)?;
            }
        } else {
            self.bytes += data.len();
            self.items.push((key, data));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Progress {
    scanned: u64,
    copied: u64,
    bytes: u64,
}

fn migrate(
    sources: &[Store],
    targets: &mut [Store],
    history: &[Placement],
    next: &Placement,
) -> Result<Progress> {
    let current = history.last().ok_or("missing placement")?;
    let mut stats = Progress::default();
    let new_group = current.weights().len();
    for (i, source) in sources.iter().enumerate() {
        let mut batch = Batch::default();
        let group = i / 3;
        scan(source, |entry| {
            stats.scanned += 1;
            let key = entry.digest;
            if entry.kind != Kind::Cas || !history.iter().any(|p| p.route(&key) == group) {
                return Err("unexpected entry on dedicated shard".into());
            }
            if current.route(&key) != group || next.route(&key) != new_group {
                return Ok(());
            }
            // Inventory keys are unique within a source. Completed batches
            // on the first target double as the cross-source dedup index.
            if targets[0].contains(key, entry.size)? {
                return Ok(());
            }
            let data = source
                .get(key, entry.size)?
                .ok_or("missing migration object")?;
            batch.push(targets, key, data)?;
            stats.copied += 1;
            stats.bytes += entry.size;
            Ok(())
        })?;
        batch.flush(targets)?;
    }
    for target in targets {
        let mut checked = 0;
        scan(target, |entry| {
            if entry.kind != Kind::Cas
                || next.route(&entry.digest) != new_group
                || target.get(entry.digest, entry.size)?.is_none()
            {
                return Err("migration verification failed".into());
            }
            checked += 1;
            Ok(())
        })?;
        if checked != stats.copied {
            return Err("migration object count mismatch".into());
        }
    }
    Ok(stats)
}

pub(crate) fn grow(dir: &str, weight: u16, triple: &str, paths: &[String]) -> Result<()> {
    let root = Path::new(dir);
    let _guard = lock(root, false)?;
    let base = read_layout(dir)?;
    let mut members = Members::load(root, &base)?;
    let mut history = members.placements(&base)?;
    let next = history.last().ok_or("missing placement")?.append(weight)?;
    let old = members.ids.len();
    if paths.len() != old + 3 {
        return Err("expected all current directories followed by three empty directories".into());
    }
    let ports = layout(&[triple.to_owned()], 0)?[0];
    members.added.push((ports, weight));
    members.generation = members
        .generation
        .checked_add(1)
        .ok_or("generation exhausted")?;
    members.ports(&base)?;
    let actions = open_actions(dir)?;
    let mut sources = Vec::new();
    for (path, id) in paths[..old].iter().zip(&members.ids) {
        let source = existing_store(path)?;
        if source.member_id()? != Some(*id) {
            return Err("source order or identity mismatch".into());
        }
        sources.push(source);
    }
    let mut targets = Vec::new();
    for path in &paths[old..] {
        if !fs::symlink_metadata(path)?.is_dir() || fs::read_dir(path)?.next().is_some() {
            return Err("expected fresh shard directories".into());
        }
        let mut store = open_store(path)?;
        members.ids.push(store.ensure_member_id()?);
        targets.push(store);
    }
    let stats = migrate(&sources, &mut targets, &history, &next)?;
    history.push(next);
    for (target, path) in targets.iter().zip(&paths[old..]) {
        check_actions(&actions, target, old / 3, &history)?;
        sync_target(Path::new(path))?;
    }
    drop(history);
    members.publish(root, &base)?;
    println!(
        "generation={} scanned_entries={} moved_objects={} logical_bytes={} copies=3",
        members.generation, stats.scanned, stats.copied, stats.bytes
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};

    #[test]
    fn large_and_grouped_migration_survives_a_partial_destination_failure() {
        let dirs: Vec<_> = (0..8).map(|_| Dir::new()).collect();
        let open = |i: usize, capacity| Store::open(&dirs[i].0, capacity, 1024, 4096).unwrap();
        let history = [Placement::initial(1).unwrap()];
        let next = history[0].append(256).unwrap();
        let mut source = open(0, 16 << 20);
        let mut inputs = Vec::new();
        for i in 0u32..200 {
            let data = i.to_le_bytes().to_vec();
            let key = Sha256::digest(&data).into();
            if next.route(&key) == 1 {
                inputs.push((key, data));
            }
        }
        assert!(inputs.len() > 128);
        let data = vec![42; (3 << 20) + 1];
        let key = Sha256::digest(&data).into();
        assert_eq!(next.route(&key), 1);
        let parts: Vec<_> = inputs.iter().map(|(k, v)| (*k, v.as_slice())).collect();
        for item in source.put_batch(&parts).unwrap() {
            item.unwrap();
        }
        source.put(key, &data).unwrap();
        let sources = [source];
        let mut failed = [open(1, 16 << 20), open(2, 1), open(3, 16 << 20)];
        assert!(migrate(&sources, &mut failed, &history, &next).is_err());
        assert!(failed[0].inventory().unwrap().summary().objects > 0);
        let mut fresh = [open(4, 16 << 20), open(5, 16 << 20), open(6, 16 << 20)];
        let result = migrate(&sources, &mut fresh, &history, &next).unwrap();
        assert_eq!(result.copied, inputs.len() as u64 + 1);
        assert_eq!(result.bytes, (inputs.len() * 4 + data.len()) as u64);
        for store in sources.iter().chain(&fresh) {
            assert_eq!(
                store.get(key, data.len() as u64).unwrap().as_ref(),
                Some(&data)
            );
        }
    }
}
