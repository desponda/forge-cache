//! Append one three-way shard while the router and owners are stopped.
//! The only publication point is the atomic membership replacement.
use super::{
    Placement, layout,
    members::{Members, lock},
    prefill, read_layout,
    rebuild::{
        VerifiedGrowth, open_actions, scan, sync_target, write_committed_report, write_report,
    },
};
use crate::{Store, existing_store, open_store};
use forge_service::store::inventory::Kind;
use std::{error::Error, fmt::Write as _, fs, path::Path};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub(crate) fn inspect(dir: &str) -> Result<()> {
    let report = inspection_report(dir)?;
    write_report(format_args!("{report}"))?;
    Ok(())
}

fn inspection_report(dir: &str) -> Result<String> {
    let root = Path::new(dir);
    let _guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::load(root, &base)?;
    let current = members
        .placements(&base)?
        .pop()
        .ok_or("missing placement")?;
    let mut report = format!("generation={}\n", members.generation);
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
        writeln!(
            report,
            "group={i} ports={a},{b},{c} weight={weight} buckets={count}"
        )?;
    }
    Ok(report)
}

pub(crate) fn plan(dir: &str, weight: u16) -> Result<()> {
    let report = plan_report(dir, weight)?;
    write_report(format_args!("{report}"))?;
    Ok(())
}

fn plan_report(dir: &str, weight: u16) -> Result<String> {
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
    Ok(format!(
        "generation={} weights={:?} moved_buckets={} total_buckets={} from_groups={:?}\n",
        members.generation,
        next.weights(),
        count.iter().sum::<usize>(),
        next.buckets().len(),
        count
    ))
}

// Flush before a batch reaches either bound. Large objects use the
// single-object path. No page or batch is retained across source stores.
#[derive(Default)]
pub(super) struct Batch {
    items: Vec<([u8; 32], Vec<u8>)>,
    bytes: usize,
}

impl Batch {
    pub(super) fn flush(&mut self, targets: &mut [Store]) -> Result<()> {
        if self.items.is_empty() {
            return Ok(());
        }
        let parts: Vec<_> = self
            .items
            .iter()
            .map(|(key, data)| (*key, data.as_slice()))
            .collect();
        Store::put_replicas(targets, &parts)?;
        self.items.clear();
        self.bytes = 0;
        Ok(())
    }

    pub(super) fn push(
        &mut self,
        targets: &mut [Store],
        key: [u8; 32],
        data: Vec<u8>,
    ) -> Result<()> {
        const MAX: usize = 3 << 20;
        if self.bytes + data.len() > MAX || self.items.len() == 128 {
            self.flush(targets)?;
        }
        if data.len() > MAX {
            Store::put_replicas(targets, &[(key, &data)])?;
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
    caught_up: u64,
    bytes: u64,
}

fn migrate<'a>(
    sources: &[Store],
    targets: &'a mut [Store],
    history: &[Placement],
    next: &Placement,
) -> Result<(Progress, VerifiedGrowth<'a>)> {
    let current = history.last().ok_or("missing placement")?;
    let mut stats = Progress::default();
    let new_group = current.weights().len();
    // The locked, stopped sources cannot change during either pass. Hold one
    // metadata view per member for both union deduplication and the reverse
    // check. Never retain a view of a destination across a batch write.
    let indexes = sources
        .iter()
        .map(Store::presence_index)
        .collect::<std::io::Result<Vec<_>>>()?;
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
            // Count the source union exactly without retaining keys.
            for earlier in &indexes[group * 3..i] {
                if earlier.contains(key, entry.size)? {
                    return Ok(());
                }
            }
            stats.copied += 1;
            stats.bytes += entry.size;
            // A stopped prefill may have written an arbitrary subset.
            // Validate the complete union again using all three indexes.
            if prefill::complete(targets, key, entry.size)? {
                return Ok(());
            }
            let data = source
                .get(key, entry.size)?
                .ok_or("missing migration object")?;
            batch.push(targets, key, data)?;
            stats.caught_up += 1;
            Ok(())
        })?;
        batch.flush(targets)?;
    }
    let mut totals = [(0u64, 0u64); 3];
    let verified = VerifiedGrowth::scan(targets, |slot, entry| {
        if next.route(&entry.digest) != new_group {
            return Err("migration verification failed".into());
        }
        // Completed prefill objects must still be present in the
        // authoritative source union. Count equality alone cannot
        // detect one foreign object replacing a required object.
        let group = current.route(&entry.digest);
        let mut found = false;
        for source in &indexes[group * 3..(group * 3 + 3).min(indexes.len())] {
            if source.contains(entry.digest, entry.size)? {
                found = true;
                break;
            }
        }
        if !found {
            return Err("unrecognized prefill object".into());
        }
        totals[slot].0 += 1;
        totals[slot].1 += entry.size;
        Ok(())
    })?;
    if totals != [(stats.copied, stats.bytes); 3] {
        return Err("migration object count mismatch".into());
    }
    Ok((stats, verified))
}

pub(crate) fn grow(
    dir: &str,
    weight: u16,
    triple: &str,
    paths: &[String],
    seeded: bool,
) -> Result<()> {
    // Publication and all directory locks are finished before stdout opens.
    let (generation, stats) = run_growth(dir, weight, triple, paths, seeded)?;
    write_committed_report(
        if seeded { "finish-growth" } else { "grow" },
        generation,
        format_args!(
            "generation={generation} scanned_entries={} moved_objects={} logical_bytes={} copies=3 caught_up={}\n",
            stats.scanned, stats.copied, stats.bytes, stats.caught_up
        ),
    )
}

fn run_growth(
    dir: &str,
    weight: u16,
    triple: &str,
    paths: &[String],
    seeded: bool,
) -> Result<(u64, Progress)> {
    let root = Path::new(dir);
    let _guard = lock(root, false)?;
    let base = read_layout(dir)?;
    let mut members = Members::load(root, &base)?;
    let ports = layout(&[triple.to_owned()], 0)?[0];
    let stage = if seeded {
        Some(prefill::Stage::new(&members, &base, ports, weight)?)
    } else {
        None
    };
    let history = members.placements(&base)?;
    let next = history.last().ok_or("missing placement")?.append(weight)?;
    let old = members.ids.len();
    if paths.len() != old + 3 {
        return Err("expected all current directories followed by three empty directories".into());
    }
    let mut actions = open_actions(dir)?;
    members.accept(&base, &mut actions)?;
    members.added.push((ports, weight));
    members.generation = members
        .generation
        .checked_add(1)
        .ok_or("generation exhausted")?;
    members.ports(&base)?;
    let mut sources = Vec::new();
    for (path, id) in paths[..old].iter().zip(&members.ids) {
        let source = existing_store(path)?;
        if source.member_id()? != Some(*id) {
            return Err("source order or identity mismatch".into());
        }
        sources.push(source);
    }
    let mut targets = if let Some(stage) = stage {
        let targets = stage.open([&paths[old], &paths[old + 1], &paths[old + 2]], false)?;
        for target in &targets {
            members
                .ids
                .push(target.member_id()?.ok_or("missing stage member")?);
        }
        targets
    } else {
        let mut targets = Vec::new();
        for path in &paths[old..] {
            if !fs::symlink_metadata(path)?.is_dir() || fs::read_dir(path)?.next().is_some() {
                return Err("expected fresh shard directories".into());
            }
            let mut store = open_store(path)?;
            members.ids.push(store.ensure_member_id()?);
            targets.push(store);
        }
        targets
    };
    let (stats, verified) = migrate(&sources, &mut targets, &history, &next)?;
    verified.check_actions(&actions, old / 3, &next)?;
    for path in &paths[old..] {
        sync_target(Path::new(path))?;
    }
    drop((history, next));
    members.publish(root, &base)?;
    members.accept(&base, &mut actions)?;
    Ok((members.generation, stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};

    #[test]
    fn migration_preserves_every_nonempty_replica_subset_across_pages() {
        let dirs: Vec<_> = (0..6).map(|_| Dir::new()).collect();
        let open = |i: usize| Store::open(&dirs[i].0, 1 << 20, 512, 512).unwrap();
        let history = [Placement::initial(1).unwrap()];
        let next = history[0].append(1).unwrap();
        let mut sources = [open(0), open(1), open(2)];
        let mut targets = [open(3), open(4), open(5)];
        let objects = (0u32..)
            .map(|n| {
                let data = n.to_le_bytes();
                (Sha256::digest(data).into(), data)
            })
            .filter(|(key, _)| next.route(key) == 1)
            .take(7 * 24)
            .collect::<Vec<_>>();
        // Each source holds 96 rows. Include source-only rows on the final
        // member, overlapping pairs and complete triples, in digest order.
        for (i, store) in sources.iter_mut().enumerate() {
            let rows: Vec<_> = objects
                .iter()
                .enumerate()
                .filter(|(n, _)| (n % 7 + 1) & (1 << i) != 0)
                .map(|(_, (key, bytes))| (*key, bytes.as_slice()))
                .collect();
            assert_eq!(rows.len(), 96);
            for result in store.put_batch(&rows).unwrap() {
                result.unwrap();
            }
        }
        let (stats, _) = migrate(&sources, &mut targets, &history, &next).unwrap();
        assert_eq!(
            (stats.scanned, stats.copied, stats.caught_up, stats.bytes),
            (288, 168, 168, 672)
        );
        for target in &targets {
            for (key, bytes) in &objects {
                assert_eq!(target.get(*key, 4).unwrap().unwrap(), bytes);
            }
        }
        let (retry, _) = migrate(&sources, &mut targets, &history, &next).unwrap();
        assert_eq!(
            (retry.scanned, retry.copied, retry.caught_up),
            (288, 168, 0)
        );
    }

    #[test]
    fn partial_prefill_is_completed_and_extra_rows_are_rejected() {
        let dirs: Vec<_> = (0..4).map(|_| Dir::new()).collect();
        let open = |i: usize| Store::open(&dirs[i].0, 4096, 16, 16).unwrap();
        let history = [Placement::initial(1).unwrap()];
        let next = history[0].append(1).unwrap();
        let mut sources = [open(0)];
        let mut targets = [open(1), open(2), open(3)];
        let mut entries = (0u32..)
            .map(|n| {
                let data = n.to_le_bytes();
                let key = Sha256::digest(data).into();
                (key, data)
            })
            .filter(|(key, _)| next.route(key) == 1);
        let (key, data) = entries.next().unwrap();
        sources[0].put(key, &data).unwrap();
        targets[0].put(key, &data).unwrap();
        let (pass, _) = migrate(&sources, &mut targets, &history, &next).unwrap();
        assert_eq!((pass.copied, pass.caught_up), (1, 1));
        assert_eq!(
            migrate(&sources, &mut targets, &history, &next)
                .unwrap()
                .0
                .caught_up,
            0
        );
        let (extra, bytes) = entries.next().unwrap();
        for store in &mut targets {
            store.put(extra, &bytes).unwrap();
        }
        assert!(migrate(&sources, &mut targets, &history, &next).is_err());
    }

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
        let (result, _) = migrate(&sources, &mut fresh, &history, &next).unwrap();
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

#[cfg(test)]
mod recovery_tests;
