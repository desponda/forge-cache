//! Offline recovery from the union of two individually verified mirrors.
use super::{
    Placement,
    members::{Members, lock},
    read_layout,
};
use crate::{Store, actions::stored_dependencies, existing_store, open_local_store};
use forge_service::store::inventory::{Entry, Kind};
use std::{
    collections::HashSet,
    error::Error,
    fmt,
    fs::{self, File},
    io::{self, Write},
    path::Path,
};
type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Dependency = ([u8; 32], u64);
const VERIFIED_DEPENDENCY_LIMIT: usize = 4096;

pub(super) fn scan(store: &Store, mut visit: impl FnMut(Entry) -> Result<()>) -> Result<()> {
    let mut snapshot = store.inventory()?;
    loop {
        let page = snapshot.page(32)?;
        for entry in page.entries {
            visit(entry)?;
        }
        if !page.more {
            return Ok(());
        }
    }
}

fn copy(source: &Store, target: &mut Store, group: usize, history: &[Placement]) -> Result<u64> {
    let current = history.last().ok_or("missing placement")?;
    let mut copied = 0;
    scan(source, |entry| {
        if entry.kind != Kind::Cas || !history.iter().any(|p| p.route(&entry.digest) == group) {
            return Err("unexpected entry on dedicated shard".into());
        }
        // Growth retains old copies until explicit reclamation.
        if current.route(&entry.digest) != group {
            return Ok(());
        }
        let data = source
            .get(entry.digest, entry.size)?
            .ok_or("missing source object")?;
        if !target.verify(entry.digest, entry.size)? {
            target.put(entry.digest, &data)?;
            copied += 1;
        }
        Ok(())
    })?;
    Ok(copied)
}

fn scan_action_dependencies(
    actions: &Store,
    group: usize,
    current: &Placement,
    mut verify: impl FnMut(Dependency) -> Result<()>,
) -> Result<()> {
    scan(actions, |entry| {
        if entry.kind != Kind::Action {
            return Err("unexpected CAS in action directory".into());
        }
        let bytes = actions
            .get_action(entry.digest, entry.size)?
            .ok_or("missing action")?;
        for dependency in stored_dependencies(&bytes)? {
            if current.route(&dependency.0) == group {
                verify(dependency)?;
            }
        }
        Ok(())
    })
}

fn verify_action_dependency(target: &Store, (key, size): Dependency) -> Result<()> {
    if !target.verify(key, size)? {
        return Err("missing action dependency on rebuilt shard".into());
    }
    Ok(())
}

fn check_actions(
    actions: &Store,
    target: &Store,
    group: usize,
    history: &[Placement],
) -> Result<()> {
    let current = history.last().ok_or("missing placement")?;
    scan_action_dependencies(actions, group, current, |dependency| {
        verify_action_dependency(target, dependency)
    })
}

fn memoize_verified(
    mut verify: impl FnMut(Dependency) -> Result<()>,
) -> impl FnMut(Dependency) -> Result<()> {
    let mut verified = HashSet::with_capacity(VERIFIED_DEPENDENCY_LIMIT);
    move |dependency| {
        if !verified.contains(&dependency) {
            verify(dependency)?;
            if verified.len() < VERIFIED_DEPENDENCY_LIMIT {
                verified.insert(dependency);
            }
        }
        Ok(())
    }
}

/// A complete scan of these exact offline stores. The immutable borrow
/// prevents writes between payload verification and dependency lookups.
pub(super) struct VerifiedGrowth<'a>(&'a [Store; 3]);

impl<'a> VerifiedGrowth<'a> {
    pub(super) fn scan(
        targets: &'a [Store],
        mut inspect: impl FnMut(usize, Entry) -> Result<()>,
    ) -> Result<Self> {
        let targets =
            <&[Store; 3]>::try_from(targets).map_err(|_| "expected three growth targets")?;
        for (slot, target) in targets.iter().enumerate() {
            scan(target, |entry| {
                if entry.kind != Kind::Cas || !target.verify(entry.digest, entry.size)? {
                    return Err("migration verification failed".into());
                }
                inspect(slot, entry)
            })?;
        }
        Ok(Self(targets))
    }

    pub(super) fn check_actions(
        &self,
        actions: &Store,
        group: usize,
        next: &Placement,
    ) -> Result<()> {
        // Every stored payload was checked above. Exact membership still
        // matters for absent keys, wrong lengths and the implicit empty blob.
        check_growth_actions_with(actions, self.0, group, next, |store, (key, size)| {
            if !store.contains(key, size)? {
                return Err("missing action dependency on rebuilt shard".into());
            }
            Ok(())
        })
    }
}

fn check_growth_actions_with(
    actions: &Store,
    targets: &[Store; 3],
    group: usize,
    next: &Placement,
    mut verify: impl FnMut(&Store, Dependency) -> Result<()>,
) -> Result<()> {
    // Offline ownership keeps the actions and targets stable for this scan.
    // Remember a dependency only after all three stores confirm its exact size.
    scan_action_dependencies(
        actions,
        group,
        next,
        memoize_verified(|dependency| {
            for target in targets {
                verify(target, dependency)?;
            }
            Ok(())
        }),
    )
}

pub(super) fn open_actions(dir: &str) -> Result<Store> {
    let root = Path::new(dir);
    if !root.join("index.v1.redb").is_file() || !root.join("payload.v1.seg").is_file() {
        return Err("missing action store".into());
    }
    open_local_store(dir)
}

pub(super) fn sync_target(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    File::open(
        path.canonicalize()?
            .parent()
            .ok_or("expected a parent directory")?,
    )?
    .sync_all()?;
    Ok(())
}

pub(super) fn write_report(report: fmt::Arguments<'_>) -> io::Result<()> {
    let mut output = io::stdout().lock();
    output.write_fmt(report)?;
    output.flush()
}

pub(super) fn write_committed_report(
    operation: &str,
    generation: u64,
    report: fmt::Arguments<'_>,
) -> Result<()> {
    write_report(report).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "{operation} committed generation {generation}. Could not write the report ({error}). Run inspect-cluster on the action directory before restarting or retrying."
            ),
        )
    })?;
    Ok(())
}

pub(crate) fn rebuild(dir: &str, port: u16, sources: [&str; 2], dest: &str) -> Result<()> {
    // Publication and all directory locks are finished before stdout opens.
    let (generation, copied) = run_rebuild(dir, port, sources, dest)?;
    write_committed_report(
        "rebuild",
        generation,
        format_args!("generation={generation} rebuilt={copied}\n"),
    )
}

fn run_rebuild(dir: &str, port: u16, sources: [&str; 2], dest: &str) -> Result<(u64, u64)> {
    let root = Path::new(dir);
    let _guard = lock(root, false)?;
    let base = read_layout(dir)?;
    let mut members = Members::load(root, &base)?;
    let ports = members.ports(&base)?;
    let history = members.placements(&base)?;
    let slot = ports
        .iter()
        .flatten()
        .position(|&p| p == port)
        .ok_or("unknown member port")?;
    let group = slot / 3;
    let mut actions = open_actions(dir)?;
    members.accept(&base, &mut actions)?;
    let stores = [existing_store(sources[0])?, existing_store(sources[1])?];
    let mut expected: Vec<_> = (group * 3..group * 3 + 3)
        .filter(|&i| i != slot)
        .map(|i| members.ids[i])
        .collect();
    for store in &stores {
        let id = store.member_id()?.ok_or("unassigned source")?;
        let i = expected
            .iter()
            .position(|&v| v == id)
            .ok_or("unexpected source member")?;
        expected.swap_remove(i);
    }
    let path = Path::new(dest);
    if !path.symlink_metadata()?.is_dir() || fs::read_dir(path)?.next().is_some() {
        return Err("expected an empty replacement directory".into());
    }
    let mut target = crate::open_store(dest)?;
    let id = target.ensure_member_id()?;
    if members.ids.contains(&id) {
        return Err("duplicate replacement identity".into());
    }
    let mut copied = 0;
    for source in &stores {
        copied += copy(source, &mut target, group, &history)?;
    }
    let mut checked = 0;
    scan(&target, |entry| {
        if entry.kind != Kind::Cas || !target.verify(entry.digest, entry.size)? {
            return Err("replacement verification failed".into());
        }
        checked += 1;
        Ok(())
    })?;
    if checked != copied {
        return Err("replacement count mismatch".into());
    }
    check_actions(&actions, &target, group, &history)?;
    sync_target(path)?;
    members.ids[slot] = id;
    members.generation = members
        .generation
        .checked_add(1)
        .ok_or("generation exhausted")?;
    drop(history);
    members.publish(root, &base)?;
    members.accept(&base, &mut actions)?;
    Ok((members.generation, copied))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{api, cas_dir::Dir};
    use prost::Message;
    use sha2::{Digest, Sha256};
    use std::cell::Cell;

    fn action(moved: Dependency, retained: Dependency) -> Vec<u8> {
        let digest = |(key, size): Dependency| api::Digest {
            hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
            size_bytes: size as i64,
        };
        api::ActionResult {
            stdout_digest: Some(digest(moved)),
            stderr_digest: Some(digest(retained)),
            ..Default::default()
        }
        .encode_to_vec()
    }

    #[test]
    fn growth_checks_shared_dependencies_once_per_target_and_rejects_stale_results() {
        let dirs = [Dir::new(), Dir::new(), Dir::new(), Dir::new()];
        let [mut actions, a, b, c] = dirs
            .each_ref()
            .map(|dir| Store::open(&dir.0, 64 << 10, 64, 64).unwrap());
        let mut targets = [a, b, c];
        let next = Placement::initial(1).unwrap().append(2).unwrap();
        let blob = |group| {
            (0u32..)
                .find_map(|number| {
                    let bytes = number.to_le_bytes();
                    let key = Sha256::digest(bytes).into();
                    (next.route(&key) == group).then_some(((key, bytes.len() as u64), bytes))
                })
                .unwrap()
        };
        let (moved, bytes) = blob(1);
        let (retained, _) = blob(0);
        let encoded = action(moved, retained);
        for number in 0..33 {
            actions.put_action([number; 32], 1, &encoded).unwrap();
        }
        for target in &mut targets {
            target.put(moved.0, &bytes).unwrap();
        }
        let check_growth_actions = |actions: &Store, targets: &[Store], group, next: &Placement| {
            VerifiedGrowth::scan(targets, |_, _| Ok(()))?.check_actions(actions, group, next)
        };
        assert!(check_growth_actions(&actions, &targets[..2], 1, &next).is_err());

        let mut reads = [0; 3];
        check_growth_actions_with(&actions, &targets, 1, &next, |target, dependency| {
            assert_eq!(dependency, moved);
            let slot = targets
                .iter()
                .position(|t| std::ptr::eq(t, target))
                .unwrap();
            reads[slot] += 1;
            verify_action_dependency(target, dependency)
        })
        .unwrap();
        assert_eq!(reads, [1; 3]);

        // A success in a previous scan cannot satisfy a missing replica.
        for missing in 0..3 {
            let empty = Dir::new();
            let healthy = std::mem::replace(
                &mut targets[missing],
                Store::open(&empty.0, 64 << 10, 64, 64).unwrap(),
            );
            assert_eq!(
                check_growth_actions(&actions, &targets, 1, &next)
                    .unwrap_err()
                    .to_string(),
                "missing action dependency on rebuilt shard",
            );
            targets[missing] = healthy;
        }

        // This last action is on a later inventory page. A digest-only memo
        // would wrongly accept its different size after the earlier successes.
        let wrong = (moved.0, moved.1 + 1);
        actions
            .put_action([255; 32], 1, &action(wrong, retained))
            .unwrap();
        assert_eq!(
            check_growth_actions(&actions, &targets, 1, &next)
                .unwrap_err()
                .to_string(),
            "missing action dependency on rebuilt shard",
        );

        actions.put_action([255; 32], 1, &encoded).unwrap();
        drop(targets);
        let path = dirs[3].0.join("payload.v1.seg");
        let mut corrupt = fs::read(&path).unwrap();
        corrupt[0] ^= 1;
        fs::write(&path, corrupt).unwrap();
        let targets: [Store; 3] =
            std::array::from_fn(|slot| Store::open(&dirs[slot + 1].0, 64 << 10, 64, 64).unwrap());
        let error = check_growth_actions(&actions, &targets, 1, &next).unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().map(io::Error::kind),
            Some(io::ErrorKind::InvalidData),
        );
    }

    #[test]
    fn memo_stops_growing_and_rechecks_uncached_dependencies() {
        const LIMIT: usize = 4096;
        let calls = Cell::new(0);
        let mut verify = memoize_verified(|_| {
            calls.set(calls.get() + 1);
            Ok(())
        });
        let dependency = |i: usize| {
            let mut key = [0; 32];
            key[..8].copy_from_slice(&(i as u64).to_le_bytes());
            (key, 1)
        };
        for i in 0..LIMIT {
            verify(dependency(i)).unwrap();
        }
        verify(dependency(0)).unwrap();
        verify(dependency(LIMIT - 1)).unwrap();
        assert_eq!(calls.get(), LIMIT);
        for _ in 0..2 {
            verify(dependency(LIMIT)).unwrap();
        }
        assert_eq!(calls.get(), LIMIT + 2);
    }

    #[test]
    fn failed_verification_never_enters_the_memo() {
        let calls = Cell::new(0);
        let mut verify = memoize_verified(|_| {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                return Err("last replica unavailable".into());
            }
            Ok(())
        });
        let dependency = ([7; 32], 17);
        assert!(verify(dependency).is_err());
        verify(dependency).unwrap();
        verify(dependency).unwrap();
        assert_eq!(calls.get(), 2);
    }

    #[test]
    fn refuses_insufficient_capacity_foreign_shards_and_corrupt_sources() {
        let dirs = [Dir::new(), Dir::new(), Dir::new()];
        let mut src = Store::open(&dirs[0].0, 4096, 64, 64).unwrap();
        let mut small = Store::open(&dirs[1].0, 1, 1, 1).unwrap();
        let mut dst = Store::open(&dirs[2].0, 4096, 64, 64).unwrap();
        for i in 1..=33 {
            let blob = [i; 3];
            src.put(Sha256::digest(blob).into(), &blob).unwrap();
        }
        let one = [Placement::initial(1).unwrap()];
        assert!(copy(&src, &mut small, 0, &one).is_err());
        assert!(copy(&src, &mut dst, 0, &[Placement::initial(2).unwrap()]).is_err());
        let existing = dst.inventory().unwrap().summary().objects;
        assert_eq!(copy(&src, &mut dst, 0, &one).unwrap(), 33 - existing);
        assert_eq!(copy(&src, &mut dst, 0, &one).unwrap(), 0);
        drop(src);
        let path = dirs[0].0.join("payload.v1.seg");
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
        let src = Store::open(&dirs[0].0, 4096, 64, 64).unwrap();
        assert!(copy(&src, &mut dst, 0, &one).is_err());
    }
}
