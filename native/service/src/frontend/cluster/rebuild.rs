//! Offline recovery from the union of two individually verified mirrors.
use super::{
    Placement,
    members::{Members, lock},
    read_layout,
};
use crate::{Store, actions::stored_dependencies, existing_store, open_local_store};
use forge_service::store::inventory::{Entry, Kind};
use std::{
    error::Error,
    fmt,
    fs::{self, File},
    io::{self, Write},
    path::Path,
};
type Result<T> = std::result::Result<T, Box<dyn Error>>;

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
        if target.get(entry.digest, entry.size)?.is_none() {
            target.put(entry.digest, &data)?;
            copied += 1;
        }
        Ok(())
    })?;
    Ok(copied)
}

pub(super) fn check_actions(
    actions: &Store,
    target: &Store,
    group: usize,
    history: &[Placement],
) -> Result<()> {
    let current = history.last().ok_or("missing placement")?;
    scan(actions, |entry| {
        if entry.kind != Kind::Action {
            return Err("unexpected CAS in action directory".into());
        }
        let bytes = actions
            .get_action(entry.digest, entry.size)?
            .ok_or("missing action")?;
        for (key, size) in stored_dependencies(&bytes)? {
            if current.route(&key) == group && target.get(key, size)?.is_none() {
                return Err("missing action dependency on rebuilt shard".into());
            }
        }
        Ok(())
    })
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
        if entry.kind != Kind::Cas || target.get(entry.digest, entry.size)?.is_none() {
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
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};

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
