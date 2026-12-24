//! Offline recovery from the union of two individually verified mirrors.
use super::{
    members::{Members, lock},
    read_layout, shard_for,
};
use crate::{Store, actions::stored_dependencies, existing_store, open_local_store};
use forge_service::store::inventory::{Entry, Kind};
use std::{
    error::Error,
    fs::{self, File},
    path::Path,
};
type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn scan(store: &Store, mut visit: impl FnMut(Entry) -> Result<()>) -> Result<()> {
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

fn copy(source: &Store, target: &mut Store, group: usize, count: usize) -> Result<u64> {
    let mut copied = 0;
    scan(source, |entry| {
        if entry.kind != Kind::Cas || shard_for(&entry.digest, count) != group {
            return Err("unexpected entry on dedicated shard".into());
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

fn check_actions(actions: &Store, target: &Store, group: usize, count: usize) -> Result<()> {
    scan(actions, |entry| {
        if entry.kind != Kind::Action {
            return Err("unexpected CAS in action directory".into());
        }
        let bytes = actions
            .get_action(entry.digest, entry.size)?
            .ok_or("missing action")?;
        for (key, size) in stored_dependencies(&bytes)? {
            if shard_for(&key, count) == group && target.get(key, size)?.is_none() {
                return Err("missing action dependency on rebuilt shard".into());
            }
        }
        Ok(())
    })
}

pub(crate) fn rebuild(dir: &str, port: u16, sources: [&str; 2], dest: &str) -> Result<()> {
    let root = Path::new(dir);
    let _guard = lock(root, false)?;
    let ports = read_layout(dir)?;
    let mut members = Members::load(root, &ports)?;
    let slot = ports
        .iter()
        .flatten()
        .position(|&p| p == port)
        .ok_or("unknown member port")?;
    let group = slot / 3;
    if !root.join("index.v1.redb").is_file() || !root.join("payload.v1.seg").is_file() {
        return Err("missing action store".into());
    }
    let actions = open_local_store(dir)?;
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
        copied += copy(source, &mut target, group, ports.len())?;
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
    check_actions(&actions, &target, group, ports.len())?;
    File::open(path)?.sync_all()?;
    File::open(
        path.canonicalize()?
            .parent()
            .ok_or("expected a parent directory")?,
    )?
    .sync_all()?;
    members.ids[slot] = id;
    members.generation = members
        .generation
        .checked_add(1)
        .ok_or("generation exhausted")?;
    members.publish(root, &ports)?;
    println!("generation={} rebuilt={copied}", members.generation);
    Ok(())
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
        assert!(copy(&src, &mut small, 0, 1).is_err());
        assert!(copy(&src, &mut dst, 0, 2).is_err());
        let existing = dst.inventory().unwrap().summary().objects;
        assert_eq!(copy(&src, &mut dst, 0, 1).unwrap(), 33 - existing);
        assert_eq!(copy(&src, &mut dst, 0, 1).unwrap(), 0);
        drop(src);
        let path = dirs[0].0.join("payload.v1.seg");
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
        let src = Store::open(&dirs[0].0, 4096, 64, 64).unwrap();
        assert!(copy(&src, &mut dst, 0, 1).is_err());
    }
}
