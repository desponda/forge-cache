//! An action shard owns only its prepared member's bound record index.
use super::{Layout, Result};
use crate::Store;
use rustix::{
    fs::{AtFlags, Mode, OFlags, open as open_fd, statat},
    io::Errno,
};
use std::{fs::File, os::unix::fs::MetadataExt, path::Path};

pub(in super::super) fn bind(layout: &Layout, port: u16, dir: &str) -> Result<()> {
    let (mut store, directory) = open_checked(layout, port, dir, true)?;
    let expected = (1, layout.digest);
    let binding = store.placement_receipt()?;
    check_directory(Path::new(dir), &directory)?;
    match binding {
        Some(receipt) if receipt == expected => Ok(()),
        Some(_) => Err("action shard already has a different placement binding".into()),
        None => {
            store.accept_placement(expected.0, expected.1)?;
            check_directory(Path::new(dir), &directory)
        }
    }
}

pub(super) fn open(layout: &Layout, port: u16, dir: &str) -> Result<Store> {
    let (store, directory) = open_checked(layout, port, dir, false)?;
    if store.placement_receipt()? != Some((1, layout.digest)) {
        return Err("action shard requires its exact disposable layout binding".into());
    }
    check_directory(Path::new(dir), &directory)?;
    Ok(store)
}

fn open_checked(
    layout: &Layout,
    port: u16,
    dir: &str,
    require_empty_actions: bool,
) -> Result<(Store, File)> {
    let &(_, pin) = layout
        .actions
        .iter()
        .find(|(member_port, _)| *member_port == port)
        .ok_or("port is not a disposable action shard")?;
    let path = Path::new(dir);
    let directory = File::from(open_fd(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    // Provisioning shares this lock. The Store holds its exclusive segment
    // and index locks through bind, and keeps them for the serving lifetime.
    directory.try_lock()?;
    for name in ["placement.v1", "members.v1"] {
        match statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(Errno::NOENT) => {}
            Err(error) => return Err(error.into()),
            Ok(_) => {
                return Err("action shard directory contains an existing cluster layout".into());
            }
        }
    }

    check_directory(path, &directory)?;
    let store = open_existing(dir, &directory)?;
    check_directory(path, &directory)?;
    if store.member_id()? != Some(pin) {
        return Err("action shard requires the configured prepared member identity".into());
    }
    let summary = store.inventory_summary()?;
    if summary.objects != 0
        || summary.chunks != 0
        || summary.cas_parts != 0
        || summary.committed_end != 0
        || summary.tail_bytes != 0
        || !summary.segment_writable
    {
        return Err("action shard requires an empty writable payload segment".into());
    }
    if require_empty_actions && (summary.actions != 0 || summary.action_bytes != 0) {
        return Err("disposable-bind requires a store without action records".into());
    }
    let replacement = store.replacement_state()?;
    if replacement.active.is_some()
        || replacement.last.is_some()
        || !store.pending_repairs(None)?.is_empty()
    {
        return Err("action shard cannot contain mirror replacement or repair state".into());
    }
    Ok((store, directory))
}

fn check_directory(path: &Path, directory: &File) -> Result<()> {
    let named = path.symlink_metadata()?;
    let opened = directory.metadata()?;
    if !named.is_dir() || (named.dev(), named.ino()) != (opened.dev(), opened.ino()) {
        return Err("disposable action shard directory changed".into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn open_existing(dir: &str, directory: &File) -> Result<Store> {
    use forge_service::store::{STANDARD_INDEX_FILE, STORE_SEGMENT_FILE};
    use rustix::fs::openat;

    let pin = |name| -> Result<File> {
        let file = File::from(openat(
            directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err("expected an unaliased regular action shard store file".into());
        }
        Ok(file)
    };
    let files = [pin(STORE_SEGMENT_FILE)?, pin(STANDARD_INDEX_FILE)?];
    Ok(Store::open_pinned(
        Path::new(dir),
        crate::limit("FORGE_MAX_BYTES", 1 << 30)?,
        crate::limit("FORGE_MAX_OBJECTS", 65536)?,
        crate::limit("FORGE_MAX_PARTS", 262144)?,
        files,
    )?)
}

#[cfg(not(target_os = "linux"))]
fn open_existing(dir: &str, _directory: &File) -> Result<Store> {
    crate::open_local_store_mode(dir, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use forge_service::store::STORE_SEGMENT_FILE;
    use sha2::{Digest, Sha256};
    use std::{fs, io::Write};

    const PORT: u16 = 19201;

    fn layout(pin: [u8; 32]) -> Layout {
        Layout {
            digest: [7; 32],
            profile: crate::frontend::cluster::disposable::layout::Profile::Standard,
            blobs: vec![(19101, [5; 32])],
            actions: vec![(PORT, pin), (19202, [6; 32])],
        }
    }

    fn prepare(dir: &Dir) -> (Store, Layout) {
        let mut store = Store::open(&dir.0, 1024, 16, 16).unwrap();
        let layout = layout(store.ensure_member_id().unwrap());
        (store, layout)
    }

    #[test]
    fn binds_only_the_prepared_slot_and_reopens_existing_action_rows() {
        let dir = Dir::new();
        let path = dir.0.to_str().unwrap();
        let (store, mut layout) = prepare(&dir);
        assert!(
            bind(&layout, PORT, path).is_err(),
            "accepted an active store"
        );
        drop(store);

        assert!(open(&layout, PORT, path).is_err());
        assert!(bind(&layout, 19101, path).is_err(), "accepted a CAS port");
        assert!(
            bind(&layout, 19202, path).is_err(),
            "accepted another shard's pin"
        );
        assert_eq!(
            open_existing_for_test(&dir).placement_receipt().unwrap(),
            None
        );
        bind(&layout, PORT, path).unwrap();
        bind(&layout, PORT, path).unwrap();
        assert!(open(&layout, 19202, path).is_err());
        assert!(crate::open_owner_store(path, true, crate::OwnerProfile::Standard, None).is_err());

        layout.digest = [8; 32];
        assert!(open(&layout, PORT, path).is_err());
        assert!(bind(&layout, PORT, path).is_err());
        layout.digest = [7; 32];

        let mut store = open(&layout, PORT, path).unwrap();
        let key = Sha256::digest(b"action").into();
        store.put_action(key, 6, b"").unwrap();
        drop(store);
        assert!(
            bind(&layout, PORT, path).is_err(),
            "accepted action data on bind"
        );
        let store = open(&layout, PORT, path).unwrap();
        assert_eq!(store.placement_receipt().unwrap(), Some((1, [7; 32])));
        assert_eq!(store.get_action(key, 6).unwrap(), Some(Vec::new()));
    }

    #[test]
    fn bind_preserves_missing_files_and_an_unpublished_tail() {
        let dir = Dir::new();
        let path = dir.0.to_str().unwrap();
        let layout = layout([4; 32]);
        assert!(bind(&layout, PORT, path).is_err());
        assert!(open(&layout, PORT, path).is_err());
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);

        let (store, layout) = prepare(&dir);
        drop(store);
        let segment = dir.0.join(STORE_SEGMENT_FILE);
        let tail = b"unpublished bytes";
        fs::OpenOptions::new()
            .append(true)
            .open(&segment)
            .unwrap()
            .write_all(tail)
            .unwrap();
        assert!(bind(&layout, PORT, path).is_err());
        assert_eq!(fs::read(segment).unwrap(), tail);
        assert_eq!(
            open_existing_for_test(&dir).placement_receipt().unwrap(),
            None
        );
    }

    #[test]
    fn rejects_cas_and_repair_rows_on_an_otherwise_bound_shard() {
        let dir = Dir::new();
        let path = dir.0.to_str().unwrap();
        let (mut store, layout) = prepare(&dir);
        let data = b"unrelated CAS payload";
        let key = Sha256::digest(data).into();
        store.queue_repairs(&[(key, data.len() as u64)]).unwrap();
        drop(store);
        assert!(bind(&layout, PORT, path).is_err());
        let mut store = open_existing_for_test(&dir);
        assert_eq!(store.placement_receipt().unwrap(), None);
        assert_eq!(
            store.pending_repairs(None).unwrap(),
            [(key, data.len() as u64)]
        );
        // An exact receipt must not hide unrelated storage state on reopen.
        store.accept_placement(1, layout.digest).unwrap();
        drop(store);
        assert!(open(&layout, PORT, path).is_err());

        let mut store = open_existing_for_test(&dir);
        store.complete_repair(key, data.len() as u64).unwrap();
        store.put(key, data).unwrap();
        drop(store);
        assert!(bind(&layout, PORT, path).is_err());
        assert!(open(&layout, PORT, path).is_err());
        let store = open_existing_for_test(&dir);
        assert_eq!(
            store.get(key, data.len() as u64).unwrap().as_deref(),
            Some(data.as_slice())
        );
    }

    fn open_existing_for_test(dir: &Dir) -> Store {
        Store::open_existing(&dir.0, 1024, 16, 16).unwrap()
    }
}
