//! Offline provisioning for dedicated owner volumes.

use crate::{OwnerProfile, Store, open_owner_store};
use forge_service::store::{DISPOSABLE_INDEX_FILE, LARGE_INDEX_FILE};
use rustix::{
    fs::{AtFlags, Mode, OFlags, RenameFlags, mkdirat, open, openat, renameat_with, unlinkat},
    process::geteuid,
};
use sha2::{Sha256, digest::Output};
use std::{
    fs::{self, File},
    io::{self, Write},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::Path,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PAYLOAD: &str = "payload.v1.seg";
const INDEX: &str = "index.v1.redb";
const LARGE_STAGE: &str = ".prepare-large-member";

pub(super) fn run(path: &str) -> Result<()> {
    let (directory, metadata) = open_directory(path)?;
    let uid = metadata.uid();
    // Keep file operations rooted in the opened directory even if a pathname
    // moves during the command. The standard Store still takes the segment lock.
    let pinned = fd_path(&directory);
    let mut files = [false; 2];
    for entry in fs::read_dir(&pinned)? {
        match entry?.file_name().to_str() {
            Some(PAYLOAD) => files[0] = true,
            Some(INDEX) => files[1] = true,
            _ => {
                return Err(
                    "prepare-member requires an empty directory or its standard store pair".into(),
                );
            }
        }
    }
    let mut store = match files {
        [false, false] => open_owner_store(&pinned, false, OwnerProfile::Standard, None)?,
        [true, true] => {
            let segment = pin_file(&directory, PAYLOAD, uid)?;
            let index = pin_file(&directory, INDEX, uid)?;
            // Refuse an active writer and an unpublished segment tail before
            // opening redb. A retry also refuses indexes needing redb repair.
            segment.try_lock()?;
            if segment.metadata()?.len() != 0 {
                return Err("prepare-member requires an empty payload segment".into());
            }
            let mut builder = redb::Database::builder();
            builder
                .set_cache_size(16 << 20)
                .set_repair_callback(redb::RepairSession::abort);
            drop(builder.open(fd_path(&index))?);
            segment.unlock()?;
            open_owner_store(
                &pinned,
                true,
                OwnerProfile::Standard,
                Some([segment, index]),
            )?
        }
        _ => return Err("prepare-member refuses an incomplete standard store pair".into()),
    };
    require_empty(&store)?;
    let id = if files[0] {
        store
            .member_id()?
            .ok_or("prepare-member requires the existing durable member identity")?
    } else {
        store.ensure_member_id()?
    };

    finish(path, &metadata, store, id)
}

/// Provision a new large volume. Existing stores belong to strict owner
/// startup, even if they are empty. An interrupted provision is left for
/// inspection rather than being adopted or overwritten.
pub(super) fn run_large(path: &str) -> Result<()> {
    provision(path, "--large", LARGE_STAGE, LARGE_INDEX_FILE, |dir| {
        open_owner_store(dir, false, OwnerProfile::Large, None)
    })
}

pub(super) fn run_disposable(path: &str) -> Result<()> {
    provision(
        path,
        "--disposable",
        ".prepare-disposable-member",
        DISPOSABLE_INDEX_FILE,
        |dir| {
            Ok(Store::open_disposable(
                Path::new(dir),
                1 << 30,
                65536,
                262144,
                false,
            )?)
        },
    )
}

fn provision(
    path: &str,
    profile: &str,
    staging: &str,
    index: &str,
    create: impl FnOnce(&str) -> Result<Store>,
) -> Result<()> {
    let path = path.trim_end_matches('/');
    if matches!(path.rsplit('/').next(), Some("" | "." | "..")) {
        return Err(format!("prepare-member {profile} requires a named directory leaf").into());
    }
    let (directory, metadata) = open_directory(path)?;
    let pinned = fd_path(&directory);
    if fs::read_dir(&pinned)?.next().transpose()?.is_some() {
        return Err(
            format!("prepare-member {profile} requires an empty dedicated directory").into(),
        );
    }

    if index == LARGE_INDEX_FILE {
        // Check serving prerequisites before creating any files. A final
        // dot allows the pinned procfs directory while rejecting leaf links.
        drop(crate::bytestream::Budget::open_with_floor(
            &Path::new(&pinned).join("."),
            0,
        )?);
    }

    // Create the pair and its identity in a private child. A direct owner
    // may not take this command's directory lock, so CreateOrOpen in the
    // destination could otherwise adopt a concurrently initialized pair.
    mkdirat(&directory, staging, Mode::from_raw_mode(0o700))?;
    let stage = File::from(openat(
        &directory,
        staging,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let mut store = create(&fd_path(&stage))?;
    let id = store.ensure_member_id()?;
    publish_pair(&directory, &stage, staging, index, || {})?;
    finish(path, &metadata, store, id)
}

fn publish_pair(
    directory: &File,
    stage: &File,
    staging: &str,
    index: &str,
    before_index: impl FnOnce(),
) -> io::Result<()> {
    // Publish the shared segment first. Either store opener refuses a
    // partial pair, and neither rename can overwrite a competing writer.
    renameat_with(stage, PAYLOAD, directory, PAYLOAD, RenameFlags::NOREPLACE)?;
    directory.sync_all()?;
    before_index();
    renameat_with(stage, index, directory, index, RenameFlags::NOREPLACE)?;
    unlinkat(directory, staging, AtFlags::REMOVEDIR)?;
    directory.sync_all()
}

fn open_directory(path: &str) -> Result<(File, fs::Metadata)> {
    if std::env::vars_os().any(|(name, _)| name.as_encoded_bytes().starts_with(b"FORGE_")) {
        return Err("prepare-member requires all FORGE_ settings to be unset".into());
    }

    private_directory(Path::new(path))
}

pub(super) fn private_directory(path: &Path) -> Result<(File, fs::Metadata)> {
    let directory = File::from(open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = directory.metadata()?;
    let uid = geteuid().as_raw();
    if metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(
            "prepare-member requires a private directory owned by the effective user".into(),
        );
    }
    directory.try_lock()?;
    Ok((directory, metadata))
}

fn finish(path: &str, metadata: &fs::Metadata, store: Store, id: [u8; 32]) -> Result<()> {
    let named = Path::new(path).symlink_metadata()?;
    if !named.is_dir() || (named.dev(), named.ino()) != (metadata.dev(), metadata.ino()) {
        return Err("prepare-member directory changed during provisioning".into());
    }
    // Release the store before returning a handoff receipt to the caller.
    drop(store);
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{:x}", Output::<Sha256>::from(id))?;
    stdout.flush()?;
    Ok(())
}

pub(super) fn fd_path(file: &File) -> String {
    format!("/proc/self/fd/{}", file.as_raw_fd())
}

pub(super) fn pin_file(directory: &File, name: &str, uid: u32) -> io::Result<File> {
    let file = File::from(openat(
        directory,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 || metadata.uid() != uid {
        return Err(io::Error::other(
            "prepare-member requires private regular store files",
        ));
    }
    Ok(file)
}

fn require_empty(store: &Store) -> Result<()> {
    let usage = store.inventory_summary()?;
    let replacement = store.replacement_state()?;
    if usage.bytes_quota.used != 0
        || usage.objects_quota.used != 0
        || usage.parts_quota.used != 0
        || store.placement_receipt()?.is_some()
        || replacement.active.is_some()
        || replacement.last.is_some()
        || !store.pending_repairs(None)?.is_empty()
    {
        return Err("prepare-member requires an empty standard owner store".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use std::fs::OpenOptions;

    #[test]
    fn large_publish_refuses_a_competing_index_after_syncing_the_segment() {
        let destination = Dir::new();
        let stage_path = destination.0.join(LARGE_STAGE);
        fs::create_dir(&stage_path).unwrap();
        let directory = File::open(&destination.0).unwrap();
        let stage = File::open(&stage_path).unwrap();
        let mut store = Store::open_large(&stage_path, 1 << 20, 16, 64, false).unwrap();
        let member = store.ensure_member_id().unwrap();
        let staged_index = stage_path.join(LARGE_INDEX_FILE);
        let segment_inode = fs::metadata(stage_path.join(PAYLOAD)).unwrap().ino();
        let index_inode = fs::metadata(&staged_index).unwrap().ino();
        let payload = destination.0.join(PAYLOAD);
        let index = destination.0.join(LARGE_INDEX_FILE);
        let competitor_bytes = b"independent competing index";
        let mut competitor_inode = None;

        let error = publish_pair(&directory, &stage, LARGE_STAGE, LARGE_INDEX_FILE, || {
            assert_eq!(fs::metadata(&payload).unwrap().ino(), segment_inode);
            assert!(!index.try_exists().unwrap());
            assert!(!stage_path.join(PAYLOAD).try_exists().unwrap());
            // A different writer claiming the destination need not take the
            // provisioning directory lock. Its existing entry must survive.
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&index)
                .unwrap();
            file.write_all(competitor_bytes).unwrap();
            file.sync_all().unwrap();
            competitor_inode = Some(file.metadata().unwrap().ino());
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        drop(store);
        assert_eq!(Some(fs::metadata(&index).unwrap().ino()), competitor_inode);
        assert_eq!(fs::read(&index).unwrap().as_slice(), competitor_bytes);
        assert_eq!(fs::metadata(&staged_index).unwrap().ino(), index_inode);
        assert_eq!(fs::metadata(&payload).unwrap().ino(), segment_inode);
        assert_eq!(fs::metadata(&payload).unwrap().len(), 0);

        // Preserve the competing file separately to expose the interrupted
        // pair, then verify both open modes refuse to complete it.
        let retained = Dir::new();
        fs::rename(&index, retained.0.join(LARGE_INDEX_FILE)).unwrap();
        for strict in [false, true] {
            assert!(Store::open_large(&destination.0, 1 << 20, 16, 64, strict).is_err());
            assert!(!index.try_exists().unwrap());
        }
        assert!(Store::open_existing(&destination.0, 1 << 20, 16, 64).is_err());
        assert!(!destination.0.join(INDEX).try_exists().unwrap());

        // Read the preserved matching pair on a separate disposable volume.
        // The failed destination itself had no successful handoff.
        let recovered = Dir::new();
        fs::copy(&payload, recovered.0.join(PAYLOAD)).unwrap();
        fs::copy(&staged_index, recovered.0.join(LARGE_INDEX_FILE)).unwrap();
        let store = Store::open_large(&recovered.0, 1 << 20, 16, 64, true).unwrap();
        assert_eq!(store.member_id().unwrap(), Some(member));
        assert_eq!(
            fs::read(retained.0.join(LARGE_INDEX_FILE))
                .unwrap()
                .as_slice(),
            competitor_bytes
        );
    }
}
