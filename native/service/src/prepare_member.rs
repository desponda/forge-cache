//! Offline provisioning for a fresh standard replacement owner.

use crate::{OwnerProfile, Store, open_owner_store};
use rustix::{
    fs::{Mode, OFlags, open, openat},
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

pub(super) fn run(path: &str) -> Result<()> {
    if std::env::vars_os().any(|(name, _)| name.as_encoded_bytes().starts_with(b"FORGE_")) {
        return Err("prepare-member requires all FORGE_ settings to be unset".into());
    }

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

fn fd_path(file: &File) -> String {
    format!("/proc/self/fd/{}", file.as_raw_fd())
}

fn pin_file(directory: &File, name: &str, uid: u32) -> Result<File> {
    let file = File::from(openat(
        directory,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 || metadata.uid() != uid {
        return Err("prepare-member requires private regular store files".into());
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
