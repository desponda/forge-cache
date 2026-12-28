//! Immutable, independently ordered CAS and action rosters.
use super::Result;
use rustix::fs::{AtFlags, FileType, Mode, OFlags, fstat, linkat, open, openat, statat, unlinkat};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::File,
    io::{Read, Write},
    path::Path,
};

const MAGIC: &str = "forge-disposable-layout-v1";
const LARGE_MAGIC: &str = "forge-disposable-large-layout-v1";
const TURNOVER_MAGIC: &str = "forge-disposable-turnover-layout-v1";
const CYCLE_MAGIC: &str = "forge-disposable-cycle-layout-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum Profile {
    Standard,
    Large,
    Turnover,
    Cycle,
}
const MAX_BYTES: usize = 2 << 10;
type Member = (u16, [u8; 32]);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Layout {
    pub(super) digest: [u8; 32],
    pub(super) profile: Profile,
    pub(super) blobs: Vec<Member>,
    pub(super) actions: Vec<Member>,
}

impl Layout {
    pub(super) fn create(file: &Path, blobs: &str, actions: &str) -> Result<()> {
        Self::create_with_magic(file, MAGIC, blobs, actions)
    }

    pub(super) fn create_large(file: &Path, blobs: &str, actions: &str) -> Result<()> {
        Self::create_with_magic(file, LARGE_MAGIC, blobs, actions)
    }

    pub(super) fn create_turnover(file: &Path, blobs: &str, actions: &str) -> Result<()> {
        Self::create_with_magic(file, TURNOVER_MAGIC, blobs, actions)
    }

    pub(super) fn create_cycle(file: &Path, blobs: &str, actions: &str) -> Result<()> {
        Self::create_with_magic(file, CYCLE_MAGIC, blobs, actions)
    }

    fn create_with_magic(file: &Path, magic: &str, blobs: &str, actions: &str) -> Result<()> {
        members(blobs, actions)?;
        let bytes = encode(magic, blobs, actions);
        let (directory, name) = directory(file)?;
        // Never mint a store marker or a maintenance scratch file. A new
        // layout has its own namespace, even when the target is absent.
        // Existing maps can still be loaded regardless of their filename.
        if name != "layout" && file.extension() != Some(OsStr::new("layout")) {
            return Err(
                "choose layout or a filename ending in .layout for a disposable layout".into(),
            );
        }
        match statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(rustix::io::Errno::NOENT) => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err("disposable layout path already exists".into()),
        }
        // Staging is exclusive as well. A stale stage belongs to an earlier
        // attempt, so refuse it instead of pretending we can recover its intent.
        let stage = staging_name(name);
        let mut output = File::from(openat(
            &directory,
            stage.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        let publish = (|| -> Result<()> {
            output.write_all(bytes.as_bytes())?;
            output.sync_all()?;
            // Publish the complete file without replacing any existing name,
            // including a destination another creator won after our check.
            linkat(
                &directory,
                stage.as_str(),
                &directory,
                name,
                AtFlags::empty(),
            )?;
            Ok(())
        })();
        let cleanup = unlinkat(&directory, stage.as_str(), AtFlags::empty());
        publish?;
        cleanup?;
        directory.sync_all()?;
        Ok(())
    }

    pub(super) fn load(path: &Path) -> Result<Self> {
        let (directory, name) = directory(path)?;
        let named = statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if !FileType::from_raw_mode(named.st_mode).is_file() {
            return Err("expected a regular disposable layout file".into());
        }
        let file = File::from(openat(
            &directory,
            name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let opened = fstat(&file)?;
        if !FileType::from_raw_mode(opened.st_mode).is_file()
            || (named.st_dev, named.st_ino) != (opened.st_dev, opened.st_ino)
        {
            return Err("disposable layout changed during open".into());
        }
        let mut text = String::new();
        (&file)
            .take(MAX_BYTES as u64 + 1)
            .read_to_string(&mut text)?;
        let layout = decode(&text)?;
        // A publisher can die after linking the file but before syncing
        // its name. Make that complete layout durable before binding to it.
        file.sync_all()?;
        directory.sync_all()?;
        Ok(layout)
    }
}

pub(super) fn members(blobs: &str, actions: &str) -> Result<(Vec<Member>, Vec<Member>)> {
    if blobs.len().saturating_add(actions.len()) > MAX_BYTES {
        return Err("disposable layout exceeds 2 KiB".into());
    }
    let blobs = parse_members(blobs)?;
    let actions = parse_members(actions)?;
    if !matches!(blobs.len(), 1 | 2 | 4 | 8) || !matches!(actions.len(), 2 | 4 | 8) {
        return Err("expected 1, 2, 4 or 8 CAS slots and 2, 4 or 8 action slots".into());
    }
    let mut ports = HashSet::new();
    let mut pins = HashSet::new();
    for &(port, pin) in blobs.iter().chain(&actions) {
        if !ports.insert(port) || !pins.insert(pin) {
            return Err("disposable layout owners must have distinct ports and pins".into());
        }
    }
    Ok((blobs, actions))
}

pub(super) fn parse_members(list: &str) -> Result<Vec<Member>> {
    list.split(',')
        .map(|row| {
            let (raw, pin) = row.split_once('=').ok_or("expected PORT=PIN")?;
            let port = raw.parse::<u16>()?;
            let pin = crate::parse_hash(pin)?;
            if port == 0 || port.to_string() != raw || pin == [0; 32] {
                return Err("expected a canonical nonzero port and member pin".into());
            }
            Ok((port, pin))
        })
        .collect()
}

fn encode(magic: &str, blobs: &str, actions: &str) -> String {
    let body = format!("{magic}\ncas {blobs}\nactions {actions}\n");
    let checksum = Sha256::digest(body.as_bytes());
    format!("{body}sha256 {checksum:x}\n")
}

fn decode(text: &str) -> Result<Layout> {
    if text.len() > MAX_BYTES {
        return Err("disposable layout exceeds 2 KiB".into());
    }
    let mut lines = text.lines();
    let (magic, profile) = match lines.next() {
        Some(MAGIC) => (MAGIC, Profile::Standard),
        Some(LARGE_MAGIC) => (LARGE_MAGIC, Profile::Large),
        Some(CYCLE_MAGIC) => (CYCLE_MAGIC, Profile::Cycle),
        Some(TURNOVER_MAGIC) => (TURNOVER_MAGIC, Profile::Turnover),
        _ => return Err("invalid disposable layout header".into()),
    };
    let blobs = lines
        .next()
        .and_then(|line| line.strip_prefix("cas "))
        .ok_or("missing disposable CAS roster")?;
    let actions = lines
        .next()
        .and_then(|line| line.strip_prefix("actions "))
        .ok_or("missing disposable action roster")?;
    let (blobs_members, action_members) = members(blobs, actions)?;
    if encode(magic, blobs, actions) != text {
        return Err("changed or incomplete disposable layout".into());
    }
    Ok(Layout {
        digest: Sha256::digest(text.as_bytes()).into(),
        profile,
        blobs: blobs_members,
        actions: action_members,
    })
}

fn directory(path: &Path) -> Result<(File, &OsStr)> {
    let name = path
        .file_name()
        .filter(|name| {
            path.as_os_str()
                .as_encoded_bytes()
                .rsplit(|&byte| byte == b'/')
                .next()
                == Some(name.as_encoded_bytes())
        })
        .ok_or("expected a disposable layout file path")?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let file = File::from(open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?);
    Ok((file, name))
}

fn staging_name(name: &OsStr) -> String {
    let key = Sha256::digest(name.as_encoded_bytes());
    format!(".forge-disposable-layout-{key:x}.pending")
}

#[cfg(test)]
mod tests;
