//! Bounded, stopped-state copy operations for the installed Linux team kit.
//!
//! The versioned digest is SHA-256 over sorted records. Each record is framed
//! by its u64 big-endian payload length, then kind, u32 path length, raw
//! relative path bytes, u32 permission bits and u64 logical file length. File
//! bytes follow file records; directory records have no content. The domain
//! prefix prevents this digest from being confused with another format.

#![cfg(target_os = "linux")]

use rustix::{
    fs::{Mode, OFlags, RenameFlags, mkdirat, open, openat, renameat_with},
    process::geteuid,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::{OsStrExt, OsStringExt},
            fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        },
    },
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const DOMAIN: &[u8] = b"forge-team-copy-v1\0";
const BOOTSTRAP_NAME: &[u8] = b"bootstrap.complete";
const BOOTSTRAP_VALUE: &[u8] = b"forge-team-cache-v1\n";
const CONFIG_NAME: &[u8] = b"quorum.conf";
const EXTRA_CLAIMED: &[u8] = b"extra.claimed";
const EXTRA_COMPLETE: &[u8] = b"extra.complete";
const EXTRA_VALUE: &[u8] = b"forge-team-cache-extra-v1\n";
const REUSE_SUFFIX: &[u8] = b".reuse-gaps";
const REUSE_VALUE: &[u8] = b"forge-team-reuse-gaps-v1\n";
const MAX_ENTRIES: usize = 2048;
const MAX_DEPTH: usize = 8;
const MAX_PATH_BYTES: usize = 512;
const MAX_FILE_BYTES: u64 = 32 * 1024 * 1024 * 1024;
const MAX_TOTAL_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const BUFFER_BYTES: usize = 1024 * 1024;
const SPARSE_ZERO_RUN: usize = 4096;
static STAGE_ID: AtomicU64 = AtomicU64::new(0);

/// Run one operation. `args` begins with the operation name.
pub(crate) fn run(args: &[String]) -> Result<()> {
    let (operation, report) = match args.first().map(String::as_str) {
        Some("capture") if args.len() == 3 => (
            "capture",
            capture(Path::new(&args[1]), Path::new(&args[2]))?,
        ),
        Some("verify") if args.len() == 3 => {
            let expected = parse_digest(&args[2])?;
            ("verify", verify(Path::new(&args[1]), expected)?)
        }
        Some("restore") if args.len() == 4 => {
            let expected = parse_digest(&args[2])?;
            (
                "restore",
                restore(Path::new(&args[1]), expected, Path::new(&args[3]))?,
            )
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: team-copy capture SOURCE NEW_COPY | verify SOURCE EXPECTED | restore SOURCE EXPECTED NEW_ROOT",
            )
            .into());
        }
    };

    let value = report_json(operation, &report);
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &value)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}

fn report_json(operation: &str, report: &Report) -> serde_json::Value {
    json!({
        "schema": "forge-team-copy-v1",
        "operation": operation,
        "sha256": report.sha256,
        "files": report.files,
        "logical_bytes": report.logical_bytes.to_string(),
        "owners": report.owners,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Entry {
    path: Vec<u8>,
    kind: Kind,
    mode: u32,
    len: u64,
    dev: u64,
    ino: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Directory,
    File,
}

#[derive(Clone, Debug)]
struct Snapshot {
    entries: Vec<Entry>,
    files: u64,
    logical_bytes: u64,
    owners: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Report {
    sha256: String,
    files: u64,
    logical_bytes: u64,
    owners: u8,
}

struct Source {
    root: File,
    _bootstrap: File,
    path: PathBuf,
}

fn capture(source: &Path, destination: &Path) -> Result<Report> {
    process(source, None, Some(destination))
}

fn verify(source: &Path, expected: [u8; 32]) -> Result<Report> {
    process(source, Some(expected), None)
}

fn restore(source: &Path, expected: [u8; 32], destination: &Path) -> Result<Report> {
    process(source, Some(expected), Some(destination))
}

fn process(path: &Path, expected: Option<[u8; 32]>, destination: Option<&Path>) -> Result<Report> {
    let source = open_source(path)?;
    let target = destination
        .map(|dest| target_path(dest, &source.path))
        .transpose()?;
    let snapshot = scan(&source.root)?;
    validate_state(&source.root, &snapshot)?;
    let digest = digest_snapshot(&source.root, &snapshot)?;
    if expected.is_some_and(|value| digest != hex(&value)) {
        return Err(invalid("source does not match the trusted expected digest"));
    }
    if let Some(target) = target {
        publish_copy(&source, &snapshot, &target, &digest)?;
    } else if scan(&source.root)?.entries != snapshot.entries {
        return Err(invalid("source tree changed during verification"));
    }
    Ok(report(&snapshot, &digest))
}

fn open_source(path: &Path) -> Result<Source> {
    require_absolute_clean(path)?;
    let named = fs::symlink_metadata(path)?;
    if !named.is_dir() || named.file_type().is_symlink() {
        return Err(invalid("source must be a real directory"));
    }
    let root = File::from(open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = root.metadata()?;
    require_private_owner(&metadata, "source root")?;
    if metadata.mode() & 0o777 != 0o700
        || (metadata.dev(), metadata.ino()) != (named.dev(), named.ino())
    {
        return Err(invalid("source root must be an owned mode-0700 directory"));
    }
    root.try_lock()
        .map_err(|_| invalid("source root is busy"))?;
    let bootstrap = open_file_at(&root, BOOTSTRAP_NAME)?;
    validate_file(&bootstrap.metadata()?)?;
    bootstrap
        .try_lock()
        .map_err(|_| invalid("source bootstrap marker is busy"))?;

    let canonical = fs::canonicalize(path)?;
    let current = fs::symlink_metadata(path)?;
    if !current.is_dir()
        || current.file_type().is_symlink()
        || (current.dev(), current.ino()) != (metadata.dev(), metadata.ino())
    {
        return Err(invalid("source root changed while acquiring its lock"));
    }
    Ok(Source {
        root,
        _bootstrap: bootstrap,
        path: canonical,
    })
}

struct Target {
    parent: File,
    parent_path: PathBuf,
    name: OsString,
    path: PathBuf,
}

fn target_path(path: &Path, source: &Path) -> Result<Target> {
    require_absolute_clean(path)?;
    let name = path
        .file_name()
        .ok_or_else(|| invalid("destination must name a new directory"))?;
    if name == OsStr::new(".") || name == OsStr::new("..") || name.as_bytes().is_empty() {
        return Err(invalid("destination must name a new directory"));
    }
    let parent = path
        .parent()
        .ok_or_else(|| invalid("destination parent is required"))?;
    let parent_path = fs::canonicalize(parent)?;
    let parent_fd = File::from(open(
        &parent_path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = parent_fd.metadata()?;
    require_private_owner(&metadata, "destination parent")?;
    if metadata.mode() & 0o077 != 0 {
        return Err(invalid("destination parent must be private"));
    }
    let destination = parent_path.join(name);
    ensure_absent(&destination)?;
    if destination.starts_with(source) || source.starts_with(&destination) {
        return Err(invalid("source and destination must be disjoint"));
    }
    Ok(Target {
        parent: parent_fd,
        parent_path,
        name: name.to_os_string(),
        path: destination,
    })
}

fn require_absolute_clean(path: &Path) -> Result<()> {
    if !path.is_absolute() {
        return Err(invalid("paths must be absolute"));
    }
    if path
        .components()
        .any(|part| !matches!(part, Component::RootDir | Component::Normal(_)))
    {
        return Err(invalid("paths may not contain dot components"));
    }
    Ok(())
}

fn ensure_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(invalid("destination already exists")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn scan(root: &File) -> Result<Snapshot> {
    let metadata = root.metadata()?;
    let mut entries = Vec::new();
    let mut files = 0u64;
    let mut logical_bytes = 0u64;
    push_entry(
        &mut entries,
        Entry {
            path: Vec::new(),
            kind: Kind::Directory,
            mode: metadata.mode() & 0o7777,
            len: 0,
            dev: metadata.dev(),
            ino: metadata.ino(),
            mtime: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec(),
            ctime: metadata.ctime(),
            ctime_nsec: metadata.ctime_nsec(),
        },
    )?;
    let mut identities = HashSet::new();
    identities.insert((metadata.dev(), metadata.ino()));
    scan_dir(
        root,
        b"",
        0,
        &mut entries,
        &mut files,
        &mut logical_bytes,
        &mut identities,
    )?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let owners = owner_count(&entries)?;
    Ok(Snapshot {
        entries,
        files,
        logical_bytes,
        owners,
    })
}

fn scan_dir(
    dir: &File,
    prefix: &[u8],
    depth: usize,
    entries: &mut Vec<Entry>,
    files: &mut u64,
    logical_bytes: &mut u64,
    identities: &mut HashSet<(u64, u64)>,
) -> Result<()> {
    for item in fs::read_dir(fd_path(dir))? {
        let item = item?;
        let name = item.file_name();
        let name = name.as_bytes();
        if name.is_empty() || name.contains(&b'/') || name == b"." || name == b".." {
            return Err(invalid("invalid filesystem entry name"));
        }
        let mut rel = prefix.to_vec();
        if !rel.is_empty() {
            rel.push(b'/');
        }
        rel.extend_from_slice(name);
        if rel.len() > MAX_PATH_BYTES {
            return Err(invalid("relative path exceeds 512 bytes"));
        }
        let file_type = item.file_type()?;
        if file_type.is_dir() {
            let child = open_dir_at(dir, name)?;
            let metadata = child.metadata()?;
            validate_directory(&metadata)?;
            if !identities.insert((metadata.dev(), metadata.ino())) {
                return Err(invalid("directory alias detected"));
            }
            let next_depth = depth + 1;
            if next_depth > MAX_DEPTH {
                return Err(invalid("directory depth exceeds 8"));
            }
            push_entry(
                entries,
                Entry {
                    path: rel.clone(),
                    kind: Kind::Directory,
                    mode: metadata.mode() & 0o7777,
                    len: 0,
                    dev: metadata.dev(),
                    ino: metadata.ino(),
                    mtime: metadata.mtime(),
                    mtime_nsec: metadata.mtime_nsec(),
                    ctime: metadata.ctime(),
                    ctime_nsec: metadata.ctime_nsec(),
                },
            )?;
            scan_dir(
                &child,
                &rel,
                next_depth,
                entries,
                files,
                logical_bytes,
                identities,
            )?;
        } else if file_type.is_file() {
            let child = open_file_at(dir, name)?;
            let metadata = child.metadata()?;
            validate_file(&metadata)?;
            if !identities.insert((metadata.dev(), metadata.ino())) {
                return Err(invalid("file alias detected"));
            }
            let len = metadata.len();
            if len > MAX_FILE_BYTES {
                return Err(invalid("file exceeds 32 GiB"));
            }
            *logical_bytes = logical_bytes
                .checked_add(len)
                .ok_or_else(|| invalid("logical byte count overflow"))?;
            if *logical_bytes > MAX_TOTAL_BYTES {
                return Err(invalid("tree exceeds 64 GiB logical"));
            }
            *files += 1;
            push_entry(
                entries,
                Entry {
                    path: rel,
                    kind: Kind::File,
                    mode: metadata.mode() & 0o7777,
                    len,
                    dev: metadata.dev(),
                    ino: metadata.ino(),
                    mtime: metadata.mtime(),
                    mtime_nsec: metadata.mtime_nsec(),
                    ctime: metadata.ctime(),
                    ctime_nsec: metadata.ctime_nsec(),
                },
            )?;
        } else {
            return Err(invalid("symlinks and non-regular files are not allowed"));
        }
    }
    Ok(())
}

fn push_entry(entries: &mut Vec<Entry>, entry: Entry) -> Result<()> {
    if entries.len() >= MAX_ENTRIES {
        return Err(invalid("tree exceeds 2048 entries"));
    }
    entries.push(entry);
    Ok(())
}

fn validate_directory(metadata: &fs::Metadata) -> Result<()> {
    require_private_owner(metadata, "directory")?;
    if !metadata.is_dir() || metadata.mode() & 0o7777 != 0o700 {
        return Err(invalid("directories must have mode 0700"));
    }
    Ok(())
}

fn validate_file(metadata: &fs::Metadata) -> Result<()> {
    require_private_owner(metadata, "file")?;
    if !metadata.is_file() || metadata.nlink() != 1 || metadata.mode() & 0o7777 != 0o600 {
        return Err(invalid(
            "files must have mode 0600 and be owned single-link regular files",
        ));
    }
    Ok(())
}

fn require_private_owner(metadata: &fs::Metadata, label: &str) -> Result<()> {
    if metadata.uid() != geteuid().as_raw() || metadata.mode() & 0o7000 != 0 {
        return Err(invalid(format!(
            "{label} must be owned by the effective user with no special mode bits"
        )));
    }
    Ok(())
}

fn owner_count(entries: &[Entry]) -> Result<u8> {
    let get = |path: &[u8]| entries.iter().find(|e| e.path == path);
    let claimed = get(EXTRA_CLAIMED);
    let complete = get(EXTRA_COMPLETE);
    let owners = match (claimed, complete) {
        (None, None) => 3,
        (
            Some(Entry {
                kind: Kind::Directory,
                ..
            }),
            Some(Entry {
                kind: Kind::File, ..
            }),
        ) => 6,
        _ => {
            return Err(invalid(
                "extra.claimed and extra.complete must appear together",
            ));
        }
    };
    for slot in 1..=owners {
        let owner = format!("owner-{slot}").into_bytes();
        if get(&owner).is_none_or(|e| e.kind != Kind::Directory) {
            return Err(invalid("all enrolled owner directories are required"));
        }
    }
    for entry in entries {
        if !entry.path.is_empty() && !entry.path.contains(&b'/') {
            let allowed = entry.path == BOOTSTRAP_NAME
                || entry.path == CONFIG_NAME
                || entry.path == EXTRA_CLAIMED
                || entry.path == EXTRA_COMPLETE
                || (1..=owners).any(|slot| entry.path == format!("owner-{slot}").as_bytes())
                || (1..=3).any(|slot| entry.path == format!("voter-{slot}").as_bytes())
                || (1..=owners).any(|slot| entry.path == reuse_name(slot).as_bytes());
            if !allowed {
                return Err(invalid("unknown top-level entry"));
            }
        }
    }
    for slot in 1..=3 {
        let voter = format!("voter-{slot}");
        if get(voter.as_bytes()).is_none_or(|e| e.kind != Kind::Directory) {
            return Err(invalid("all three voter directories are required"));
        }
    }
    Ok(owners)
}

fn validate_state(root: &File, snapshot: &Snapshot) -> Result<()> {
    let find = |path: &[u8]| snapshot.entries.iter().find(|e| e.path == path);
    let required_file = |path: &[u8], nonempty: bool| -> Result<()> {
        let entry = find(path).ok_or_else(|| invalid("required state file is missing"))?;
        if entry.kind != Kind::File || (nonempty && entry.len == 0) {
            return Err(invalid("required state file is empty or not regular"));
        }
        Ok(())
    };
    let required_dir = |path: &[u8]| -> Result<()> {
        if find(path).is_none_or(|e| e.kind != Kind::Directory) {
            return Err(invalid("required state directory is missing"));
        }
        Ok(())
    };

    required_file(BOOTSTRAP_NAME, true)?;
    if read_small(root, BOOTSTRAP_NAME, 64)? != BOOTSTRAP_VALUE {
        return Err(invalid("bootstrap marker contents are invalid"));
    }
    required_file(CONFIG_NAME, true)?;
    if snapshot.owners == 6 {
        if !snapshot
            .entries
            .iter()
            .any(|e| e.path == EXTRA_CLAIMED && e.kind == Kind::Directory)
            || snapshot
                .entries
                .iter()
                .any(|e| e.path.starts_with(b"extra.claimed/"))
        {
            return Err(invalid("extra.claimed must be an empty directory"));
        }
        required_file(EXTRA_COMPLETE, true)?;
        if read_small(root, EXTRA_COMPLETE, 64)? != EXTRA_VALUE {
            return Err(invalid("extra completion marker contents are invalid"));
        }
    }
    for slot in 1..=snapshot.owners {
        let owner = format!("owner-{slot}");
        let index = format!("{owner}/index.v1.redb");
        let payload = format!("{owner}/payload.v1.seg");
        required_dir(owner.as_bytes())?;
        required_file(index.as_bytes(), true)?;
        required_file(payload.as_bytes(), false)?;
        for entry in &snapshot.entries {
            if entry.path.starts_with(owner.as_bytes()) && entry.path.contains(&b'/') {
                let rest = &entry.path[owner.len() + 1..];
                if rest != b"index.v1.redb" && rest != b"payload.v1.seg" {
                    return Err(invalid("owner directory contains an unsupported entry"));
                }
            }
        }
        let marker = reuse_name(slot);
        if let Some(entry) = find(marker.as_bytes())
            && (entry.kind != Kind::File
                || entry.mode != 0o600
                || read_small(root, marker.as_bytes(), 64)? != REUSE_VALUE)
        {
            return Err(invalid("owner gap-reuse marker is invalid"));
        }
    }
    for slot in 1..=3 {
        let voter = format!("voter-{slot}");
        let member = format!("{voter}/member");
        let snap = format!("{member}/snap");
        let wal = format!("{member}/wal");
        let db = format!("{snap}/db");
        required_dir(voter.as_bytes())?;
        required_dir(member.as_bytes())?;
        required_dir(snap.as_bytes())?;
        required_dir(wal.as_bytes())?;
        required_file(db.as_bytes(), true)?;
        let has_wal = snapshot.entries.iter().any(|entry| {
            entry.kind == Kind::File
                && entry.len != 0
                && entry.path.starts_with(format!("{wal}/").as_bytes())
                && entry.path[wal.len() + 1..].ends_with(b".wal")
                && !entry.path[wal.len() + 1..].contains(&b'/')
        });
        if !has_wal {
            return Err(invalid("each voter needs a nonempty member/wal/*.wal file"));
        }
    }
    Ok(())
}

fn reuse_name(slot: u8) -> String {
    format!("owner-{slot}{}", String::from_utf8_lossy(REUSE_SUFFIX))
}

fn read_small(root: &File, path: &[u8], limit: usize) -> Result<Vec<u8>> {
    let file = open_relative(root, path, Kind::File)?;
    let metadata = file.metadata()?;
    if metadata.len() > limit as u64 {
        return Err(invalid("marker exceeds its limit"));
    }
    let mut data = Vec::with_capacity(metadata.len() as usize);
    file.take(limit as u64 + 1).read_to_end(&mut data)?;
    if data.len() > limit {
        return Err(invalid("marker exceeds its limit"));
    }
    Ok(data)
}

fn digest_snapshot(root: &File, snapshot: &Snapshot) -> Result<String> {
    let mut digest = Sha256::new();
    digest.update(DOMAIN);
    for entry in &snapshot.entries {
        hash_header(&mut digest, entry)?;
        if entry.kind == Kind::File {
            let file = open_relative(root, &entry.path, Kind::File)?;
            check_identity(&file, entry)?;
            hash_contents(&file, entry.len, &mut digest, None)?;
            check_identity(&file, entry)?;
        }
    }
    Ok(hex(&digest.finalize()))
}

fn hash_header(digest: &mut Sha256, entry: &Entry) -> Result<()> {
    let path_len =
        u32::try_from(entry.path.len()).map_err(|_| invalid("relative path is too long"))?;
    let payload_len = 1u64
        .checked_add(4 + u64::from(path_len) + 4 + 8)
        .and_then(|n| {
            n.checked_add(if entry.kind == Kind::File {
                entry.len
            } else {
                0
            })
        })
        .ok_or_else(|| invalid("record length overflow"))?;
    digest.update(payload_len.to_be_bytes());
    digest.update([if entry.kind == Kind::Directory {
        b'D'
    } else {
        b'F'
    }]);
    digest.update(path_len.to_be_bytes());
    digest.update(&entry.path);
    digest.update(entry.mode.to_be_bytes());
    digest.update(entry.len.to_be_bytes());
    Ok(())
}

fn hash_contents(
    mut input: &File,
    len: u64,
    digest: &mut Sha256,
    mut target: Option<&mut File>,
) -> Result<()> {
    let mut buf = vec![0u8; BUFFER_BYTES];
    let mut base = 0;
    while base < len {
        let n = (len - base).min(BUFFER_BYTES as u64) as usize;
        input.read_exact(&mut buf[..n])?;
        digest.update(&buf[..n]);
        if let Some(out) = &mut target {
            // The new file already has its final length. Leave all-zero
            // blocks unallocated and coalesce adjacent data blocks, even
            // when the data contains many short runs of zeroes.
            let mut start = None;
            for (index, block) in buf[..n].chunks(SPARSE_ZERO_RUN).enumerate() {
                let at = index * SPARSE_ZERO_RUN;
                if block.iter().any(|&b| b != 0) {
                    start.get_or_insert(at);
                } else if let Some(first) = start.take() {
                    out.seek(SeekFrom::Start(base + first as u64))?;
                    out.write_all(&buf[first..at])?;
                }
            }
            if let Some(first) = start {
                out.seek(SeekFrom::Start(base + first as u64))?;
                out.write_all(&buf[first..n])?;
            }
        }
        base += n as u64;
    }
    if input.read(&mut [0])? != 0 {
        return Err(invalid("source file grew during verification"));
    }
    Ok(())
}

fn publish_copy(
    source: &Source,
    snapshot: &Snapshot,
    target: &Target,
    expected: &str,
) -> Result<()> {
    ensure_absent(&target.path)?;
    let stage_name = create_stage(&target.parent, &target.name)?;
    let stage_path = target.parent_path.join(&stage_name);
    let mut cleanup = StageCleanup {
        path: stage_path.clone(),
        keep: false,
    };
    let stage = open_dir_at(&target.parent, stage_name.as_bytes())?;

    for entry in &snapshot.entries {
        if entry.kind == Kind::Directory && !entry.path.is_empty() {
            let path = relative_path(&entry.path)?;
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            builder.create(stage_path.join(path))?;
        }
    }

    let mut copied = Sha256::new();
    copied.update(DOMAIN);
    for entry in &snapshot.entries {
        hash_header(&mut copied, entry)?;
        if entry.kind == Kind::Directory {
            continue;
        }
        let src = open_relative(&source.root, &entry.path, Kind::File)?;
        check_identity(&src, entry)?;
        let rel = relative_path(&entry.path)?;
        let mut dst = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(stage_path.join(rel))?;
        dst.set_len(entry.len)?;
        hash_contents(&src, entry.len, &mut copied, Some(&mut dst))?;
        check_identity(&src, entry)?;
        dst.set_permissions(fs::Permissions::from_mode(entry.mode))?;
        dst.sync_all()?;
    }
    for entry in snapshot.entries.iter().rev() {
        if entry.kind == Kind::Directory {
            let path = if entry.path.is_empty() {
                stage_path.clone()
            } else {
                stage_path.join(relative_path(&entry.path)?)
            };
            fs::set_permissions(&path, fs::Permissions::from_mode(entry.mode))?;
            File::open(path)?.sync_all()?;
        }
    }
    stage.sync_all()?;
    let copied_digest = hex(&copied.finalize());
    if copied_digest != expected {
        return Err(invalid("source changed while being copied"));
    }

    let after = scan(&source.root)?;
    validate_state(&source.root, &after)?;
    if after.entries != snapshot.entries {
        return Err(invalid("source tree changed while being copied"));
    }
    let staged = File::from(open(
        &stage_path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let staged_snapshot = scan(&staged)?;
    validate_state(&staged, &staged_snapshot)?;
    let staged_digest = digest_snapshot(&staged, &staged_snapshot)?;
    if staged_digest != expected {
        return Err(invalid("staged copy failed independent verification"));
    }
    drop(staged);
    drop(stage);
    renameat_with(
        &target.parent,
        &stage_name,
        &target.parent,
        &target.name,
        RenameFlags::NOREPLACE,
    )?;
    cleanup.keep = true;
    target.parent.sync_all()?;
    Ok(())
}

fn create_stage(parent: &File, destination: &OsStr) -> Result<OsString> {
    for _ in 0..64 {
        let id = STAGE_ID.fetch_add(1, Ordering::Relaxed);
        let name = OsString::from(format!(".forge-team-copy-{}-{id}", std::process::id()));
        // Until the final rename, the requested path must remain absent.
        if name == destination {
            continue;
        }
        match mkdirat(parent, &name, Mode::from_raw_mode(0o700)) {
            Ok(()) => return Ok(name),
            Err(rustix::io::Errno::EXIST) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(invalid("unable to allocate a private staging directory"))
}

struct StageCleanup {
    path: PathBuf,
    keep: bool,
}
impl Drop for StageCleanup {
    fn drop(&mut self) {
        if !self.keep {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn open_relative(root: &File, path: &[u8], kind: Kind) -> Result<File> {
    let components: Vec<&[u8]> = path.split(|b| *b == b'/').collect();
    if components.is_empty()
        || components
            .iter()
            .any(|p| p.is_empty() || *p == b"." || *p == b"..")
    {
        return Err(invalid("invalid relative archive path"));
    }
    let mut parent = root.try_clone()?;
    for (index, component) in components.iter().enumerate() {
        let last = index + 1 == components.len();
        let next_kind = if last { kind } else { Kind::Directory };
        let next = if next_kind == Kind::Directory {
            open_dir_at(&parent, component)?
        } else {
            open_file_at(&parent, component)?
        };
        if last {
            return Ok(next);
        }
        parent = next;
    }
    Err(invalid("empty relative archive path"))
}

fn open_dir_at(dir: &File, name: &[u8]) -> Result<File> {
    Ok(File::from(openat(
        dir,
        OsStr::from_bytes(name),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?))
}

fn open_file_at(dir: &File, name: &[u8]) -> Result<File> {
    Ok(File::from(openat(
        dir,
        OsStr::from_bytes(name),
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?))
}

fn check_identity(file: &File, entry: &Entry) -> Result<()> {
    let metadata = file.metadata()?;
    validate_file(&metadata)?;
    if metadata.len() != entry.len
        || metadata.dev() != entry.dev
        || metadata.ino() != entry.ino
        || metadata.mode() & 0o7777 != entry.mode
        || metadata.mtime() != entry.mtime
        || metadata.mtime_nsec() != entry.mtime_nsec
        || metadata.ctime() != entry.ctime
        || metadata.ctime_nsec() != entry.ctime_nsec
    {
        return Err(invalid("source file changed during operation"));
    }
    Ok(())
}

fn relative_path(bytes: &[u8]) -> Result<PathBuf> {
    if bytes.is_empty() || bytes.len() > MAX_PATH_BYTES {
        return Err(invalid("invalid relative path"));
    }
    let path = PathBuf::from(OsString::from_vec(bytes.to_vec()));
    if path.is_absolute()
        || path
            .components()
            .any(|p| !matches!(p, Component::Normal(_)))
    {
        return Err(invalid("invalid relative path"));
    }
    Ok(path)
}

fn fd_path(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

fn parse_digest(value: &str) -> Result<[u8; 32]> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid(
            "expected digest must be 64 lowercase hexadecimal characters",
        ));
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        let high = value.as_bytes()[i * 2];
        let low = value.as_bytes()[i * 2 + 1];
        *byte = (hex_digit(high)? << 4) | hex_digit(low)?;
    }
    Ok(out)
}

fn hex_digit(value: u8) -> Result<u8> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(invalid("invalid digest")),
    }
}

fn hex(bytes: &[u8]) -> String {
    const TABLE: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(TABLE[(byte >> 4) as usize] as char);
        out.push(TABLE[(byte & 15) as usize] as char);
    }
    out
}

fn report(snapshot: &Snapshot, digest: &str) -> Report {
    Report {
        sha256: digest.to_owned(),
        files: snapshot.files,
        logical_bytes: snapshot.logical_bytes,
        owners: snapshot.owners,
    }
}

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error> {
    Box::new(io::Error::new(io::ErrorKind::InvalidData, message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::OpenOptions,
        os::unix::fs::OpenOptionsExt,
        sync::atomic::{AtomicU64, Ordering},
    };

    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "forge-team-copy-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
            Self(path)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn dir(path: &Path) {
        fs::create_dir(path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fn file(path: &Path, bytes: &[u8]) {
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap();
        output.write_all(bytes).unwrap();
        output.sync_all().unwrap();
    }
    fn fixture(root: &Path, extra: bool) {
        dir(root);
        file(&root.join("bootstrap.complete"), BOOTSTRAP_VALUE);
        file(&root.join("quorum.conf"), b"fixture-config\n");
        for slot in 1..=if extra { 6 } else { 3 } {
            let owner = root.join(format!("owner-{slot}"));
            dir(&owner);
            file(&owner.join("index.v1.redb"), b"index\0bytes");
            file(&owner.join("payload.v1.seg"), b"payload\0bytes");
        }
        for slot in 1..=3 {
            let voter = root.join(format!("voter-{slot}"));
            dir(&voter);
            dir(&voter.join("member"));
            dir(&voter.join("member/snap"));
            dir(&voter.join("member/wal"));
            file(&voter.join("member/snap/db"), b"db bytes");
            file(
                &voter.join("member/wal/0000000000000001-0000000000000001.wal"),
                b"wal bytes",
            );
            dir(&voter.join("member/snap/empty"));
        }
        if extra {
            dir(&root.join("extra.claimed"));
            file(&root.join("extra.complete"), EXTRA_VALUE);
        }
    }
    fn digest(root: &Path) -> String {
        try_digest(root).unwrap()
    }
    fn try_digest(root: &Path) -> Result<String> {
        let source = open_source(root)?;
        let snapshot = scan(&source.root)?;
        validate_state(&source.root, &snapshot)?;
        digest_snapshot(&source.root, &snapshot)
    }

    #[test]
    fn capture_verify_restore_round_trip_and_no_overwrite() {
        let temp = Temp::new();
        let source = temp.path().join("source");
        fixture(&source, true);
        file(&source.join("owner-6.reuse-gaps"), REUSE_VALUE);
        let empty = temp.path().join("already-empty");
        dir(&empty);
        assert!(capture(&source, &empty).is_err());
        assert!(empty.is_dir());
        let nested = source.join("archive");
        assert!(capture(&source, &nested).is_err());
        assert!(!nested.exists());
        let archive = temp.path().join("archive");
        let captured = capture(&source, &archive).unwrap();
        assert_eq!(captured.owners, 6);
        assert_eq!(captured.files, 22);
        let receipt = report_json("capture", &captured);
        assert_eq!(receipt.as_object().unwrap().len(), 6);
        assert_eq!(receipt["schema"], "forge-team-copy-v1");
        assert_eq!(receipt["operation"], "capture");
        assert_eq!(receipt["files"], 22);
        assert_eq!(receipt["owners"], 6);
        assert!(receipt["logical_bytes"].is_string());
        assert_eq!(parse_digest(&captured.sha256).unwrap().len(), 32);
        assert!(parse_digest(&captured.sha256.to_uppercase()).is_err());
        assert_eq!(
            verify(&archive, parse_digest(&captured.sha256).unwrap()).unwrap(),
            captured
        );
        let restored = temp.path().join("restored");
        let rejected = temp.path().join("rejected");
        assert!(restore(&archive, [0; 32], &rejected).is_err());
        assert!(!rejected.exists());
        let result = restore(&archive, parse_digest(&captured.sha256).unwrap(), &restored).unwrap();
        assert_eq!(result, captured);
        assert_eq!(digest(&restored), captured.sha256);
        assert_eq!(
            fs::read(restored.join("owner-6.reuse-gaps")).unwrap(),
            REUSE_VALUE
        );
        assert_eq!(
            fs::metadata(restored.join("owner-6.reuse-gaps"))
                .unwrap()
                .mode()
                & 0o7777,
            0o600
        );
        assert!(capture(&source, &archive).is_err());
        assert!(verify(&archive, [0; 32]).is_err());
        fs::write(archive.join("owner-1/payload.v1.seg"), b"tampered").unwrap();
        assert!(verify(&archive, parse_digest(&captured.sha256).unwrap()).is_err());
        assert!(!temp.path().join("wrong").exists());
    }

    #[test]
    fn empty_directories_modes_and_owner_marker_are_in_digest() {
        let temp = Temp::new();
        let source = temp.path().join("source");
        fixture(&source, false);
        let before = digest(&source);
        dir(&source.join("voter-1/member/snap/another-empty"));
        let after = digest(&source);
        assert_ne!(before, after);
        let marker = source.join("owner-1.reuse-gaps");
        file(&marker, REUSE_VALUE);
        assert_ne!(after, digest(&source));
        fs::set_permissions(
            source.join("quorum.conf"),
            fs::Permissions::from_mode(0o400),
        )
        .unwrap();
        assert!(try_digest(&source).is_err());
        fs::set_permissions(&marker, fs::Permissions::from_mode(0o400)).unwrap();
        assert!(try_digest(&source).is_err());
    }

    #[test]
    fn rejects_mixed_or_incomplete_state_and_unknown_entries() {
        let temp = Temp::new();
        let root = temp.path().join("source");
        fixture(&root, false);
        file(&root.join("owner-4.reuse-gaps"), REUSE_VALUE);
        let source = open_source(&root).unwrap();
        assert!(scan(&source.root).is_err());
        drop(source);
        fs::remove_file(root.join("owner-4.reuse-gaps")).unwrap();
        file(&root.join("extra.complete"), EXTRA_VALUE);
        assert!(try_digest(&root).is_err());
        fs::remove_file(root.join("extra.complete")).unwrap();
        file(&root.join("unexpected"), b"no");
        assert!(try_digest(&root).is_err());
    }

    #[test]
    fn stopped_copy_refuses_large_layouts_and_standard_marker_substitution() {
        const LARGE_BOOTSTRAP: &[u8] = b"forge-team-cache-large-v1\n";
        const LARGE_EXTRA: &[u8] = b"forge-team-cache-large-extra-v1\n";

        for expanded in [false, true] {
            let temp = Temp::new();
            let root = temp.path().join("source");
            let archive = temp.path().join("archive");
            let restored = temp.path().join("restored");
            fixture(&root, expanded);

            let bootstrap = root.join("bootstrap.complete");
            fs::write(&bootstrap, LARGE_BOOTSTRAP).unwrap();
            let extra = root.join("extra.complete");
            if expanded {
                fs::write(&extra, LARGE_EXTRA).unwrap();
            }
            let owners = if expanded { 6 } else { 3 };
            for slot in 1..=owners {
                let owner = root.join(format!("owner-{slot}"));
                fs::rename(
                    owner.join("index.v1.redb"),
                    owner.join("index.large.v1.redb"),
                )
                .unwrap();
            }
            let owner = root.join(format!("owner-{owners}"));
            let payload = owner.join("payload.v1.seg");
            let index = owner.join("index.large.v1.redb");
            let payload_inode = fs::metadata(&payload).unwrap().ino();
            let index_inode = fs::metadata(&index).unwrap().ino();

            let scratch = root.join("router-scratch");
            dir(&scratch);
            dir(&scratch.join("worker-0"));
            dir(&scratch.join("worker-1"));
            let check_refused = |diagnostic: &str| {
                for result in [
                    capture(&root, &archive),
                    verify(&root, [0; 32]),
                    restore(&root, [0; 32], &restored),
                ] {
                    let error = result.expect_err("large layout must be refused");
                    assert!(error.to_string().contains(diagnostic), "{error}");
                }
                assert!(!archive.try_exists().unwrap());
                assert!(!restored.try_exists().unwrap());
                assert_eq!(fs::metadata(&payload).unwrap().ino(), payload_inode);
                assert_eq!(fs::metadata(&index).unwrap().ino(), index_inode);
                assert_eq!(fs::read(&payload).unwrap().as_slice(), b"payload\0bytes");
                assert_eq!(fs::read(&index).unwrap().as_slice(), b"index\0bytes");
            };
            check_refused("unknown top-level entry");
            assert!(scratch.join("worker-0").is_dir());
            assert!(scratch.join("worker-1").is_dir());

            // Strip only fixture-owned paths to independently exercise the
            // marker and index guards. No analogous operator path is supported.
            fs::remove_dir_all(&scratch).unwrap();
            check_refused("bootstrap marker contents are invalid");
            fs::write(&bootstrap, BOOTSTRAP_VALUE).unwrap();
            if expanded {
                check_refused("extra completion marker contents are invalid");
                fs::write(&extra, EXTRA_VALUE).unwrap();
            }
            check_refused("required state file is missing");
        }
    }

    #[test]
    fn refuses_links_nonprivate_files_and_excess_depth() {
        let temp = Temp::new();
        let root = temp.path().join("source");
        fixture(&root, false);
        std::os::unix::fs::symlink("quorum.conf", root.join("link")).unwrap();
        assert!(scan(&open_source(&root).unwrap().root).is_err());
        fs::remove_file(root.join("link")).unwrap();
        fs::hard_link(root.join("quorum.conf"), root.join("config-alias")).unwrap();
        assert!(scan(&open_source(&root).unwrap().root).is_err());
        fs::remove_file(root.join("config-alias")).unwrap();
        fs::set_permissions(root.join("quorum.conf"), fs::Permissions::from_mode(0o644)).unwrap();
        assert!(scan(&open_source(&root).unwrap().root).is_err());
        fs::set_permissions(root.join("quorum.conf"), fs::Permissions::from_mode(0o600)).unwrap();
        let mut path = root.join("voter-1");
        for _ in 0..9 {
            path.push("nested");
            fs::create_dir(&path).unwrap();
        }
        assert!(scan(&open_source(&root).unwrap().root).is_err());
    }

    #[test]
    fn preserves_sparse_zero_runs_and_rejects_source_locks() {
        let temp = Temp::new();
        let source = temp.path().join("source");
        fixture(&source, false);
        let payload = source.join("owner-1/payload.v1.seg");
        let mut sparse = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&payload)
            .unwrap();
        sparse.set_len(8 * 1024 * 1024).unwrap();
        sparse.seek(SeekFrom::Start(8 * 1024 * 1024 - 3)).unwrap();
        sparse.write_all(b"end").unwrap();
        sparse.sync_all().unwrap();
        let root = File::from(
            open(
                &source,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW,
                Mode::empty(),
            )
            .unwrap(),
        );
        root.try_lock().unwrap();
        assert!(verify(&source, [0; 32]).is_err());
        drop(root);
        let bootstrap = open_file_at(
            &File::from(
                open(
                    &source,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW,
                    Mode::empty(),
                )
                .unwrap(),
            ),
            BOOTSTRAP_NAME,
        )
        .unwrap();
        bootstrap.try_lock().unwrap();
        assert!(verify(&source, [0; 32]).is_err());
        drop(bootstrap);
        let archive = temp.path().join("archive");
        let report = capture(&source, &archive).unwrap();
        let copied = fs::read(archive.join("owner-1/payload.v1.seg")).unwrap();
        assert_eq!(copied.len(), 8 * 1024 * 1024);
        assert!(copied[..copied.len() - 3].iter().all(|byte| *byte == 0));
        assert_eq!(&copied[copied.len() - 3..], b"end");
        assert_eq!(
            report.logical_bytes,
            scan(&open_source(&source).unwrap().root)
                .unwrap()
                .logical_bytes
        );
    }
}
