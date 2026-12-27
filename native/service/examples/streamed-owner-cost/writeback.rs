//! Bracket one paused duplicate with filesystem-scoped writeback on an
//! operator-designated disposable Linux volume.

use crate::{
    Result,
    block::{Block, Snapshot},
    local::TrialDir,
    pause, sample,
    sample::Sample,
    trial,
    workload::{Blob, FRAGMENTS, RPC_LIMIT, SEED},
};
use rustix::fs::{Mode, OFlags, open, syncfs};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env,
    ffi::{OsStr, OsString},
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, time::timeout};

const VERSION: &str = "paused-owner-writeback-v1";
const USAGE: &str = "streamed-owner-cost writeback FORGE_SERVICE --dedicated-volume";
const SIZE: usize = 128 << 20;
const MAX_BINARY: u64 = 256 << 20;
const SYNC_LIMIT: Duration = Duration::from_secs(60);
const PAUSE_LIMIT: Duration = Duration::from_secs(45);

fn executable_arg(mut args: impl Iterator<Item = OsString>) -> Result<PathBuf> {
    let binary = args.next().ok_or(USAGE)?;
    if binary.is_empty()
        || binary == "--dedicated-volume"
        || args.next().as_deref() != Some(OsStr::new("--dedicated-volume"))
        || args.next().is_some()
    {
        return Err(USAGE.into());
    }
    Ok(PathBuf::from(binary))
}

pub(super) fn volume_path(block: Option<OsString>, tmpdir: Option<OsString>) -> Result<PathBuf> {
    if block.as_deref() != Some(OsStr::new("1")) {
        return Err("writeback requires FORGE_COST_BLOCK_STAT=1".into());
    }
    let path = PathBuf::from(tmpdir.ok_or("writeback requires an explicit TMPDIR mount")?);
    if !path.is_absolute() || path == Path::new("/") {
        return Err("TMPDIR must be an absolute non-root mountpoint".into());
    }
    Ok(path)
}

pub(super) fn check_mount(path: &Path, volume: &File) -> Result<()> {
    let parent = path.parent().ok_or("TMPDIR mount has no parent")?;
    let pinned = volume.metadata()?;
    let current = fs::symlink_metadata(path)?;
    if !current.is_dir() || current.dev() != pinned.dev() || current.ino() != pinned.ino() {
        return Err("TMPDIR mount changed during the writeback trial".into());
    }
    if pinned.dev() == fs::metadata(parent)?.dev() || pinned.dev() == fs::metadata("/")?.dev() {
        return Err("TMPDIR must be a dedicated filesystem distinct from its parent and /".into());
    }
    Ok(())
}

pub(super) fn open_volume(path: &Path) -> Result<File> {
    if path.canonicalize()?.as_os_str() != path.as_os_str() {
        return Err("TMPDIR must be a canonical, nonsymlink mountpoint".into());
    }
    let volume = File::from(open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    check_mount(path, &volume)?;
    Ok(volume)
}

pub(super) fn service_sha256(path: &Path) -> Result<String> {
    let executable = File::from(open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = executable.metadata()?;
    let length = metadata.len();
    if !metadata.is_file()
        || metadata.permissions().mode() & 0o111 == 0
        || length == 0
        || length > MAX_BINARY
    {
        return Err("FORGE_SERVICE must name an executable regular file within 256 MiB".into());
    }
    let mut hash = Sha256::new();
    if io::copy(&mut executable.take(length + 1), &mut hash)? != length {
        return Err("owner executable length changed during hashing".into());
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn ns(started: Instant) -> u64 {
    started.elapsed().as_nanos() as u64
}

pub(super) async fn sync_volume(path: &Path, volume: &File, root: &Arc<TrialDir>) -> Result<u64> {
    check_mount(path, volume)?;
    let fd = volume.try_clone()?;
    let root = root.clone();
    let started = Instant::now();
    flush(move || {
        let _root = root;
        syncfs(&fd).map_err(io::Error::from)
    })
    .await?;
    check_mount(path, volume)?;
    Ok(ns(started))
}

async fn flush(job: impl FnOnce() -> io::Result<()> + Send + 'static) -> Result<()> {
    // The kernel flush cannot be cancelled. A runtime-owned blocking job
    // would make shutdown wait even after the RPC deadline. Only one flush
    // runs at a time. A timeout ends the trial without starting another.
    let (done, wait) = oneshot::channel();
    std::thread::Builder::new()
        .name("owner-syncfs".into())
        .spawn(move || {
            let _ = done.send(job());
        })?;
    timeout(SYNC_LIMIT, wait)
        .await
        .map_err(|_| "dedicated-volume syncfs deadline exceeded")???;
    Ok(())
}

pub(super) fn require_segment(sample: &Sample, expected: u64) -> Result<()> {
    if sample.segment != expected {
        return Err(format!(
            "owner segment is {} bytes, expected {expected}",
            sample.segment
        )
        .into());
    }
    Ok(())
}

pub(super) fn owner_delta(before: &Sample, after: &Sample) -> Result<Value> {
    let delta = after.since(before)?;
    if delta["proc_io_delta"].is_null() {
        return Err("owner process I/O counters are unavailable".into());
    }
    Ok(delta)
}

pub(super) async fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let binary = executable_arg(args)?;
    let path = volume_path(env::var_os("FORGE_COST_BLOCK_STAT"), env::var_os("TMPDIR"))?;
    let volume = open_volume(&path)?;
    let block = Block::for_store(&path)?;
    let binary = binary.canonicalize()?;
    let service_sha = service_sha256(&binary)?;
    let started = Instant::now();
    let blob = Blob::new(SIZE);
    let fixture_hash_ns = ns(started);
    let root = Arc::new(TrialDir::new()?);
    let store = root.0.join("owner");
    fs::create_dir(&store)?;
    if root.0.parent() != Some(path.as_path())
        || fs::metadata(&store)?.dev() != volume.metadata()?.dev()
    {
        return Err("owner trial directory is outside the pinned dedicated volume".into());
    }
    check_mount(&path, &volume)?;
    let filesystem = rustix::fs::statfs(&store)?.f_type;
    let stored = SIZE as u64;
    let session = "original";

    let (mut owner, mut client) = trial::start(&binary, &root, &store, false).await?;
    timeout(RPC_LIMIT, blob.query(&mut client, session, false)).await??;
    require_segment(&Sample::capture(owner.pid(), &store)?, 0)?;
    let seed_bytes = timeout(RPC_LIMIT, blob.upload(&mut client, session)).await??;
    if seed_bytes != SIZE {
        return Err("seed upload did not acknowledge the exact object size".into());
    }
    timeout(RPC_LIMIT, blob.query(&mut client, session, true)).await??;

    let block_before_seed_sync = block.capture()?;
    let seed_sync_ns = sync_volume(&path, &volume, &root).await?;
    let seed_sync = block.finish(block_before_seed_sync)?;
    owner.running()?;
    let before = Sample::capture(owner.pid(), &store)?;
    require_segment(&before, stored)?;

    let started = Instant::now();
    let pause = timeout(
        PAUSE_LIMIT,
        pause::upload(
            &blob,
            &mut client,
            sync_volume(&path, &volume, &root),
            &block,
        ),
    )
    .await
    .map_err(|_| "paused duplicate deadline exceeded")??;
    let duplicate_ns = ns(started);
    let duplicate = block.finish(Snapshot::from_json(&seed_sync["after"])?)?;
    owner.running()?;
    let acknowledged = Sample::capture(owner.pid(), &store)?;
    require_segment(&acknowledged, stored)?;

    let drain_sync_ns = sync_volume(&path, &volume, &root).await?;
    let drain_sync = block.finish(Snapshot::from_json(&duplicate["after"])?)?;
    owner.running()?;
    let drained = Sample::capture(owner.pid(), &store)?;
    require_segment(&drained, stored)?;
    let mut through_drain = Snapshot::from_json(&drain_sync["after"])?
        .since(Snapshot::from_json(&duplicate["before"])?)?;
    through_drain["device"] = duplicate["device"].clone();
    through_drain["major_minor"] = duplicate["major_minor"].clone();
    let owner_duplicate = owner_delta(&before, &acknowledged)?;
    let owner_through_drain = owner_delta(&before, &drained)?;

    drop(client);
    let started = Instant::now();
    owner.stop().await?;
    let stop_reap_ns = ns(started);
    check_mount(&path, &volume)?;
    let started = Instant::now();
    let (mut reopened, mut client) = trial::start(&binary, &root, &store, true).await?;
    let strict_reopen_ns = ns(started);
    timeout(RPC_LIMIT, blob.query(&mut client, session, true)).await??;
    let verified_bytes = timeout(RPC_LIMIT, blob.read(&mut client, 0..SIZE)).await??;
    if verified_bytes != SIZE {
        return Err("strict reopen did not verify the full object".into());
    }
    let verified = Sample::capture(reopened.pid(), &store)?;
    require_segment(&verified, stored)?;
    reopened.running()?;
    drop(client);
    reopened.stop().await?;
    check_mount(&path, &volume)?;
    if service_sha256(&binary)? != service_sha {
        return Err("owner executable changed during trial".into());
    }

    println!(
        "{}",
        json!({
            "version": VERSION,
            "case": "128",
            "service_sha256": service_sha,
            "object_bytes": SIZE,
            "object_sha256": blob.hash,
            "seed": format!("0x{SEED:016x}"),
            "upload_frame_pattern_bytes": FRAGMENTS,
            "host": {
                "arch": env::consts::ARCH,
                "os": env::consts::OS,
                "kernel": sample::bounded("/proc/sys/kernel/osrelease")?.trim(),
                "filesystem_type": filesystem,
            },
            "timing": {
                "fixture_hash_ns": fixture_hash_ns,
                "seed_sync_ns": seed_sync_ns,
                "duplicate_ns": duplicate_ns,
                "drain_sync_ns": drain_sync_ns,
                "stop_reap_ns": stop_reap_ns,
                "strict_reopen_ns": strict_reopen_ns,
            },
            "owner": {"duplicate": owner_duplicate, "through_drain": owner_through_drain},
            "block_windows": {
                "seed_sync": seed_sync,
                "duplicate": duplicate,
                "drain_sync": drain_sync,
                "through_drain": through_drain,
            },
            "pause": pause,
            "strict_reopen": {"verified_bytes": verified_bytes, "segment_bytes": verified.segment},
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn cancellation_can_exit_while_the_device_is_still_busy() {
        use std::sync::mpsc;
        let (release, waiting) = mpsc::channel();
        let (exited, shutdown) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        let runner = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async {
                let (started, entered) = tokio::sync::oneshot::channel();
                let blocked = flush(move || {
                    started.send(()).unwrap();
                    waiting.recv_timeout(Duration::from_secs(15)).unwrap();
                    finished.send(()).unwrap();
                    Ok(())
                });
                tokio::select! {
                    result = blocked => panic!("unexpected early flush {result:?}"),
                    event = entered => event.unwrap(),
                }
            });
            drop(rt);
            exited.send(()).unwrap();
        });
        let stopped = shutdown.recv_timeout(Duration::from_secs(3));
        release.send(()).unwrap();
        runner.join().unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        stopped.expect("runtime shutdown waited for the blocked flush");
    }

    #[test]
    fn requires_one_binary_and_exact_dedicated_volume_flag() {
        let parse = |fields: &[&str]| executable_arg(fields.iter().copied().map(OsString::from));
        assert_eq!(
            parse(&["./forge service", "--dedicated-volume"]).unwrap(),
            Path::new("./forge service")
        );
        for args in [
            &[][..],
            &["forge"],
            &["forge", "--dedicated-volume=1"],
            &["--dedicated-volume", "forge"],
            &["--dedicated-volume", "--dedicated-volume"],
            &["", "--dedicated-volume"],
            &["forge", "--dedicated-volume", "--case=128"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn requires_explicit_block_stat_and_absolute_non_root_tmpdir() {
        for setting in [None, Some("0"), Some("01"), Some("true")] {
            assert!(volume_path(setting.map(Into::into), Some("/data".into())).is_err());
        }
        for path in [None, Some(""), Some("."), Some("data"), Some("/")] {
            assert!(volume_path(Some("1".into()), path.map(Into::into)).is_err());
        }
        assert_eq!(
            volume_path(Some("1".into()), Some("/private data".into())).unwrap(),
            Path::new("/private data")
        );
    }

    #[test]
    fn volume_open_rejects_aliases_and_same_device_directories() {
        let root = TrialDir::new().unwrap();
        let regular = root.0.join("regular");
        let alias = root.0.join("alias");
        fs::create_dir(&regular).unwrap();
        symlink(&regular, &alias).unwrap();
        assert!(open_volume(&regular).is_err());
        assert!(open_volume(&alias).is_err());
        assert!(open_volume(&root.0.join(".").join("regular")).is_err());
    }
}
