//! Absolute-time open-loop reads during repeat or new uploads to a single
//! owner. The connection pools, seed data and schedule match across controls.
use crate::{
    Result,
    block::{Block, Snapshot},
    duplicate,
    local::TrialDir,
    sample, trial,
    workload::{Blob, Client, FRAGMENTS, RPC_LIMIT, SEED},
    writeback::{
        check_mount, open_volume, owner_delta, require_segment, service_sha256, sync_volume,
        volume_path,
    },
};
use serde_json::{Value, json};
use std::{
    env, ffi::OsString, fs, os::unix::fs::MetadataExt, path::PathBuf, sync::Arc, time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout};
mod overlap;
mod read;
mod summary;
mod write;

const USAGE: &str =
    "contention FORGE_SERVICE --dedicated-volume read|write|mixed|fresh|fresh-mixed";
const READ_BYTES: usize = 256 << 10;
const REPEAT_BYTES: usize = 128 << 20;
const FRESH_BYTES: usize = 64 << 20;
const NEW_COUNT: usize = 8;
const BASE: u64 = (READ_BYTES + REPEAT_BYTES) as u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    Ok,
    Busy,
    Late,
    Timeout,
    Error,
}
#[derive(Clone, Copy, Debug)]
struct Sample {
    index: usize,
    issued_ns: Option<u64>,
    finished_ns: u64,
    outcome: Outcome,
}
struct Upload {
    index: usize,
    issued_ns: Option<u64>,
    finished_ns: u64,
    pause: Option<Value>,
}
#[derive(Clone, Copy)]
enum Objects<'a> {
    Repeat(&'a Blob),
    Fresh(&'a [Blob; NEW_COUNT]),
}

#[derive(Debug)]
struct Plan {
    binary: PathBuf,
    name: String,
    reads: bool,
    writes: bool,
    fresh: bool,
}
fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Plan> {
    let binary = args.next().ok_or(USAGE)?;
    if binary.is_empty()
        || binary == "--dedicated-volume"
        || args.next().as_deref() != Some(std::ffi::OsStr::new("--dedicated-volume"))
    {
        return Err(USAGE.into());
    }
    let name = args
        .next()
        .and_then(|s| s.into_string().ok())
        .ok_or(USAGE)?;
    if args.next().is_some() {
        return Err(USAGE.into());
    }
    let (reads, writes, fresh) = match name.as_str() {
        "read" => (true, false, false),
        "write" => (false, true, false),
        "mixed" => (true, true, false),
        "fresh" => (false, true, true),
        "fresh-mixed" => (true, true, true),
        _ => return Err(USAGE.into()),
    };
    Ok(Plan {
        binary: binary.into(),
        name,
        reads,
        writes,
        fresh,
    })
}

async fn verify(blob: &Blob, client: &mut Client) -> Result<()> {
    if timeout(RPC_LIMIT, blob.read(client, 0..blob.size)).await?? != blob.size {
        return Err("unexpected size from complete read".into());
    }
    Ok(())
}
async fn seed(blob: &Blob, client: &mut Client, name: &str) -> Result<()> {
    timeout(RPC_LIMIT, blob.query(client, name, false)).await??;
    timeout(RPC_LIMIT, blob.upload(client, name)).await??;
    timeout(RPC_LIMIT, blob.query(client, name, true)).await??;
    Ok(())
}

fn describe_reads(rows: &[Sample]) -> Vec<Value> {
    rows.iter().map(|row|json!({
        "index":row.index,"issued_ns":row.issued_ns,"finished_ns":row.finished_ns,
        "outcome":match row.outcome {
            Outcome::Ok=>"ok", Outcome::Late=>"late",Outcome::Busy=>"busy",Outcome::Timeout=>"timeout",Outcome::Error=>"error"
        }
    })).collect()
}
fn describe_writes(rows: &[Upload]) -> Vec<Value> {
    rows.iter()
        .map(|row| {
            json!({
                "index":row.index,"issued_ns":row.issued_ns,"finished_ns":row.finished_ns,
                "pause":row.pause
            })
        })
        .collect()
}

pub(super) async fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let plan = parse(args)?;
    let path = volume_path(env::var_os("FORGE_COST_BLOCK_STAT"), env::var_os("TMPDIR"))?;
    let volume = open_volume(&path)?;
    let block = Block::for_store(&path)?;
    let binary = plan.binary.canonicalize()?;
    let sha = service_sha256(&binary)?;
    let root = Arc::new(TrialDir::new()?);
    let store = root.0.join("owner");
    fs::create_dir(&store)?;
    if root.0.parent() != Some(path.as_path())
        || fs::metadata(&store)?.dev() != volume.metadata()?.dev()
    {
        return Err("trial escaped the pinned mount".into());
    }
    check_mount(&path, &volume)?;
    let filesystem = rustix::fs::statfs(&store)?.f_type;

    // Hash fixtures before launching the owner. Each Blob keeps a seed,
    // length and hash. Bytes are generated and checked one frame at a time.
    let hot = Arc::new(Blob::variant(READ_BYTES, 99));
    let repeated = Blob::new(REPEAT_BYTES);
    let fresh: [Blob; NEW_COUNT] =
        std::array::from_fn(|i| Blob::variant(FRESH_BYTES, 1 + i as u64));
    let objects = if plan.fresh {
        Objects::Fresh(&fresh)
    } else {
        Objects::Repeat(&repeated)
    };
    let (mut owner, mut writer, address) =
        trial::launch(&binary, &root, &store, false, true).await?;
    let mut reader = duplicate::connect(&address)
        .await?
        .max_decoding_message_size(crate::workload::MAX_READ_FRAME + 16);
    require_segment(&sample::Sample::capture(owner.pid(), &store)?, 0)?;
    seed(&hot, &mut writer, "hot").await?;
    seed(&repeated, &mut writer, "original").await?;
    for (i, blob) in fresh.iter().enumerate() {
        timeout(
            RPC_LIMIT,
            blob.query(&mut writer, &format!("new-{i}"), false),
        )
        .await??;
    }
    verify(&hot, &mut reader).await?;
    verify(&hot, &mut writer).await?;
    let seed_sync = sync_volume(&path, &volume, &root).await?;
    let before = sample::Sample::capture(owner.pid(), &store)?;
    require_segment(&before, BASE)?;
    let begin = block.capture()?;
    let start = Instant::now();
    let read_work = async {
        if plan.reads {
            read::run(reader, hot.clone(), start).await
        } else {
            drop(reader);
            Ok(Vec::new())
        }
    };
    let write_work = async {
        if plan.writes {
            write::run(writer, objects, start, &path, &volume, &root, &block).await
        } else {
            drop(writer);
            Ok(Vec::new())
        }
    };
    // Observe all 8 seconds even when there are no reads and the last
    // writer finished early. Account for work finishing after the window.
    let (reads, writes) = tokio::try_join!(read_work, write_work)?;
    sleep_until(start + Duration::from_secs(8)).await;
    let active_ns = u64::try_from(start.elapsed().as_nanos())?;
    let active = block.finish(begin)?;
    let drain = sync_volume(&path, &volume, &root).await?;
    let through_drain_ns = u64::try_from(start.elapsed().as_nanos())?;
    let through = block.finish(Snapshot::from_json(&active["before"])?)?;
    let final_state = sample::Sample::capture(owner.pid(), &store)?;
    owner.running()?;
    let accepted = writes.iter().filter(|w| w.issued_ns.is_some()).count();
    let expected = BASE
        + if plan.fresh {
            accepted as u64 * FRESH_BYTES as u64
        } else {
            0
        };
    require_segment(&final_state, expected)?;
    let process = owner_delta(&before, &final_state)?;
    owner.stop().await?;
    check_mount(&path, &volume)?;
    let (mut reopened, mut client, _) = trial::launch(&binary, &root, &store, true, true).await?;
    verify(&hot, &mut client).await?;
    verify(&repeated, &mut client).await?;
    for (i, blob) in fresh.iter().enumerate() {
        let stored = plan.fresh && writes[i].issued_ns.is_some();
        timeout(
            RPC_LIMIT,
            blob.query(&mut client, &format!("new-{i}"), stored),
        )
        .await??;
        if stored {
            verify(blob, &mut client).await?;
        }
    }
    require_segment(&sample::Sample::capture(reopened.pid(), &store)?, expected)?;
    reopened.running()?;
    drop(client);
    reopened.stop().await?;
    check_mount(&path, &volume)?;
    if service_sha256(&binary)? != sha {
        return Err("owner executable changed".into());
    }
    let summary = if plan.reads {
        summary::summarize(&reads)?
    } else {
        Value::Null
    };
    let by_write_activity = if plan.writes {
        overlap::summarize(&reads, &writes, plan.fresh)?
    } else {
        Value::Null
    };
    let all_ok = reads.iter().all(|row| row.outcome == Outcome::Ok)
        && (!plan.writes || accepted == NEW_COUNT);
    println!(
        "{}",
        json!({
            "version":"owner-contention-v1", "profile":plan.name, "service_sha256":sha,
            "host":{"arch":env::consts::ARCH,"kernel":sample::bounded("/proc/sys/kernel/osrelease")?.trim(),"filesystem_type":filesystem},
            "seed":format!("0x{SEED:016x}"),"frames":FRAGMENTS,
            "corpus":{"hot":hot.hash,"repeat":repeated.hash,"fresh":fresh.iter().map(|b|&b.hash).collect::<Vec<_>>()},
            "timing":{"seed_sync_ns":seed_sync,"active_ns":active_ns,"drain_sync_ns":drain,"through_drain_ns":through_drain_ns},
            "owner_through_drain":process,"block_windows":{"active":active,"through_drain":through},
            "strict_reopen":{"verified_bytes":expected,"segment_bytes":expected},
            "all_ok":all_ok,"by_write_activity":by_write_activity,"reads":summary,"writes":{"offered":writes.len(),"ok":accepted},
            "read_slots":describe_reads(&reads),"write_slots":describe_writes(&writes),
        })
    );
    if !all_ok {
        return Err("contention trial had missed or failed requests".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn requires_an_explicit_profile_and_a_dedicated_volume() {
        let plan = |s: &str| parse(s.split_whitespace().map(Into::into));
        for mode in ["read", "write", "mixed", "fresh", "fresh-mixed"] {
            let parsed = plan(&format!("svc --dedicated-volume {mode}")).unwrap();
            assert_eq!(parsed.fresh, mode.starts_with("fresh"));
            assert_eq!(parsed.reads, mode == "read" || mode.ends_with("mixed"));
            assert_eq!(parsed.writes, mode != "read");
        }
        for args in [
            "",
            "svc",
            "svc --dedicated-volume",
            "svc mixed",
            "svc --dedicated-volume mixed extra",
            "svc --dedicated-volume all",
            "--dedicated-volume --dedicated-volume write",
        ] {
            assert!(plan(args).is_err(), "{args}");
        }
    }
}
