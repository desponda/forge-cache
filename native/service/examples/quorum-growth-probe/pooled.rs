//! Verify one worker replacement in the fixed, otherwise isolated guest.
#[path = "pooled/continuity.rs"]
mod continuity;

use super::{Record, Result, Router, emit, failure, json, micros};
use rustix::process::{Pid, PidfdFlags, Signal, getppid, pidfd_open, pidfd_send_signal};
use std::{
    fs::{self, File},
    io::{self, Read as _},
    path::Path,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

pub(super) const PORT: u16 = 19000;
const RECORD: u64 = 255;

fn bounded(path: impl AsRef<Path>, max: u64) -> io::Result<String> {
    let mut bytes = String::new();
    File::open(path)?.take(max + 1).read_to_string(&mut bytes)?;
    if bytes.len() as u64 > max {
        return Err(failure("oversized pool process evidence"));
    }
    Ok(bytes)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Process {
    parent: u32,
    birth: u64,
}

fn process(pid: u32) -> Result<Process> {
    let raw = bounded(format!("/proc/{pid}/stat"), 4096)?;
    let (_, tail) = raw
        .rsplit_once(") ")
        .ok_or_else(|| failure("bad proc stat"))?;
    let mut fields = tail.split_ascii_whitespace();
    if matches!(fields.next(), None | Some("Z" | "X" | "x")) {
        return Err(failure("pool process already exited").into());
    }
    let mut number = || fields.next().ok_or_else(|| failure("short proc stat"));
    let parent = number()?.parse()?;
    let birth = fields
        .nth(17)
        .ok_or_else(|| failure("missing start time"))?
        .parse()?;
    Ok(Process { parent, birth })
}

fn listener(pid: u32) -> Result<std::path::PathBuf> {
    let socket = fs::read_link(format!("/proc/{pid}/fd/0"))?;
    if !socket
        .as_os_str()
        .as_encoded_bytes()
        .starts_with(b"socket:[")
    {
        return Err(failure("worker does not hold an inherited listener").into());
    }
    Ok(socket)
}

fn ready(log: &str) -> Result<Vec<(usize, u32)>> {
    let mut records = Vec::new();
    // The writer may be partway through the final line when we sample.
    for line in log
        .split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
    {
        if let Some(body) = line.strip_prefix("quorum-pool: worker ")
            && let Some(row) = body.strip_suffix(" ready\n")
        {
            let (slot, pid) = row
                .split_once(" pid=")
                .ok_or_else(|| failure("invalid worker receipt"))?;
            let pid = pid.parse()?;
            if !matches!(slot, "0" | "1") || pid == 0 || records.iter().any(|&(_, old)| old == pid)
            {
                return Err(failure("invalid or repeated worker identity").into());
            }
            records.push((slot.parse()?, pid));
            if records.len() > 3 {
                return Err(failure("unexpected extra worker restarts").into());
            }
        }
    }
    Ok(records)
}

fn initial_workers(records: &[(usize, u32)]) -> Result<(u32, u32)> {
    match *records {
        [(0, victim), (1, survivor)] | [(1, survivor), (0, victim)] => Ok((victim, survivor)),
        _ => Err(failure("expected exactly the original two pool workers").into()),
    }
}

pub(super) async fn respawn(parent: u32, log: &Path, continuous: bool) -> Result<()> {
    let epoch = Instant::now();
    let supervisor = process(parent)?;
    if getppid().map(|pid| pid.as_raw_nonzero().get() as u32) != Some(supervisor.parent)
        || bounded(format!("/proc/{parent}/cmdline"), 4096)?
            .split_terminator('\0')
            .collect::<Vec<_>>()
            != [
                "/host/forge-service",
                "guest-quorum-pool",
                "/data/catalog.conf",
                "19000",
            ]
    {
        return Err(failure("expected the guest fixture's sibling pool supervisor").into());
    }
    let records = ready(&bounded(log, 16384)?)?;
    let (victim, survivor) = initial_workers(&records)?;
    let victim_fd = pidfd_open(
        Pid::from_raw(i32::try_from(victim)?).ok_or_else(|| failure("invalid worker PID"))?,
        PidfdFlags::empty(),
    )?;
    let first = process(victim)?;
    let second = process(survivor)?;
    let socket = listener(victim)?;
    if first.parent != parent || second.parent != parent || listener(survivor)? != socket {
        return Err(failure("original pool workers did not share one listener").into());
    }

    let record = Record::new(RECORD);
    Router::connect(PORT).await?.verify(&record).await?;
    let write_record = continuous.then(continuity::write_fixture).transpose()?;
    let armed = if let Some(write_record) = &write_record {
        let before = continuity::acknowledged(epoch, write_record).await?;
        let held = timeout(
            Duration::from_secs(8),
            continuity::Held::arm(&record, victim, survivor),
        )
        .await??;
        Some((before, micros(epoch), held, write_record))
    } else {
        None
    };
    if process(victim)? != first || process(parent)? != supervisor {
        return Err(failure("pool or victim changed before the fault").into());
    }
    pidfd_send_signal(&victim_fd, Signal::KILL)?;
    let kill_us = micros(epoch);
    let during = if let Some((before, prefix_us, held, write_record)) = armed {
        let client_port = held.client_port;
        // The production worker has a bounded restart backoff. Use live
        // child membership to witness an operation entirely inside the gap.
        let attempt = timeout(Duration::from_secs(8), async {
            while !continuity::only_survivor(parent, survivor, second)? {
                sleep(Duration::from_millis(2)).await;
            }
            let gap_start_us = micros(epoch);
            let ((failure_kind, retry), write) = tokio::try_join!(
                async {
                    let kind = held.interrupted().await?;
                    let failed = micros(epoch);
                    let retry_start = micros(epoch);
                    Router::connect(PORT).await?.reread_stream(&record).await?;
                    Ok::<_, Box<dyn std::error::Error>>((
                        kind,
                        [failed, retry_start, micros(epoch)],
                    ))
                },
                continuity::acknowledged(epoch, write_record),
            )?;
            let gap_end_us = micros(epoch);
            if !continuity::only_survivor(parent, survivor, second)?
                || process(parent)? != supervisor
            {
                return Err(failure("continuity operations exceeded the single-worker gap").into());
            }
            // Include connection setup, but never count post-ACK readback
            // as time when the write could still be in flight.
            if retry[1].max(write[0]) >= retry[2].min(write[1]) {
                return Err(failure("read retry and duplicate write did not overlap").into());
            }
            Ok::<_, Box<dyn std::error::Error>>((
                gap_start_us,
                gap_end_us,
                failure_kind,
                retry,
                write,
            ))
        })
        .await
        .map_err(|_| failure("deadline establishing single-worker continuity"))??;
        Some((before, prefix_us, client_port, attempt))
    } else {
        None
    };
    let replacement = timeout(Duration::from_secs(35), async {
        loop {
            if process(parent)? != supervisor || process(survivor)? != second {
                return Err(failure("pool supervisor or surviving worker changed").into());
            }
            let current = ready(&bounded(log, 16384)?)?;
            if !current.starts_with(&records) {
                return Err(failure("original worker receipts changed").into());
            }
            if let Some(&(slot, pid)) = current.get(2) {
                if slot != 0 || process(pid)?.parent != parent || listener(pid)? != socket {
                    return Err(
                        failure("replacement worker does not share the original listener").into(),
                    );
                }
                return Ok::<_, Box<dyn std::error::Error>>(pid);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;

    let replacement_ready_us = micros(epoch);
    let after = if let Some(write_record) = &write_record {
        Some(continuity::acknowledged(epoch, write_record).await?)
    } else {
        None
    };
    Router::connect(PORT).await?.verify(&record).await?;
    if process(parent)? != supervisor
        || process(survivor)? != second
        || process(replacement)?.parent != parent
        || listener(replacement)? != socket
    {
        return Err(failure("pool changed before verified readback completed").into());
    }
    let boot = bounded("/proc/sys/kernel/random/boot_id", 37)?;
    emit(json!({
        "event": "pool_respawn",
        "boot": boot.trim_end(),
        "port": PORT,
        "id": RECORD,
        "sha256": record.digest.hash,
        "parent": parent,
        "retired": victim,
        "survivor": survivor,
        "replacement": replacement,
        "verified_before": 1,
        "verified_after": 1,
        "passed": true,
    }))?;
    if let (
        Some((before, prefix_us, client_port, (gap_start_us, gap_end_us, transport, retry, write))),
        Some(after),
        Some(write_record),
    ) = (during, after, write_record)
    {
        emit(json!({
            "event": "pool_continuity", "boot": boot.trim_end(), "port": PORT,
            "retired": victim, "survivor": survivor, "replacement": replacement,
            "read_id": RECORD, "write_id": continuity::WRITE_ID, "client_port": client_port,
            "write_sha256": write_record.digest.hash,
            "writes_acknowledged": 3, "writes_verified": 3, "retry_verified_bytes": record.data.len(),
            "prefix_wire_bytes": continuity::WINDOW, "prefix_us": prefix_us, "kill_us": kill_us,
            "gap_start_us": gap_start_us, "gap_end_us": gap_end_us, "replacement_ready_us": replacement_ready_us,
            "transport": transport, "read_failures": 1, "write_refusals": 0,
            "read_retry_us": retry, "writes_us": [before, write, after], "passed": true,
        }))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn respawn_receipts_require_distinct_workers_and_bound_replacements() {
        let initial = "quorum-pool: worker 0 pid=12 ready\nquorum-pool: worker 1 pid=13 ready\n";
        let replacement = "quorum-pool: worker 0 pid=14 ready\n";
        assert_eq!(initial_workers(&ready(initial).unwrap()).unwrap(), (12, 13));
        assert_eq!(initial_workers(&[(1, 13), (0, 12)]).unwrap(), (12, 13));
        assert!(initial_workers(&[(0, 12), (0, 13)]).is_err());
        assert_eq!(
            ready(&format!("{initial}{replacement}")).unwrap(),
            [(0, 12), (1, 13), (0, 14)]
        );
        assert!(ready(&format!("{initial}quorum-pool: worker 0 pid=13 ready\n")).is_err());
        assert!(
            ready(&format!(
                "{initial}{replacement}quorum-pool: worker 1 pid=15 ready\n"
            ))
            .is_err()
        );
    }
}
