//! Controller client for a bounded live cut and repair on the original disk.
use super::{
    ACTION, Blob, FILE, LOST_SLOT, Phase, ROUTERS, Result, SIDECAR, Target, checked_action_on,
    invalid, live::marked, owner, pins, rpc, verify_read_on, write_on,
};
use std::{
    error::Error,
    fs::{self, File},
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};

const REPAIR: Blob = Blob {
    label: "repair",
    sha: "d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc",
    size: FILE.size,
    seed: 5,
};
const CUT: &str = "/host/owner4-cut";
const CLOSED: &str = "/host/owner4-routes-closed";
const REPAIRED: &str = "/host/owner4-repair-complete";
const CALL_LIMIT: Duration = Duration::from_secs(25);

const BAZEL_SELECTOR: &str = "/host/bazel-live-repair-plan";
const BAZEL_PLAN: &[u8] = b"shared-large-bazel-live-repair-v1 owner=4\n";

struct Limits {
    experiment: Duration,
    repaired_marker: Duration,
}

const STOCK: Limits = Limits {
    experiment: Duration::from_secs(175),
    repaired_marker: Duration::from_secs(68),
};

const BAZEL: Limits = Limits {
    experiment: Duration::from_secs(300),
    repaired_marker: Duration::from_secs(193),
};

fn require_bazel_plan(path: &Path) -> Result<()> {
    let size = BAZEL_PLAN.len() as u64;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() != size {
        return Err(invalid("expected the staged Bazel live-repair selector").into());
    }
    let mut bytes = Vec::new();
    File::open(path)?.take(size + 1).read_to_end(&mut bytes)?;
    if bytes != BAZEL_PLAN {
        return Err(invalid("wrong Bazel live-repair selector").into());
    }
    Ok(())
}

fn barrier(name: &str) -> Result<()> {
    println!("{{\"event\":\"gate\",\"name\":\"{name}\"}}");
    io::stdout().flush()?;
    Ok(())
}

async fn marker(path: &str, limit: Duration) -> Result<()> {
    timeout(limit, async {
        while !marked(Path::new(path))? {
            sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, Box<dyn Error>>(())
    })
    .await
    .map_err(|_| format!("marker deadline: {path}"))?
}

fn transport(error: &(dyn Error + 'static)) -> bool {
    let source = error
        .downcast_ref::<io::Error>()
        .or_else(|| error.downcast_ref::<h2::Error>()?.get_io());
    source.is_some_and(|error| {
        matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::UnexpectedEof
        )
    })
}

fn verdict(result: &Result<()>) -> &'static str {
    match result {
        Ok(()) => "verified",
        Err(error) if transport(error.as_ref()) => "transport",
        Err(error) if error.is::<tokio::time::error::Elapsed>() => "deadline",
        Err(_) => "failed",
    }
}

fn report(
    phase: &str,
    op: &str,
    target: Target<'_>,
    blob: Blob,
    attempt: u8,
    source_port: Option<u16>,
    result: &Result<()>,
) -> Result<()> {
    let pin = target
        .pin
        .map_or("null".to_owned(), |pin| format!("\"{pin}\""));
    let source = source_port.map_or("null".to_owned(), |port| port.to_string());
    println!(
        "{{\"event\":\"rpc\",\"phase\":\"{phase}\",\"op\":\"{op}\",\"via\":\"{}\",\"key\":\"{}\",\"sha256\":\"{}\",\"size\":{},\"pin\":{pin},\"attempt\":{attempt},\"source_port\":{source},\"result\":\"{}\"}}",
        target.label,
        blob.label,
        blob.sha,
        blob.size,
        verdict(result)
    );
    io::stdout().flush()?;
    Ok(())
}

async fn read_on(
    phase: &str,
    session: &rpc::Session<'_>,
    blob: Blob,
    hold: Option<rpc::Hold>,
) -> Result<()> {
    let result = timeout(CALL_LIMIT, verify_read_on(session, blob, 0, hold))
        .await
        .unwrap_or_else(|elapsed| Err(elapsed.into()));
    report(
        phase,
        "read",
        session.target,
        blob,
        1,
        Some(session.source_port),
        &result,
    )?;
    result
}

async fn get_action(phase: &str, session: &rpc::Session<'_>) -> Result<()> {
    let result = timeout(CALL_LIMIT, checked_action_on(session, false))
        .await
        .unwrap_or_else(|elapsed| Err(elapsed.into()));
    report(
        phase,
        "get_action",
        session.target,
        ACTION,
        1,
        Some(session.source_port),
        &result,
    )?;
    result
}

async fn paired_action(phase: &str, a: &rpc::Session<'_>, b: &rpc::Session<'_>) -> Result<()> {
    let (a, b) = tokio::join!(get_action(phase, a), get_action(phase, b));
    a?;
    b
}

// Only fresh, idempotent direct reads can retry, once, for a typed socket
// failure. Held sessions, protocol errors, deadlines and mutations do not.
async fn direct(phase: &str, target: Target<'_>, blob: Blob, code: u8) -> Result<()> {
    let op = if code == 5 { "missing" } else { "read" };
    for attempt in 1..=2 {
        let mut source_port = None;
        let result = timeout(CALL_LIMIT, async {
            let session = rpc::Session::open(target).await?;
            source_port = Some(session.source_port);
            verify_read_on(&session, blob, code, None).await
        })
        .await
        .unwrap_or_else(|elapsed| Err(elapsed.into()));
        report(phase, op, target, blob, attempt, source_port, &result)?;
        if attempt == 2 || code != 0 || verdict(&result) != "transport" {
            return result;
        }
    }
    unreachable!("direct read loop always produces a verdict")
}

async fn held_reads(a: &rpc::Session<'_>, b: &rpc::Session<'_>) -> Result<()> {
    let (a_ready, a_prefix) = oneshot::channel();
    let (b_ready, b_prefix) = oneshot::channel();
    let (a_release, a_wait) = oneshot::channel();
    let (b_release, b_wait) = oneshot::channel();
    let coordinate = async {
        tokio::try_join!(a_prefix, b_prefix)?;
        if marked(Path::new(CUT))? || marked(Path::new(CLOSED))? {
            return Err(invalid("owner cut preceded both read prefixes").into());
        }
        barrier("read-prefixes")?;
        marker(CLOSED, Duration::from_secs(16)).await?;
        if !marked(Path::new(CUT))? {
            return Err(invalid("routes closed before confirmed cut").into());
        }
        a_release
            .send(())
            .map_err(|_| invalid("router A held read ended"))?;
        b_release
            .send(())
            .map_err(|_| invalid("router B held read ended"))?;
        Ok::<_, Box<dyn Error>>(())
    };
    let (a, b, gate) = tokio::join!(
        read_on(
            "cut",
            a,
            FILE,
            Some(rpc::Hold {
                ready: a_ready,
                release: a_wait,
            }),
        ),
        read_on(
            "cut",
            b,
            FILE,
            Some(rpc::Hold {
                ready: b_ready,
                release: b_wait,
            }),
        ),
        coordinate,
    );
    gate?;
    a?;
    b
}

async fn paired(phase: &str, a: &rpc::Session<'_>, b: &rpc::Session<'_>, blob: Blob) -> Result<()> {
    let (a, b) = tokio::join!(read_on(phase, a, blob, None), read_on(phase, b, blob, None));
    a?;
    b
}

async fn check_both(phase: &str, a: &rpc::Session<'_>, b: &rpc::Session<'_>) -> Result<()> {
    for blob in [FILE, SIDECAR] {
        paired(phase, a, b, blob).await?;
    }
    Ok(())
}

pub(crate) async fn run(bootstrap: &Path, route: &Path) -> Result<()> {
    run_with_limits(bootstrap, route, STOCK).await
}

pub(crate) async fn run_bazel(bootstrap: &Path, route: &Path) -> Result<()> {
    require_bazel_plan(Path::new(BAZEL_SELECTOR))?;
    run_with_limits(bootstrap, route, BAZEL).await
}

async fn run_with_limits(bootstrap: &Path, route: &Path, limits: Limits) -> Result<()> {
    timeout(limits.experiment, async {
        let roster = pins::read(Phase::Cold, bootstrap, route)?
            .ok_or_else(|| invalid("missing active repair roster"))?;
        for path in [CUT, CLOSED, REPAIRED] {
            if marked(Path::new(path))? {
                return Err(invalid("stale live-repair marker").into());
            }
        }
        let (a, b) = timeout(CALL_LIMIT, async {
            tokio::try_join!(
                rpc::Session::open(ROUTERS[0]),
                rpc::Session::open(ROUTERS[1])
            )
        })
        .await??;
        paired_action("warm", &a, &b).await?;
        // Exercise each worker's three-way choice before the scoped cut.
        for _ in 0..3 {
            paired("warm", &a, &b, FILE).await?;
        }
        paired("warm", &a, &b, SIDECAR).await?;
        held_reads(&a, &b).await?;
        paired_action("degraded", &a, &b).await?;
        check_both("degraded", &a, &b).await?;

        let (left, right) = (owner(&roster.pins, 4), owner(&roster.pins, 5));
        let (missing_left, missing_right) = tokio::join!(
            direct("before-write", left, REPAIR, 5),
            direct("before-write", right, REPAIR, 5),
        );
        missing_left?;
        missing_right?;
        let result = timeout(CALL_LIMIT, write_on(&a, REPAIR, "dual-live-repair"))
            .await
            .unwrap_or_else(|elapsed| Err(elapsed.into()));
        report(
            "degraded",
            "write",
            a.target,
            REPAIR,
            1,
            Some(a.source_port),
            &result,
        )?;
        result?;
        let (check_left, check_right, check_routed) = tokio::join!(
            direct("after-write", left, REPAIR, 0),
            direct("after-write", right, REPAIR, 0),
            read_on("after-write", &b, REPAIR, None),
        );
        check_left?;
        check_right?;
        check_routed?;
        // The controller must observe the exact debt at this barrier before
        // allowing the original owner to return. It owns the catalog checks.
        if marked(Path::new(REPAIRED))? {
            return Err(invalid("repair completion preceded degraded acknowledgement").into());
        }
        barrier("degraded-ack")?;
        marker(REPAIRED, limits.repaired_marker).await?;

        let rejoined = owner(&roster.pins, LOST_SLOT);
        let pin = timeout(CALL_LIMIT, rpc::prove_owner(rejoined))
            .await
            .unwrap_or_else(|elapsed| Err(elapsed.into()));
        report("repaired", "prove-pin", rejoined, REPAIR, 1, None, &pin)?;
        pin?;
        for blob in [FILE, SIDECAR, REPAIR] {
            direct("repaired", rejoined, blob, 0).await?;
        }
        paired_action("repaired", &a, &b).await?;
        check_both("repaired", &a, &b).await?;
        read_on("repaired", &a, REPAIR, None).await?;
        barrier("verified")
    })
    .await
    .map_err(|_| invalid("live-repair experiment deadline"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mix;

    #[test]
    fn bazel_plan_requires_exact_bytes_in_a_regular_file() {
        let dir =
            std::env::temp_dir().join(format!("forge-bazel-repair-plan-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("plan");
        assert!(require_bazel_plan(&path).is_err());
        assert!(require_bazel_plan(&dir).is_err());
        for wrong in [
            &BAZEL_PLAN[..BAZEL_PLAN.len() - 1],
            b"shared-large-bazel-live-repair-v1 owner=5\n",
            b"shared-large-bazel-live-repair-v1 owner=4\n\n",
        ] {
            fs::write(&path, wrong).unwrap();
            assert!(require_bazel_plan(&path).is_err());
        }
        fs::write(&path, BAZEL_PLAN).unwrap();
        require_bazel_plan(&path).unwrap();
        #[cfg(unix)]
        {
            let alias = dir.join("alias");
            std::os::unix::fs::symlink(&path, &alias).unwrap();
            assert!(require_bazel_plan(&alias).is_err());
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn repair_object_is_distinct_and_in_the_failed_triple() {
        let rank = |bucket| mix((2u64 << 32 | u64::from(bucket)) + 0x9e37_79b9_7f4a_7c15);
        let mut ranks = (0..=u16::MAX).map(rank).collect::<Vec<_>>();
        ranks.sort_unstable();
        let bucket = |blob: Blob| {
            u16::from_le_bytes([
                u8::from_str_radix(&blob.sha[..2], 16).unwrap(),
                u8::from_str_radix(&blob.sha[2..4], 16).unwrap(),
            ])
        };
        assert!(rank(bucket(REPAIR)) > ranks[32_767]);
        assert!(rank(bucket(FILE)) > ranks[32_767]);
        assert!(
            super::super::BLOBS
                .iter()
                .all(|blob| blob.sha != REPAIR.sha && blob.seed != REPAIR.seed)
        );
    }

    #[test]
    fn only_a_typed_transport_loss_enables_a_read_retry() {
        assert!(transport(&io::Error::from(io::ErrorKind::ConnectionReset)));
        assert!(!transport(&io::Error::from(io::ErrorKind::TimedOut)));
        assert!(!transport(&invalid("malformed or wrong data")));
        let result = Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        assert_eq!(verdict(&result), "transport");
    }
}
