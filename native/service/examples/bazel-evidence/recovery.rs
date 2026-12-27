//! An isolated build, storage outage, live replacement and online expansion.
//! No caller-owned data directories, fixed ports or existing servers.
mod checks;
mod cost;
mod hot;
mod placement;
#[cfg(test)]
mod repair_poll_tests;

use crate::{
    continuity::Canary,
    direct::Owner,
    evidence::{Report, Result},
    fleet::Fleet,
    rebuild::verify_cold,
    replacement::health,
    runner::Replay,
};
use placement::Outputs;
use std::{
    net::SocketAddrV4,
    path::Path,
    thread,
    time::{Duration, Instant},
};

const ACTIONS: &str = "actions";
const OLD: &str = "retired";
const NEW: &str = "replacement";
const OWNERS: [&str; 9] = [NEW, "b", "c", "d", "e", "f", "g", "h", "i"];
const ALL: [&str; 6] = [
    "admin.bundle",
    "admin.sources",
    "shop.bundle",
    "shop.sources",
    "isolated.bundle",
    "isolated.sources",
];
const CHANGED: [&str; 2] = ["admin.bundle", "admin.sources"];

pub(crate) fn run(root: &Path, service: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    let mut fleet = Fleet::new(root, service);
    let result = trial(root, service, bazel, jobs, &mut fleet);
    let cleanup = fleet.stop_all();
    match (result, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(err), Err(clean)) => Err(format!("{err}. Cleanup failed. {clean}")),
        (Err(err), _) | (_, Err(err)) => Err(err),
    }
}

pub(super) fn group(fleet: &mut Fleet<'_>, names: [&str; 3]) -> Result<([u16; 3], [Owner; 3])> {
    let [a, b, c] = names;
    let mut start = |name| fleet.start_source(name, 0, None).map(|a| a.port());
    let ports = [start(a)?, start(b)?, start(c)?];
    Ok((
        ports,
        [
            Owner::capture(ports[0])?,
            Owner::capture(ports[1])?,
            Owner::capture(ports[2])?,
        ],
    ))
}

pub(super) fn triple([a, b, c]: [u16; 3]) -> String {
    format!("{a},{b},{c}")
}

fn build(
    replay: &Replay<'_>,
    fleet: &mut Fleet<'_>,
    phase: &str,
    misses: &[&str],
) -> Result<Report> {
    let started = Instant::now();
    let report = replay.recovery_build(phase, misses, || fleet.snapshot().map(|_| ()))?;
    println!(
        "  {phase:<18} {:>2} remote    {:>2} local    {:>6.2} s",
        report.hits,
        report.misses,
        started.elapsed().as_secs_f64()
    );
    Ok(report)
}

pub(super) fn repair_count(fleet: &mut Fleet<'_>, generation: u64, groups: usize) -> Result<u64> {
    let out = fleet.maintenance(&["repair-status".into(), ACTIONS.into()], 0)?;
    checks::debt(&out, generation, groups)
}

pub(super) fn wait_for_repairs(
    fleet: &mut Fleet<'_>,
    generation: u64,
    groups: usize,
) -> Result<()> {
    let limit = Instant::now() + Duration::from_secs(20);
    let mut last_count = None;
    let mut busy = 0;
    loop {
        // The diagnostic admits one sample per second. A busy store
        // consumes that opportunity too. Never restart the drain clock.
        let pause = Duration::from_millis(1100);
        if limit.saturating_duration_since(Instant::now()) <= pause {
            break;
        }
        thread::sleep(pause);
        let Some(out) = fleet.repair_sample(ACTIONS, limit)? else {
            busy += 1;
            eprintln!(
                "repair status unavailable (busy samples {busy}), awaiting verified zero debt"
            );
            continue;
        };
        let left = checks::debt(&out, generation, groups)?;
        if left == 0 && Instant::now() < limit {
            return Ok(());
        }
        last_count = Some(left);
    }
    Err(format!(
        "repair deadline expired without verified zero debt (last count {last_count:?}, busy samples {busy})"
    ))
}

fn serving(fleet: &mut Fleet<'_>, canary: &Canary<'_>, args: &[String]) -> Result<String> {
    canary.check()?;
    let mut reads = 0;
    let out = fleet.maintenance_with(args, 0, || {
        canary.check()?;
        reads += 1;
        Ok(())
    })?;
    canary.check()?;
    println!(
        "  {} verified reads while awaiting {} on the original connection",
        reads, args[0]
    );
    Ok(out)
}

fn replace(
    root: &Path,
    fleet: &mut Fleet<'_>,
    canary: &Canary<'_>,
    lost: u16,
    original: &mut [Owner; 3],
) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join(NEW))
        .map_err(|e| format!("create spare volume: {e}"))?;
    let receipt = fleet.maintenance(&["prepare-member".into(), NEW.into()], 0)?;
    let pin = receipt
        .strip_suffix('\n')
        .ok_or("incomplete owner identity receipt")?
        .to_owned();
    let spare = Owner::pinned(lost, &pin)?;
    if original[0].pin()? == pin {
        return Err("candidate still has the failed owner's identity".into());
    }
    let operation = |phase: &str| {
        [
            "replace-live".into(),
            ACTIONS.into(),
            phase.into(),
            "1".into(),
            "1".into(),
            lost.to_string(),
            pin.clone(),
        ]
    };
    let masked = fleet.maintenance(&operation("begin"), 0)?;
    let op = checks::begin(&masked)?;
    if op != "1" {
        return Err("replacement did not echo the requested attempt".into());
    }
    canary.check()?;
    fleet.restart_existing(NEW, lost, None, &[], false)?;
    let report = serving(fleet, canary, &operation("resume"))?;
    checks::committed(&report, &op)?;
    original[0] = spare;
    wait_for_repairs(fleet, 2, 2)?;
    Ok(())
}

fn reopen(
    fleet: &mut Fleet<'_>,
    ports: [u16; 9],
    router: SocketAddrV4,
    shards: &[String],
    verify: impl FnOnce() -> Result<()>,
) -> Result<()> {
    fleet.stop(ACTIONS)?;
    fleet.stop_all()?;
    for (name, port) in OWNERS.into_iter().zip(ports) {
        fleet.restart_existing(name, port, None, &[], false)?;
    }
    // Check every assigned copy before an authority can dispatch repairs.
    verify()?;
    fleet.restart_existing(ACTIONS, router.port(), None, shards, true)?;
    if repair_count(fleet, 3, 3)? != 0 {
        return Err("repair queue was not empty on strict reopen".into());
    }
    Ok(())
}

fn trial(root: &Path, service: &Path, bazel: &Path, jobs: u8, fleet: &mut Fleet<'_>) -> Result<()> {
    println!("Forge Cache   /   Bazel 7.6.1   /   two mirrored shards on one host");
    println!("Every build starts from a fresh output base and verifies six outputs.");
    let (first, mut original) = group(fleet, [OLD, "b", "c"])?;
    let (second, other) = group(fleet, ["d", "e", "f"])?;
    let mut shards = vec![triple(first), triple(second)];
    let router = fleet.start(ACTIONS, 0, None, &shards, true)?;
    let replay = Replay::new(root, bazel, router, jobs);
    health(fleet, ACTIONS, [first, second], 1, &[])?;
    let empty = cost::StorageCost::sample(root)?;
    let cold = build(&replay, fleet, "cold", &ALL)?;
    verify_cold(&cold)?;
    build(&replay, fleet, "warm", &[])?;
    let canary = Canary::open(router, &cold.artifacts["admin.bundle"])?;
    canary.check()?;

    fleet.stop(OLD)?;
    health(
        fleet,
        ACTIONS,
        [first, second],
        1,
        &[(first[0], "transport_error")],
    )?;
    println!("One storage process killed. Its volume will stay offline.");
    canary.check()?;
    build(&replay, fleet, "owner-down", &[])?;
    replay.edit("admin", "// admin version two from a teammate\n")?;
    let edited = build(&replay, fleet, "admin-edit", &CHANGED)?;
    let outputs = Outputs::observe(&cold, &edited)?;
    build(&replay, fleet, "edited-warm", &[])?;
    let pending = repair_count(fleet, 1, 2)?;
    if pending < 2 {
        return Err(format!(
            "expected at least two pending repairs across the cluster, observed {pending}"
        ));
    }
    println!("  Cluster-wide repair backlog: {pending}. Replacing the missing volume.");
    replace(root, fleet, &canary, first[0], &mut original)?;
    health(fleet, ACTIONS, [first, second], 2, &[])?;
    outputs.replaced(&original, &other)?;
    println!("Replacement verified. No pending repairs. Adding three empty owners.");
    let (third, added) = group(fleet, ["g", "h", "i"])?;
    let ports = std::array::from_fn(|i| [first, second, third][i / 3][i % 3]);
    let growth = serving(
        fleet,
        &canary,
        &["grow-live", ACTIONS, "2", "2", &triple(third)].map(str::to_owned),
    )?;
    let layout = fleet.maintenance(&["inspect-cluster".into(), ACTIONS.into()], 0)?;
    checks::growth(&growth, &layout, ports)?;
    shards.push(triple(third));
    outputs.expanded(&original, &other, &added)?;
    build(&replay, fleet, "expanded", &[])?;
    canary.check()?;
    drop(canary);
    println!("Three shards online. Stopping every process for a cold audit.");
    reopen(fleet, ports, router, &shards, || {
        outputs.expanded(&original, &other, &added)
    })?;
    build(&replay, fleet, "reopened", &[])?;
    hot::prove(
        root,
        service,
        router,
        [outputs.stationary[0], outputs.other[0], outputs.moving[2]],
    )?;
    fleet.snapshot()?;
    let total = cost::StorageCost::sample(root)?;
    println!("{}", total.summary(&empty)?);
    Ok(())
}
