//! Replay the verified Bazel corpus through an offline mirror replacement.
use crate::{
    evidence::{Report, Result},
    fleet::Fleet,
    rebuild::{verify_cold, verify_health, verify_rebuilt},
    runner::Replay,
};
use std::{
    collections::BTreeSet,
    fs::DirBuilder,
    io::{self, Write},
    os::unix::fs::DirBuilderExt,
    path::Path,
};

const OWNERS: [&str; 6] = [
    "owner-0", "owner-1", "owner-2", "owner-3", "owner-4", "owner-5",
];
const ROUTER: &str = "actions";
const REPLACEMENT: &str = "replacement";
const COLD: &[&str] = &[
    "admin.bundle",
    "admin.sources",
    "isolated.bundle",
    "isolated.sources",
    "shop.bundle",
    "shop.sources",
];
const EDITED: &[&str] = &["admin.bundle", "admin.sources"];

pub(crate) fn run(root: &Path, owner: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    let mut fleet = Fleet::new(root, owner);
    let result = scenario(root, bazel, jobs, &mut fleet);
    let cleanup = fleet.stop_all();
    match (result, cleanup) {
        (Ok(()), other) | (other, Ok(())) => other,
        (Err(err), Err(cleanup)) => Err(format!("{err}; cleanup failed: {cleanup}")),
    }
}

fn scenario(root: &Path, bazel: &Path, jobs: u8, fleet: &mut Fleet<'_>) -> Result<()> {
    let [retired, survivor_a, survivor_b, other_a, other_b, other_c] = OWNERS;
    let unaffected = [other_a, other_b, other_c];
    let degraded = [ROUTER, survivor_a, survivor_b, other_a, other_b, other_c];
    let original = [
        ROUTER, retired, survivor_a, survivor_b, other_a, other_b, other_c,
    ];
    let rebuilt = [
        ROUTER,
        REPLACEMENT,
        survivor_a,
        survivor_b,
        other_a,
        other_b,
        other_c,
    ];
    let replacement_only = [ROUTER, REPLACEMENT, other_a, other_b, other_c];

    let mut ports = [0; 6];
    for (name, port) in OWNERS.into_iter().zip(&mut ports) {
        *port = fleet.start(name, 0, None, &[], false)?.port();
    }
    let [lost_port, a, b, c, d, e] = ports;
    let groups = [[lost_port, a, b], [c, d, e]];
    let shards = groups.map(|[a, b, c]| format!("{a},{b},{c}"));
    let actions = path_arg(&root.join(ROUTER))?;
    let router = fleet.start(ROUTER, 0, None, &shards, false)?;
    let replay = Replay::new(root, bazel, router, jobs);

    health(fleet, &actions, groups, 1, &[])?;
    let cold = build(&replay, fleet, "rebuild-cold", &original, COLD)?;
    verify_cold(&cold)?;
    build(&replay, fleet, "rebuild-warm", &original, &[])?;

    fleet.stop(retired)?;
    health(
        fleet,
        &actions,
        groups,
        1,
        &[(lost_port, "transport_error")],
    )?;
    build(&replay, fleet, "rebuild-loss-warm", &degraded, &[])?;

    for name in [ROUTER, survivor_a, survivor_b] {
        fleet.stop(name)?;
    }
    require_actors(fleet, &unaffected)?;
    let destination = root.join(REPLACEMENT);
    DirBuilder::new()
        .mode(0o700)
        .create(&destination)
        .map_err(|err| format!("create {}: {err}", destination.display()))?;
    let stdout = fleet.maintenance(
        &[
            "rebuild".into(),
            actions.clone(),
            lost_port.to_string(),
            path_arg(&root.join(survivor_a))?,
            path_arg(&root.join(survivor_b))?,
            path_arg(&destination)?,
        ],
        0,
    )?;
    verify_rebuilt(&stdout)?;
    let mut output = io::stdout().lock();
    writeln!(output, "{}", stdout.trim())
        .and_then(|()| output.flush())
        .map_err(|err| format!("write rebuild receipt: {err}"))?;
    drop(output);
    require_actors(fleet, &unaffected)?;

    restart(fleet, survivor_a, a, &[])?;
    restart(fleet, survivor_b, b, &[])?;
    // The old bytes are still present at this port. The catalog must refuse
    // the retired owner's identity before the replacement comes online.
    restart(fleet, retired, lost_port, &[])?;
    health(
        fleet,
        &actions,
        groups,
        2,
        &[(lost_port, "identity_mismatch")],
    )?;
    fleet.stop(retired)?;
    restart(fleet, REPLACEMENT, lost_port, &[])?;
    health(fleet, &actions, groups, 2, &[])?;
    restart(fleet, ROUTER, router.port(), &shards)?;

    // A fresh output base must get all five shard-zero outputs from this
    // one owner. An execution fallback or a cache hit with wrong bytes fails.
    for name in [survivor_a, survivor_b] {
        fleet.stop(name)?;
    }
    health(
        fleet,
        &actions,
        groups,
        2,
        &[(a, "transport_error"), (b, "transport_error")],
    )?;
    build(
        &replay,
        fleet,
        "rebuild-replacement-only-warm",
        &replacement_only,
        &[],
    )?;

    fleet.stop(ROUTER)?;
    restart(fleet, survivor_a, a, &[])?;
    restart(fleet, survivor_b, b, &[])?;
    health(fleet, &actions, groups, 2, &[])?;
    restart(fleet, ROUTER, router.port(), &shards)?;
    replay.edit("admin", "// admin v2\n")?;
    let edited = build(&replay, fleet, "rebuild-edited", &rebuilt, EDITED)?;
    verify_edited(&cold, &edited)?;
    build(&replay, fleet, "rebuild-edited-warm", &rebuilt, &[])?;
    Ok(())
}

fn path_arg(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("replacement path is not UTF-8: {}", path.display()))
}

fn restart(fleet: &mut Fleet<'_>, name: &str, port: u16, shards: &[String]) -> Result<()> {
    let address = fleet.start(name, port, None, shards, false)?;
    if address.port() != port {
        return Err(format!(
            "{name} reopened on {address}, expected port {port}"
        ));
    }
    Ok(())
}

pub(super) fn health(
    fleet: &mut Fleet<'_>,
    actions: &str,
    groups: [[u16; 3]; 2],
    generation: u64,
    failures: &[(u16, &str)],
) -> Result<()> {
    let code = i32::from(!failures.is_empty());
    let stdout = fleet.maintenance(&["cluster-health".into(), actions.into()], code)?;
    verify_health(code, &stdout, groups, generation, failures)
}

fn require_actors(fleet: &mut Fleet<'_>, expected: &[&str]) -> Result<()> {
    let snapshot = fleet.snapshot()?;
    let actual: BTreeSet<_> = snapshot.keys().map(String::as_str).collect();
    let expected: BTreeSet<_> = expected.iter().copied().collect();
    if actual != expected {
        return Err(format!(
            "wrong running services: got {actual:?}, expected {expected:?}"
        ));
    }
    Ok(())
}

fn build(
    replay: &Replay<'_>,
    fleet: &mut Fleet<'_>,
    phase: &str,
    actors: &[&str],
    misses: &[&str],
) -> Result<Report> {
    require_actors(fleet, actors)?;
    let report = replay.build(phase, true, misses, || require_actors(fleet, actors))?;
    require_actors(fleet, actors)?;
    Ok(report)
}

fn verify_edited(cold: &Report, edited: &Report) -> Result<()> {
    let before: BTreeSet<_> = cold
        .artifacts
        .values()
        .map(|artifact| &artifact.sha256)
        .collect();
    for name in EDITED {
        let artifact = edited
            .artifacts
            .get(*name)
            .ok_or_else(|| format!("edited build omitted {name}"))?;
        let first = artifact
            .sha256
            .get(..2)
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if before.contains(&artifact.sha256) || !first.is_some_and(|byte| byte % 2 == 0) {
            return Err(format!(
                "edited {name} must be a new shard-zero output, got {}",
                artifact.sha256
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::Artifact;

    fn report(items: &[(&str, u8)]) -> Report {
        Report {
            hits: 0,
            misses: 0,
            artifacts: items
                .iter()
                .map(|(name, byte)| {
                    (
                        name.to_string(),
                        Artifact {
                            bytes: 1,
                            sha256: format!("{byte:02x}").repeat(32),
                        },
                    )
                })
                .collect(),
        }
    }

    #[test]
    fn edited_outputs_must_both_be_novel_and_assigned_to_shard_zero() {
        let cold = report(&[
            ("admin.bundle", 2),
            ("admin.sources", 4),
            ("shop.sources", 6),
        ]);
        assert!(
            verify_edited(
                &cold,
                &report(&[("admin.bundle", 8), ("admin.sources", 10)])
            )
            .is_ok()
        );
        for invalid in [
            report(&[("admin.bundle", 8)]),
            report(&[("admin.bundle", 8), ("admin.sources", 3)]),
            report(&[("admin.bundle", 8), ("admin.sources", 6)]),
        ] {
            assert!(verify_edited(&cold, &invalid).is_err());
        }
    }
}
