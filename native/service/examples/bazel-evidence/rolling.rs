use crate::{
    evidence::{Report, Result},
    fleet::Fleet,
    runner::Replay,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddrV4,
    path::Path,
};

const ROUTER: &str = "actions";
const OWNERS: [&str; 6] = [
    "owner-0", "owner-1", "owner-2", "owner-3", "owner-4", "owner-5",
];
const ALL: &[&str] = &[
    ROUTER, OWNERS[0], OWNERS[1], OWNERS[2], OWNERS[3], OWNERS[4], OWNERS[5],
];
const DEGRADED: &[&str] = &[ROUTER, OWNERS[1], OWNERS[2], OWNERS[4], OWNERS[5]];
const STOPPED: [usize; 2] = [0, 3];
const BUNDLES: &[&str] = &["admin.bundle", "shop.bundle", "isolated.bundle"];
const INDEXES: &[&str] = &["admin.sources", "shop.sources", "isolated.sources"];
const LEAF: &[&str] = &["admin.bundle", "admin.sources"];
const SHARED: &[&str] = &[
    "admin.bundle",
    "shop.bundle",
    "admin.sources",
    "shop.sources",
];

pub(crate) fn run(root: &Path, owner: &Path, bazel: &Path, jobs: u8, rolling: bool) -> Result<()> {
    let mut fleet = Fleet::new(root, owner);
    let result = scenario(&mut fleet, root, bazel, jobs, rolling);
    let cleanup = fleet
        .stop_all()
        .and_then(|()| require_actors(&fleet.snapshot()?, &[]));
    match (result, cleanup) {
        (Ok(()), result) | (result, Ok(())) => result,
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }
}

fn scenario(
    fleet: &mut Fleet<'_>,
    root: &Path,
    bazel: &Path,
    jobs: u8,
    rolling: bool,
) -> Result<()> {
    let addresses = OWNERS
        .into_iter()
        .map(|name| fleet.start(name, 0, None, &[], false))
        .collect::<Result<Vec<_>>>()?;
    let shards: Vec<_> = addresses
        .as_chunks::<3>()
        .0
        .iter()
        .map(|triple| {
            triple
                .iter()
                .map(|address| address.port().to_string())
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect();
    let router = fleet.start(ROUTER, 0, None, &shards, rolling)?;
    if addresses
        .iter()
        .copied()
        .chain([router])
        .collect::<BTreeSet<_>>()
        .len()
        != ALL.len()
    {
        return Err("expected a distinct endpoint per cluster actor".into());
    }
    let replay = Replay::new(root, bazel, router, jobs);
    let build = |fleet: &mut Fleet<'_>, phase: &str, index, misses: &[&str], actors: &[&str]| {
        let mut check = || require_actors(&fleet.snapshot()?, actors);
        check().map_err(|error| format!("{phase}: {error}"))?;
        let report = replay.build(phase, index, misses, &mut check)?;
        check().map_err(|error| format!("{phase}: {error}"))?;
        if phase == "degraded-edit" {
            verify_edited_routes(&report)?;
        }
        crate::print_report(phase, report);
        Ok::<(), String>(())
    };

    build(fleet, "cold", false, BUNDLES, ALL)?;
    build(fleet, "warm", false, &[], ALL)?;
    build(fleet, "extended", true, INDEXES, ALL)?;
    build(fleet, "extended-warm", true, &[], ALL)?;
    replay.edit("admin", "// admin v2\n")?;
    build(fleet, "leaf", true, LEAF, ALL)?;
    replay.edit("shared", "// shared changed\n")?;
    build(fleet, "shared", true, SHARED, ALL)?;
    if !rolling {
        return Ok(());
    }

    for index in STOPPED {
        fleet.stop(OWNERS[index])?;
    }
    build(fleet, "degraded-warm", true, &[], DEGRADED)?;
    replay.edit("shared", "// shared offline edit\n")?;
    build(fleet, "degraded-edit", true, SHARED, DEGRADED)?;
    build(fleet, "degraded-edited-warm", true, &[], DEGRADED)?;

    for index in STOPPED {
        let prior = addresses[index];
        let reopened = fleet.start(OWNERS[index], prior.port(), None, &[], false)?;
        if reopened != prior {
            return Err(format!(
                "{} reopened at {reopened}, expected {prior}",
                OWNERS[index]
            ));
        }
    }
    build(fleet, "restarted-warm", true, &[], ALL)
}

fn require_actors(
    observed: &BTreeMap<String, Option<SocketAddrV4>>,
    expected: &[&str],
) -> Result<()> {
    let observed: BTreeSet<_> = observed.keys().map(String::as_str).collect();
    let expected: BTreeSet<_> = expected.iter().copied().collect();
    if observed != expected {
        return Err(format!(
            "expected active actors {expected:?}, saw {observed:?}"
        ));
    }
    Ok(())
}

fn verify_edited_routes(report: &Report) -> Result<()> {
    for (name, group) in [("admin.bundle", 1), ("shop.bundle", 0)] {
        let first_byte = report
            .artifacts
            .get(name)
            .and_then(|artifact| artifact.sha256.get(..2))
            .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            .ok_or_else(|| format!("degraded-edit: missing verified digest for {name}"))?;
        // The two equal-weight initial groups alternate 16-bit buckets.
        // Their group index is the low bit of the first digest byte.
        if first_byte % 2 != group {
            return Err(format!(
                "degraded-edit: {name} did not route to group {group}"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::Artifact;

    #[test]
    fn degraded_build_requires_the_exact_surviving_members() {
        let mut observed = BTreeMap::from([
            ("actions".into(), None),
            ("owner-1".into(), None),
            ("owner-2".into(), None),
            ("owner-4".into(), None),
            ("owner-5".into(), None),
        ]);
        assert!(require_actors(&observed, DEGRADED).is_ok());
        assert!(require_actors(&observed, ALL).is_err());
        observed.remove("owner-1");
        observed.insert("owner-0".into(), None);
        assert!(require_actors(&observed, DEGRADED).is_err());
        observed.remove("owner-0");
        observed.insert("owner-1".into(), None);
        observed.insert("owner-3".into(), None);
        assert!(require_actors(&observed, DEGRADED).is_err());
    }

    #[test]
    fn checks_both_verified_edited_bundles_against_their_expected_group() {
        let mut report = Report {
            hits: 2,
            misses: 4,
            artifacts: BTreeMap::from([
                (
                    "admin.bundle".into(),
                    Artifact {
                        bytes: 35,
                        sha256: "1dce8bf1107856763a55863f37fd1a637fdc8901a121043a28894890dff6bb73"
                            .into(),
                    },
                ),
                (
                    "shop.bundle".into(),
                    Artifact {
                        bytes: 43,
                        sha256: "0e6c3db077bef75f2d922b4582c97e263b0f2f15aab54a8447a6a4d4f76ea89c"
                            .into(),
                    },
                ),
            ]),
        };
        assert!(verify_edited_routes(&report).is_ok());
        let shop = report.artifacts.remove("shop.bundle").unwrap();
        assert!(verify_edited_routes(&report).is_err());
        let admin = report
            .artifacts
            .insert("admin.bundle".into(), shop)
            .unwrap();
        report.artifacts.insert("shop.bundle".into(), admin);
        assert!(verify_edited_routes(&report).is_err());
    }
}
