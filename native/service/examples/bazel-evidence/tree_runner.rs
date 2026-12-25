//! Replay real directory-output cache hits through strict mirror groups.
use crate::{evidence::Result, fleet::Fleet, runner::Replay, tree_fixture};
use std::path::Path;

#[path = "tree_recovery.rs"]
mod recovery;

const OWNERS: [&str; 6] = [
    "owner-0", "owner-1", "owner-2", "owner-3", "owner-4", "owner-5",
];
const ROUTER: &str = "actions";

pub(super) fn run(root: &Path, owner: &Path, bazel: &Path, jobs: u8, sharded: bool) -> Result<()> {
    Replay::local(root, bazel, jobs).build_tree("control", || Ok(()))?;
    let mut fleet = Fleet::new(root, owner).with_directory_outputs();
    let result = scenario(&mut fleet, root, bazel, jobs, sharded);
    match (result, fleet.stop_all()) {
        (result, Ok(())) => result,
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }
}

fn scenario(
    fleet: &mut Fleet<'_>,
    root: &Path,
    bazel: &Path,
    jobs: u8,
    sharded: bool,
) -> Result<()> {
    let owners = if sharded { &OWNERS[..] } else { &OWNERS[..3] };
    let mut ports = Vec::with_capacity(owners.len());
    for &name in owners {
        ports.push(fleet.start(name, 0, None, &[], false)?.port());
    }
    let shards: Vec<_> = ports
        .as_chunks::<3>()
        .0
        .iter()
        .map(|[a, b, c]| format!("{a},{b},{c}"))
        .collect();
    let router = fleet.start(ROUTER, 0, None, &shards, false)?;
    let replay = Replay::new(root, bazel, router, jobs);
    for phase in ["cold", "warm"] {
        replay.build_tree(phase, || fleet.snapshot().map(|_| ()))?;
    }
    tree_fixture::edit(root).map_err(|error| error.to_string())?;
    replay.build_tree("edit", || fleet.snapshot().map(|_| ()))?;

    // Reap the original processes before opening any offline stores.
    fleet.stop_all()?;
    let action_root = root.join(ROUTER);
    let keys = recovery::action_keys(&action_root)?;
    let before = if sharded {
        let directories = recovery::stored_actions(&action_root, &keys)?;
        recovery::sharded_copies(root, &directories, "before-reopen")?;
        Some(directories)
    } else {
        None
    };
    for (&name, port) in owners.iter().zip(ports) {
        fleet.restart_existing(name, port, None, &[], false)?;
    }
    let reopened = fleet.restart_existing(ROUTER, router.port(), None, &shards, false)?;
    let replay = Replay::new(root, bazel, reopened, jobs);
    replay.build_tree("reopen", || fleet.snapshot().map(|_| ()))?;
    let directories = recovery::serving_actions(reopened, keys)?;
    fleet.stop_all()?;
    if let Some(before) = before {
        if directories != before {
            return Err("reopened router served different directory outputs".into());
        }
        recovery::sharded_copies(root, &directories, "after-reopen")
    } else {
        recovery::copies(root, &directories)
    }
}
