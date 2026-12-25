//! Replay real directory-output cache hits through one strict mirror group.
use crate::{evidence::Result, fleet::Fleet, runner::Replay, tree_fixture};
use std::path::Path;

#[path = "tree_recovery.rs"]
mod recovery;

const OWNERS: [&str; 3] = ["owner-0", "owner-1", "owner-2"];
const ROUTER: &str = "actions";

pub(super) fn run(root: &Path, owner: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    Replay::local(root, bazel, jobs).build_tree("control", || Ok(()))?;
    let mut fleet = Fleet::new(root, owner).with_directory_outputs();
    let result = scenario(&mut fleet, root, bazel, jobs);
    match (result, fleet.stop_all()) {
        (result, Ok(())) => result,
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }
}

fn scenario(fleet: &mut Fleet<'_>, root: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    let mut ports = [0; OWNERS.len()];
    for (name, port) in OWNERS.into_iter().zip(&mut ports) {
        *port = fleet.start(name, 0, None, &[], false)?.port();
    }
    let [a, b, c] = ports;
    let shards = [format!("{a},{b},{c}")];
    let router = fleet.start(ROUTER, 0, None, &shards, false)?;
    let replay = Replay::new(root, bazel, router, jobs);
    for phase in ["cold", "warm"] {
        replay.build_tree(phase, || fleet.snapshot().map(|_| ()))?;
    }
    tree_fixture::edit(root).map_err(|error| error.to_string())?;
    replay.build_tree("edit", || fleet.snapshot().map(|_| ()))?;

    // Kill and reap the old processes, then require the same persisted
    // identities, action receipt, volume directories and loopback ports.
    fleet.stop_all()?;
    let keys = recovery::action_keys(&root.join(ROUTER))?;
    for (name, port) in OWNERS.into_iter().zip(ports) {
        fleet.restart_existing(name, port, None, &[], false)?;
    }
    let reopened = fleet.restart_existing(ROUTER, router.port(), None, &shards, false)?;
    let replay = Replay::new(root, bazel, reopened, jobs);
    replay.build_tree("reopen", || fleet.snapshot().map(|_| ()))?;
    let directories = recovery::serving_actions(reopened, keys)?;
    fleet.stop_all()?;
    recovery::copies(root, &directories)
}
