//! Online CAS growth across cooperative Linux edge processes. The original
//! layout identifies the action shards. Fixed roots can add capacity once,
//! rolling roots can expand repeatedly and replace fenced CAS slots.
mod fleet;
mod follow;
mod manifest;
#[cfg(test)]
mod path_cost;
mod paths;
mod receipts;
mod rolling;
mod state;
mod switch;

pub(super) const ROLLING_LIMIT: usize = 1024;
const APPEND_LIMIT: usize = 8;
const WIDE_HEAD_BYTES: usize = 80 * 1024;

use super::{
    Placement, Result, Roster, capacity,
    layout::{Layout, Profile},
};
use fleet::{Fleet, Identity};
use manifest::{decode, encode, seal};
use serde_json::{Value, json};
use sha2::{Sha256, digest::Output};
use state::State;
use std::{fs::TryLockError, path::Path, time::Duration};
pub(super) use switch::{Routes, Switch};
use tokio::time::{Instant, sleep};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Stage {
    // The sealed layout digest binds the profile. Never infer it from the new peers.
    profile: Profile,
    id: [u8; 32],
    added: Vec<(u16, [u8; 32])>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    Base,
    Prepared(Stage),
    Active(Stage),
}

impl Phase {
    fn stage(&self) -> Option<&Stage> {
        match self {
            Self::Base => None,
            Self::Prepared(stage) | Self::Active(stage) => Some(stage),
        }
    }

    fn report(&self, map: &Layout) -> Result<Value> {
        let old = Placement::initial(map.blobs.len())?;
        let moved = if let Some(stage) = self.stage() {
            let next = switch::placement(&old, stage)?;
            old.buckets()
                .iter()
                .zip(next.buckets())
                .filter(|(a, b)| a != b)
                .count()
        } else {
            0
        };
        let hex = |id| format!("{:x}", Output::<Sha256>::from(id));
        Ok(json!({
            "phase": match self {
                Self::Base => "base",
                Self::Prepared(_) => "prepared",
                Self::Active(_) => "active",
            },
            "base_sha256": hex(map.digest),
            "stage_sha256": self.stage().map(|stage| hex(stage.id)),
            "original_owners": map.blobs.len(),
            "target_owners": map.blobs.len() + self.stage().map_or(0, |s| s.added.len()),
            "moved_buckets": moved,
            "total_buckets": old.buckets().len(),
        }))
    }
}

fn unchanged(path: &Path, map: &Layout) -> Result<()> {
    if Layout::load(path)?.digest != map.digest {
        return Err("disposable live layout changed during operation".into());
    }
    Ok(())
}

async fn candidates(stage: &Stage) -> Result<()> {
    let peers = switch::added_owners(stage, None)?;
    stage.profile.check_peers(&peers).await?;
    capacity::expanded(&peers, stage.profile.large())
        .await?
        .check(true)?;
    Ok(())
}

// No polling in the request path. Before reporting a transition, take a
// momentary exclusive lock to prove that all old serving processes either
// installed the next view or exited. A late joiner reads durable state
// while holding its own guard before publishing a listener.
async fn observed(state: &State, phase: &Phase) -> Result<()> {
    let guard = match phase {
        Phase::Base => return Ok(()),
        Phase::Prepared(_) => state.lock_file()?,
        Phase::Active(_) => state.adoption()?,
    };
    wait_guard(state, guard).await
}

async fn wait_guard(state: &State, guard: std::fs::File) -> Result<()> {
    let until = Instant::now() + Duration::from_secs(3);
    loop {
        match guard.try_lock() {
            Ok(()) => return state.check(),
            Err(TryLockError::WouldBlock) if Instant::now() < until => {
                sleep(Duration::from_millis(20)).await;
            }
            Err(TryLockError::WouldBlock) => {
                return Err(
                    "published growth has unconfirmed edges, check disposable-live-status".into(),
                );
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
    }
}

async fn report(state: &State, path: &Path, map: &Layout, expected: &Phase) -> Result<()> {
    observed(state, expected).await?;
    unchanged(path, map)?;
    if state.phase(map)? != *expected {
        return Err("growth changed during observation, check disposable-live-status".into());
    }
    println!("{}", receipts::report(map, expected, state.fleet())?);
    Ok(())
}

pub(super) async fn command(name: &str, args: &[String]) -> Result<()> {
    if !cfg!(target_os = "linux") {
        return Err("disposable live growth requires Linux".into());
    }
    if name == "disposable-live-forecast" {
        return rolling::forecast::run(args);
    }
    let [file, root, options @ ..] = args else {
        return Err("expected a live layout and a shared local state directory".into());
    };
    let path = Path::new(file);
    let root = Path::new(root);
    let map = Layout::load(path)?;
    if map.profile.turnover()
        && name == "disposable-live-init"
        && !matches!(options, [flag, _] if flag == "--rolling")
    {
        return Err("turnover CAS growth requires --rolling enrollment".into());
    }
    match (name, options) {
        ("disposable-live-init", []) => {
            State::create(&map, root)?;
            return unchanged(path, &map);
        }
        ("disposable-live-init", [flag, count]) if flag == "--fleet" || flag == "--rolling" => {
            let member = Identity::new(count)?;
            if flag == "--rolling" {
                State::create_rolling(&map, root, &member)?;
            } else {
                State::create_member(&map, root, &member)?;
            }
            unchanged(path, &map)?;
            println!("{:x}", Output::<Sha256>::from(member.local));
            return Ok(());
        }
        ("disposable-live-id", []) => {
            let id = State::root_id(&map, root)?;
            unchanged(path, &map)?;
            println!("{:x}", Output::<Sha256>::from(id));
            return Ok(());
        }
        ("disposable-live-bind", [members]) => {
            let digest = State::bind(&map, root, members)?;
            unchanged(path, &map)?;
            println!("{:x}", Output::<Sha256>::from(digest));
            return Ok(());
        }
        _ => {}
    }
    let state = State::open(&map, root)?;
    if state.rolling() && name != "disposable-live-edge" {
        return rolling::command(&map, path, &state, name, options).await;
    }
    match (name, options) {
        ("disposable-live-edge", [port, flags @ ..]) => {
            let (pins, scratch) = match flags {
                [pins @ .., flag, dir] if flag == "--spool" => (pins, Some(Path::new(dir))),
                _ => (flags, None),
            };
            match (state.fleet(), pins) {
                (None, []) => {}
                (Some(fleet), [flag, expected])
                    if flag == "--fleet" && crate::parse_hash(expected)? == fleet.digest => {}
                _ => {
                    return Err("live edge requires the exact enrolled fleet, if configured".into());
                }
            }
            follow::serve(map, path, state, super::parse_port(port)?, scratch).await
        }
        ("disposable-live-prepare", [entries]) => {
            let bytes = state.plan(&map, entries)?;
            let stage = state.decode_stage(&map, &bytes)?;
            if state.phase(&map)? != Phase::Base {
                return Err("growth requires the original placement".into());
            }
            candidates(&stage).await?;
            unchanged(path, &map)?;
            state.prepare(&map, &bytes)?;
            report(&state, path, &map, &Phase::Prepared(stage)).await
        }
        ("disposable-live-verify", [hash, reports @ ..]) => {
            let fleet = state
                .fleet()
                .ok_or("verification requires an enrolled fleet")?;
            let Phase::Active(stage) = state.phase(&map)? else {
                return Err("verification requires an active placement".into());
            };
            if crate::parse_hash(hash)? != stage.id {
                return Err("expected the exact active stage digest".into());
            }
            receipts::require(&map, &stage, fleet, reports, true)?;
            report(&state, path, &map, &Phase::Active(stage)).await
        }
        ("disposable-live-activate", [hash, reports @ ..]) => {
            let id = crate::parse_hash(hash)?;
            let Phase::Prepared(stage) = state.phase(&map)? else {
                return Err("expected a prepared growth plan".into());
            };
            if stage.id != id {
                return Err("expected the exact prepared stage digest".into());
            }
            candidates(&stage).await?;
            unchanged(path, &map)?;
            state.activate(&map, id, reports)?;
            report(&state, path, &map, &Phase::Active(stage)).await
        }
        ("disposable-live-status", []) => {
            let phase = state.phase(&map)?;
            report(&state, path, &map, &phase).await
        }
        ("disposable-live-capacity", flags)
            if flags.is_empty() || matches!(flags, [flag] if flag == "--require-writable") =>
        {
            let phase = state.phase(&map)?;
            observed(&state, &phase).await?;
            let mut owners = map.profile.connect(&Roster::checked(map.blobs.clone())?)?;
            if let Phase::Active(ref stage) = phase {
                owners.extend(switch::added_owners(stage, owners.first())?);
            }
            let sample = capacity::expanded(&owners, map.profile.large()).await?;
            unchanged(path, &map)?;
            if state.phase(&map)? != phase {
                return Err("placement changed during disposable capacity check".into());
            }
            println!(
                "{}",
                json!({"placement":receipts::report(&map, &phase, state.fleet())?, "write_owners":sample.json})
            );
            sample.check(!flags.is_empty())?;
            Ok(())
        }
        _ => Err("invalid disposable live command or arguments".into()),
    }
}
