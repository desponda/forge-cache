//! One online capacity addition shared by cooperative, local Linux edges.
//! The original layout continues to identify the same action shards. Only
//! CAS route selection changes. Both generations stay readable thereafter.
mod follow;
mod manifest;
mod state;
mod switch;

use super::{Placement, Result, Roster, capacity, layout::Layout};
use manifest::{decode, encode, parse_seal, seal};
use serde_json::{Value, json};
use sha2::{Sha256, digest::Output};
use state::State;
use std::{fs::TryLockError, path::Path, time::Duration};
pub(super) use switch::{Routes, Switch};
use tokio::time::{Instant, sleep};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Stage {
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
    capacity::expanded(&peers).await?.check(true)?;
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
    println!("{}", expected.report(map)?);
    Ok(())
}

pub(super) async fn command(name: &str, args: &[String]) -> Result<()> {
    if !cfg!(target_os = "linux") {
        return Err("disposable live growth requires Linux".into());
    }
    let [file, root, options @ ..] = args else {
        return Err("expected a live layout and a shared local state directory".into());
    };
    let path = Path::new(file);
    let root = Path::new(root);
    let map = Layout::load(path)?;
    if name == "disposable-live-init" && options.is_empty() {
        State::create(&map, root)?;
        return unchanged(path, &map);
    }
    let state = State::open(&map, root)?;
    match (name, options) {
        ("disposable-live-edge", [port]) => {
            follow::serve(map, path, state, super::parse_port(port)?).await
        }
        ("disposable-live-prepare", [entries]) => {
            let bytes = encode(&map, entries)?;
            let stage = decode(&map, &bytes)?;
            if state.phase(&map)? != Phase::Base {
                return Err("growth requires the original placement".into());
            }
            candidates(&stage).await?;
            unchanged(path, &map)?;
            state.prepare(&map, &bytes)?;
            report(&state, path, &map, &Phase::Prepared(stage)).await
        }
        ("disposable-live-activate", [hash]) => {
            let id = crate::parse_hash(hash)?;
            let Phase::Prepared(stage) = state.phase(&map)? else {
                return Err("expected a prepared growth plan".into());
            };
            if stage.id != id {
                return Err("expected the exact prepared stage digest".into());
            }
            candidates(&stage).await?;
            unchanged(path, &map)?;
            state.activate(&map, id)?;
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
            let mut owners = Roster::checked(map.blobs.clone())?.connect()?;
            if let Phase::Active(ref stage) = phase {
                owners.extend(switch::added_owners(stage, owners.first())?);
            }
            let sample = capacity::expanded(&owners).await?;
            unchanged(path, &map)?;
            if state.phase(&map)? != phase {
                return Err("placement changed during disposable capacity check".into());
            }
            println!(
                "{}",
                json!({"placement":phase.report(&map)?, "write_owners":sample.json})
            );
            sample.check(!flags.is_empty())?;
            Ok(())
        }
        _ => Err("invalid disposable live command or arguments".into()),
    }
}
