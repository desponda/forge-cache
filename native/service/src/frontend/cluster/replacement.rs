//! Bounded index evidence for replacing one unavailable local CAS owner.

mod authority;
pub(super) mod copy;
pub(super) use authority::reopen_authority;
mod envelope;
pub(super) use envelope::{AuthorityMembership, PlacementLease};
pub(super) mod verification;

use super::{
    Frontend, action_pin, connect_owner,
    members::{Members, lock},
    placement::Placement,
    read_layout, repair_status, union,
};
use crate::{incoming, parse_hash};
use serde_json::{Value, json};
use sha2::{Digest, Sha256, digest::Output};
use std::{
    error::Error,
    future::Future,
    io::{self, Write},
    net::Ipv4Addr,
    path::Path,
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Key = [u8; 32];
const DEADLINE: Duration = Duration::from_secs(2);

struct Cursor(Sha256);

impl Cursor {
    fn new(membership: &[u8], missing: u16) -> Self {
        Self(
            Sha256::new()
                .chain_update(b"forge-replacement-preflight-v1\0")
                .chain_update(membership)
                .chain_update(missing.to_le_bytes()),
        )
    }

    fn encode(&self, key: Key) -> String {
        let check = self.0.clone().chain_update(key).finalize();
        format!("{check:x}:{:x}", Output::<Sha256>::from(key))
    }

    fn after(&self, cursor: &str) -> Result<Option<Key>> {
        if cursor == "start" {
            return Ok(None);
        }
        let error = "invalid replacement cursor for this membership or missing owner";
        let (_, hash) = cursor.split_once(':').ok_or(error)?;
        let key = parse_hash(hash).map_err(|_| error)?;
        if self.encode(key) != cursor {
            return Err(error.into());
        }
        Ok(Some(key))
    }
}

#[derive(Default)]
struct Volume {
    rows: usize,
    logical_bytes: u64,
}

impl Volume {
    fn add(&mut self, size: u64) -> Result<()> {
        self.logical_bytes = self
            .logical_bytes
            .checked_add(size)
            .ok_or("replacement byte count overflow")?;
        self.rows += 1;
        Ok(())
    }

    fn json(&self) -> Value {
        json!({"rows": self.rows, "logical_bytes": self.logical_bytes})
    }
}

#[derive(Default)]
struct Summary {
    observed: Volume,
    both: Volume,
    only: [Volume; 2],
    historical_rows: usize,
}

fn summarize(
    page: &union::Observation,
    group: usize,
    current: &Placement,
    previous: &[Placement],
) -> Result<Summary> {
    let mut summary = Summary::default();
    for &(key, size, presence) in &page.rows {
        if current.route(&key) != group {
            if !previous
                .iter()
                .any(|placement| placement.route(&key) == group)
            {
                return Err("unexpected inventory row on replacement source group".into());
            }
            summary.historical_rows += 1;
            continue;
        }
        let total = match presence {
            [Some(true), Some(true), None] => &mut summary.both,
            [Some(true), Some(false), None] => &mut summary.only[0],
            [Some(false), Some(true), None] => &mut summary.only[1],
            _ => return Err("invalid survivor presence evidence".into()),
        };
        total.add(size)?;
        summary.observed.add(size)?;
    }
    Ok(summary)
}

async fn require_refused(port: u16) -> Result<()> {
    match TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await {
        Ok(_) => Err("selected missing owner has a listening endpoint".into()),
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => Ok(()),
        Err(error) => Err(format!(
            "cannot establish whether missing port {port} refuses connections: {error}"
        )
        .into()),
    }
}

async fn while_missing<T>(port: u16, observe: impl Future<Output = Result<T>>) -> Result<T> {
    require_refused(port).await?;
    let observation = observe.await?;
    // A supervisor can restart the missing owner during survivor reads.
    require_refused(port).await?;
    Ok(observation)
}

pub(crate) async fn run(
    dir: &str,
    authority_port: u16,
    generation: u64,
    missing: u16,
    max_rows: usize,
    cursor: &str,
) -> Result<()> {
    if !(1..=union::ROWS).contains(&max_rows) {
        return Err("expected 1..128 replacement inventory rows".into());
    }
    let root = Path::new(dir);
    let guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::snapshot(root, &base)?;
    if members.generation != generation {
        return Err("replacement generation changed".into());
    }
    let groups = members.ports(&base)?;
    super::check_ports(&groups, authority_port, authority_port, None)?;
    if authority_port == 0 {
        return Err("expected a nonzero live action authority port".into());
    }
    let (group, slot) = groups
        .iter()
        .enumerate()
        .find_map(|(group, ports)| {
            ports
                .iter()
                .position(|&port| port == missing)
                .map(|slot| (group, slot))
        })
        .ok_or("missing owner port is outside committed membership")?;
    let scope = Cursor::new(&members.encode(&base)?, missing);
    let after = scope.after(cursor)?;
    let placements = members.placements(&base)?;
    let (current, previous) = placements
        .split_last()
        .ok_or("missing replacement placement")?;

    let [a, b] = [[1, 2], [0, 2], [0, 1]][slot];
    let [a_port, b_port] = [groups[group][a], groups[group][b]];
    let peer = |port, slot| -> Result<Frontend> {
        let mut peer = Frontend::new(connect_owner(port)?, false);
        peer.replica = Some(incoming::member_header(&members.ids[group * 3 + slot]));
        Ok(peer)
    };
    let a_peer = peer(a_port, a)?;
    let b_peer = peer(b_port, b)?;
    let pin = action_pin(root, &base, &members, authority_port)?;
    // The same-UID authority socket confirms the live route, including the
    // pinned identities. Both refusal probes share the observation deadline.
    let ((), page) = timeout(
        DEADLINE,
        while_missing(missing, async {
            tokio::try_join!(
                repair_status::confirm(root, &pin),
                union::survivors([&a_peer, &b_peer], after, max_rows)
            )
        }),
    )
    .await
    .map_err(|_| "replacement preflight timed out")??;
    drop(guard);

    let summary = summarize(&page, group, current, previous)?;
    let next = if page.more {
        scope.encode(
            page.rows
                .last()
                .ok_or("replacement inventory made no progress")?
                .0,
        )
    } else {
        "done".into()
    };
    let [a_only, b_only] = summary.only;
    let report = json!({
        "version": 1,
        "inventory": "live_survivor_metadata",
        "generation": generation,
        "group": group,
        "missing_port": missing,
        "missing_probe": "connection_refused",
        "scanned_rows": page.rows.len(),
        "historical_rows": summary.historical_rows,
        "observed": summary.observed.json(),
        "on_both_survivors": summary.both.json(),
        "survivors": [
            {"port": a_port, "only": a_only.json()},
            {"port": b_port, "only": b_only.json()},
        ],
        "disagreement_rows": a_only.rows + b_only.rows,
        "truncated": page.more,
        "next_cursor": next,
        "snapshot": false,
        "payloads_verified": false,
    });
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(all(test, not(feature = "guest-lab")))]
mod mask_tests;
