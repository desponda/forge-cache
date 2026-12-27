//! Opt-in action quota relief for the shared large-file profile.
//!
//! Drop only a mutable ActionResult. The output receipts, owner bytes and
//! repair tickets remain untouched, including for downloads following a hit.
use super::{Catalog, Role, growth, operations::Snapshot, record};
use serde_json::{Value, json};
use sha2::{Sha256, digest::Output};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};
use tonic::Status;

mod sample;
#[cfg(test)]
mod tests;

const USAGE: &str = "usage: forge-service quorum-action-pressure preview|once|watch CONFIG GENERATION PLACEMENT_REVISION";
const BAD_CUT: &str = "invalid pressure generation or placement revision";
const DEADLINE: Duration = Duration::from_secs(20);

struct Candidate {
    digest: record::Key,
    size: u64,
    revision: i64,
    charged: u64,
}

fn parse(args: &[String]) -> Result<(&str, &str, u64, i64), &'static str> {
    let [mode, file, generation, revision] = args else {
        return Err(USAGE);
    };
    if !matches!(mode.as_str(), "preview" | "once" | "watch") || file.is_empty() {
        return Err(USAGE);
    }
    let number = |s: &str| {
        s.parse::<u64>()
            .ok()
            .filter(|n| *n > 0 && n.to_string() == s)
            .ok_or(BAD_CUT)
    };
    Ok((
        mode,
        file,
        number(generation)?,
        i64::try_from(number(revision)?).map_err(|_| BAD_CUT)?,
    ))
}

fn needs_space(usage: record::Usage, draining: bool) -> bool {
    // Usage and limits are checked on decode and well below u64::MAX / 10.
    let high = |n: u64, limit: u64| {
        if draining {
            10 * n > 8 * limit
        } else {
            10 * n >= 9 * limit
        }
    };
    high(usage.actions, record::MAX_ACTIONS) || high(usage.action_bytes, record::MAX_ACTION_BYTES)
}

fn active(
    catalog: &Catalog,
    snapshot: &Snapshot,
    generation: u64,
    revision: i64,
) -> Result<(), Status> {
    let epoch = &snapshot.epoch;
    let routes = &epoch.routes;
    if !catalog.base.two_copy || !routes.current.large {
        return Err(Status::failed_precondition(
            "action pressure requires a shared large catalog",
        ));
    }
    if epoch.revision != revision
        || routes.current.generation != generation
        || routes.next.is_some()
        || routes.rebuilding().is_some()
    {
        return Err(Status::failed_precondition(
            "expected active action pressure placement changed",
        ));
    }
    Ok(())
}

impl Candidate {
    // A different writer may have relieved pressure, replaced this action or
    // changed placement. Fence the original usage snapshot as well as the row
    // and CONFIG, even if the current counts or bytes happen to match.
    async fn retire(
        &self,
        catalog: &Catalog,
        snapshot: &Snapshot,
        usage: record::Usage,
    ) -> Result<bool, Status> {
        catalog
            .client
            .retire_action(
                (&snapshot.epoch.bytes, snapshot.epoch.revision),
                (self.digest, self.size, self.revision),
                (usage, snapshot.revision),
                catalog.base.striped,
            )
            .await
    }
}

pub(super) async fn tick(
    catalog: &Catalog,
    mode: &str,
    generation: u64,
    revision: i64,
    draining: bool,
    cursor: &mut Option<Vec<u8>>,
) -> Result<(Value, bool), Status> {
    let snapshot = catalog.snapshot(&[]).await?;
    active(catalog, &snapshot, generation, revision)?;
    let usage = snapshot.usage;
    let mut report = json!({
        "schema": "forge-action-pressure-v1", "mode": mode,
        "generation": generation, "placement_revision": revision,
        "usage_revision": snapshot.revision, "actions": usage.actions,
        "action_bytes": usage.action_bytes, "sampled": 0,
        "decision": "idle", "candidate": null,
    });
    if !needs_space(usage, mode == "watch" && draining) {
        return Ok((report, false));
    }
    let mut start = None;
    let after = if mode == "watch" { cursor } else { &mut start };
    let (row, sampled) = sample::choose(catalog, &snapshot, after).await?;
    let after = usage.retire_action(row.charged)?;
    report["sampled"] = json!(sampled);
    report["candidate"] = json!({
        "sha256": format!("{:x}", Output::<Sha256>::from(row.digest)),
        "size": row.size, "mod_revision": row.revision, "charged_bytes": row.charged,
    });
    let mut next = false;
    let decision = match mode {
        "preview" => "candidate",
        "once" | "watch" => {
            if row.retire(catalog, &snapshot, after).await? {
                next = needs_space(after, true);
                "retired"
            } else {
                // A failed compare proves this attempt did not write. A
                // transport error above is ambiguous and ends the process.
                next = true;
                "conflict"
            }
        }
        _ => return Err(Status::invalid_argument(USAGE)),
    };
    report["decision"] = json!(decision);
    Ok((report, mode == "watch" && next))
}

pub(crate) async fn run(args: &[String]) -> Result<(), Box<dyn Error>> {
    let (mode, file, generation, revision) = parse(args)?;
    let catalog =
        tokio::time::timeout(DEADLINE, growth::open(file, Role::ActionPressure)).await??;
    let mut draining = false;
    // The position is only a sampling hint. No revision, victim, charge
    // or authority to mutate the next cut crosses this boundary.
    let mut cursor = None;
    loop {
        let (report, next) = tokio::time::timeout(
            DEADLINE,
            tick(&catalog, mode, generation, revision, draining, &mut cursor),
        )
        .await
        .map_err(|_| "action pressure timed out, inspect fresh inventory before continuing")??;
        writeln!(io::stdout().lock(), "{report}")?;
        if mode != "watch" {
            if report["decision"] == "conflict" {
                return Err("action pressure compare failed, sample again".into());
            }
            return Ok(());
        }
        draining = next;
        // No catch-up ticks or background work in a router. Backpressure on
        // the output pipe and slow voters can only reduce the retirement rate.
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
