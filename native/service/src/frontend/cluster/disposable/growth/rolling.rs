//! The immutable layout still identifies the action stores. An operator
//! advances one shared CAS roster by collecting a report from each root.
//! There is no consensus service or remote dependency in the request path.
mod epoch;
pub(super) mod watch;
use super::{
    Fleet, Layout, Result, State, capacity, large, receipts, switch, unchanged, wait_guard,
};
use crate::migration::Profile;
pub(super) use epoch::Epoch;
use epoch::{Change, Id, hex};
use serde_json::{Value, json};
use std::path::Path;

struct Control<'a> {
    map: &'a Layout,
    path: &'a Path,
    state: &'a State,
    fleet: &'a Fleet,
}

impl Control<'_> {
    fn receipt(&self, epoch: &Epoch, root: Id) -> Value {
        self.describe(epoch, root, false)
    }

    fn describe(&self, epoch: &Epoch, root: Id, include_roster: bool) -> Value {
        let mut value = json!({
            "base_sha256":hex(self.map.digest),
            "fleet_sha256":hex(self.fleet.digest),
            "root_id":hex(root),
            "proposal_root":hex(self.fleet.roots[0]),
            "phase":epoch.phase(),
            "generation":epoch.generation,
            "parent_sha256":hex(epoch.parent),
            "head_sha256":hex(epoch.id(self.map,self.fleet)),
            "change":match epoch.change {
                Change::Initial=>"initial",
                Change::Append=>"append",
                Change::Replace {..}=>"replace",
            },
            "replaced_slot":match epoch.change {
                Change::Replace {slot,..}=>Some(slot),
                _=>None,
            },
        });
        if !include_roster && epoch.owners.len() > crate::frontend::cluster::placement::MAX_GROUPS {
            // HEAD already binds the ordered roster and served widths.
            value["cas_count"] = json!(epoch.owners.len());
        } else {
            value["cas"] = json!(
                epoch
                    .owners
                    .iter()
                    .map(|&(port, pin)| format!("{port}={}", hex(pin)))
                    .collect::<Vec<_>>()
            );
        }
        value
    }

    fn require(&self, epoch: &Epoch, head: &str, reports: &[String]) -> Result<()> {
        if head != hex(epoch.id(self.map, self.fleet)) {
            return Err("expected the current rolling CAS head".into());
        }
        let mut active = epoch.clone();
        active.prepared = false;
        let expected = self
            .fleet
            .roots
            .iter()
            .map(|&root| {
                let active_line = format!("{}\n", self.receipt(&active, root));
                let prepared = epoch
                    .prepared
                    .then(|| format!("{}\n", self.receipt(epoch, root)));
                (active_line, prepared)
            })
            .collect();
        receipts::compare(expected, reports)
    }

    // A report from every root proves the previous state, but those
    // reports alone could authorize two different successors. Only the
    // lowest enrolled ID can durably choose one. All other roots must
    // supply that exact prepared proposal as their final argument.
    fn proposal(
        &self,
        current: &Epoch,
        head: &str,
        reports: &[String],
        next: Epoch,
    ) -> Result<Option<Epoch>> {
        let first = self.fleet.roots[0];
        let active = if self.fleet.local == first {
            reports
        } else {
            let (proposal, active) = reports.split_last().ok_or("expected a prepared proposal")?;
            receipts::compare(
                vec![(format!("{}\n", self.receipt(&next, first)), None)],
                std::slice::from_ref(proposal),
            )?;
            active
        };
        self.require(current, head, active)?;
        Ok(Some(next))
    }

    fn confirm(&self, expected: &Epoch) -> Result<()> {
        unchanged(self.path, self.map)?;
        if self.state.current(self.map)?.0 != *expected {
            return Err("CAS roster changed during observation".into());
        }
        Ok(())
    }

    async fn observed(&self, epoch: &Epoch) -> Result<()> {
        wait_guard(self.state, self.state.guard(!epoch.prepared)?).await?;
        self.confirm(epoch)
    }

    async fn transition(&self, current: &Epoch, next: &Epoch, fenced: Option<&str>) -> Result<()> {
        let candidates = match next.change {
            Change::Initial => return Err("cannot stage the initial roster".into()),
            Change::Append => &next.owners[next.before_append()..],
            Change::Replace { slot, .. } => &next.owners[slot..=slot],
        };
        let mut reachable = candidates.to_vec();
        if let Some(requested) = fenced {
            if (next.prepared && self.fleet.local == self.fleet.roots[0])
                || requested != hex(next.id(self.map, self.fleet))
            {
                return Err(
                    "fenced completion requires an exact, already selected proposal".into(),
                );
            }
            // The operator must have fenced the failed store. Refuse to
            // relax any observation of a reachable server, including a
            // different member at the same address. An indeterminate
            // connection is also an error. No request is retried here.
            reachable.clear();
            for &member in candidates {
                let dial =
                    tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, member.0));
                match tokio::time::timeout(std::time::Duration::from_millis(300), dial).await? {
                    Ok(_) => reachable.push(member),
                    Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {}
                    Err(error) => return Err(error.into()),
                }
            }
            if reachable.len() == candidates.len() {
                return Err("no fenced CAS candidate".into());
            }
        }
        if !reachable.is_empty() {
            verify_destinations(&reachable, next.prepared, self.map.large).await?;
        }
        unchanged(self.path, self.map)?;
        self.state.commit(self.map, current, next)
    }
}

async fn verify_destinations(
    members: &[epoch::Member],
    require_empty: bool,
    large: bool,
) -> Result<()> {
    let candidates = switch::connect_members(members, None, large)?;
    let profile = if large {
        // These fresh CLI peers share one unary pool. Capabilities take
        // a permit immediately, so do not race a whole append against
        // that smaller pool. Queue time counts toward the probe budget.
        let width = candidates
            .first()
            .ok_or("missing CAS candidate")?
            .unary
            .available_permits()
            .max(1);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        for group in candidates.chunks(width) {
            tokio::time::timeout_at(deadline, large::check_peers(group)).await??;
        }
        Profile::Large
    } else {
        Profile::Standard
    };
    for reading in capacity::probe(&candidates, profile).await? {
        let sample = reading.map_err(|_| "could not confirm pinned CAS candidate")?;
        if !sample.segment_writable {
            return Err("CAS candidate is not writable".into());
        }
        // Once every root is prepared another root can have already
        // published writes to this owner before our own activation.
        if require_empty
            && (sample.committed_end_bytes != 0
                || sample.reserved_tail_bytes != 0
                || sample.action_result_bytes != 0
                || [&sample.bytes, &sample.objects, &sample.parts]
                    .iter()
                    .any(|q| q.as_ref().is_none_or(|q| q.used != 0)))
        {
            return Err("expected an empty CAS candidate".into());
        }
    }
    Ok(())
}

pub(super) async fn command(
    map: &Layout,
    path: &Path,
    state: &State,
    name: &str,
    args: &[String],
) -> Result<()> {
    let fleet = state
        .fleet()
        .ok_or("rolling operations require a bound fleet")?;
    let control = Control {
        map,
        path,
        state,
        fleet,
    };
    let (current, _) = state.current(map)?;
    let (args, fenced) = match args {
        [args @ .., flag, head]
            if flag == "--finish-fenced"
                && matches!(
                    name,
                    "disposable-live-activate"
                        | "disposable-live-prepare"
                        | "disposable-live-replace"
                ) =>
        {
            (args, Some(head.as_str()))
        }
        _ => (args, None),
    };
    let next = match (name, args) {
        ("disposable-live-status", []) => None,
        ("disposable-live-status", [flag]) if flag == "--roster" => {
            // The diagnostic is local even when a failed owner cannot be probed.
            // A distinct envelope prevents accidental use as an adoption receipt.
            control.confirm(&current)?;
            let row = control.describe(&current, fleet.local, true);
            println!("{}", json!({"roster":row}));
            return Ok(());
        }
        ("disposable-live-verify", [head, reports @ ..]) if !current.prepared => {
            control.require(&current, head, reports)?;
            None
        }
        ("disposable-live-prepare", [head, entries, reports @ ..]) if !current.prepared => control
            .proposal(
                &current,
                head,
                reports,
                current.append(map, fleet, entries)?,
            )?,
        ("disposable-live-replace", [head, slot, old, entry, reports @ ..])
            if !current.prepared =>
        {
            control.proposal(
                &current,
                head,
                reports,
                current.replace(map, fleet, slot, old, entry)?,
            )?
        }
        ("disposable-live-activate", [head, reports @ ..]) if current.prepared => {
            control.require(&current, head, reports)?;
            let mut active = current.clone();
            active.prepared = false;
            Some(active)
        }
        ("disposable-live-capacity", flags)
            if flags.is_empty() || matches!(flags,[f] if f=="--require-writable") =>
        {
            control.observed(&current).await?;
            // Include candidates in the read inventory. Never claim full
            // write readiness while a slot is blocked or routing is split.
            let peers = switch::connect_members(&current.owners, None, map.large)?;
            let sample = capacity::expanded(&peers, map.large).await?;
            control.confirm(&current)?;
            println!(
                "{}",
                json!({"placement":control.receipt(&current,fleet.local), "read_owners":sample.json})
            );
            if current.prepared && !flags.is_empty() {
                return Err("rolling CAS transition pending".into());
            }
            sample.check(!flags.is_empty())?;
            return Ok(());
        }
        _ => return Err("invalid rolling CAS command, phase or arguments".into()),
    };
    let expected = if let Some(next) = next {
        control.transition(&current, &next, fenced).await?;
        next
    } else {
        current
    };
    control.observed(&expected).await?;
    println!("{}", control.receipt(&expected, fleet.local));
    Ok(())
}

#[cfg(test)]
mod tests;
