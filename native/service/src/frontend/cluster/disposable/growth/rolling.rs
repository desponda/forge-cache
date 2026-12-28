//! The immutable layout still identifies the action stores. An operator
//! advances one shared CAS roster by collecting a report from each root.
//! There is no consensus service or remote dependency in the request path.
mod epoch;
pub(super) mod forecast;
pub(super) mod watch;
use super::{
    Fleet, Layout, Profile, Result, State, capacity, receipts, switch, unchanged, wait_guard,
};
use crate::migration;
pub(super) use epoch::Epoch;
use epoch::{Change, Id, Member, hex};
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

    // Check a single bounded append tranche without publishing a proposal.
    // The companion checks the complete ordered tail and revalidates all
    // roots before creating its journal.
    async fn check_destinations(
        &self,
        current: &Epoch,
        head: &str,
        entries: &str,
        probe: impl AsyncFnOnce(&[Member], bool, Profile) -> Result<()>,
    ) -> Result<()> {
        if current.prepared || head != hex(current.id(self.map, self.fleet)) {
            return Err("destination check requires the exact active rolling CAS head".into());
        }
        let proposal = current.append(self.map, self.fleet, entries)?;
        self.confirm(current)?;
        probe(
            &proposal.owners[current.owners.len()..],
            true,
            self.map.profile,
        )
        .await?;
        self.confirm(current)
    }

    async fn capacity_page(
        &self,
        epoch: &Epoch,
        head: &str,
        start: &str,
        probe: impl AsyncFnOnce(
            &[super::super::Frontend],
            migration::Profile,
        ) -> Result<Vec<super::super::super::capacity::Reading>>,
    ) -> Result<Value> {
        if epoch.prepared {
            return Err("capacity page requires an active rolling CAS epoch".into());
        }
        if head != hex(epoch.id(self.map, self.fleet)) {
            return Err("expected the current rolling CAS head".into());
        }
        let count = epoch.owners.len();
        let window = page_window(start, count)?;
        let members = &epoch.owners[window.clone()];
        // This is durable membership, independent of edge adoption.
        self.confirm(epoch)?;
        let peers = switch::connect_members(members, None, self.map.profile)?;
        let profile = if self.map.profile.large() {
            migration::Profile::Large
        } else {
            migration::Profile::Standard
        };
        let readings = probe(&peers, profile).await?;
        self.confirm(epoch)?;
        if readings.len() != members.len() {
            return Err("incomplete capacity page rows".into());
        }
        let owners: Vec<_> = readings
            .iter()
            .zip(members)
            .enumerate()
            .map(|(i, (reading, (port, _)))| {
                let mut row = capacity::owner_reading(window.start + i, reading);
                row["port"] = json!(port);
                row
            })
            .collect();
        Ok(json!({
            "schema": "forge-disposable-capacity-page-v1",
            "base_sha256": hex(self.map.digest),
            "fleet_sha256": hex(self.fleet.digest),
            "root_id": hex(self.fleet.local),
            "generation": epoch.generation,
            "phase": epoch.phase(),
            "head_sha256": head,
            "edge_adoption": "unobserved",
            "owner_count": count,
            "start_slot": window.start,
            "end_slot": window.end,
            "owners": owners,
        }))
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
            verify_destinations(&reachable, next.prepared, self.map.profile).await?;
        }
        unchanged(self.path, self.map)?;
        self.state.commit(self.map, current, next)
    }
}

fn page_window(raw: &str, count: usize) -> Result<std::ops::Range<usize>> {
    const WIDTH: usize = crate::frontend::cluster::placement::MAX_GROUPS;
    let start = raw
        .parse::<usize>()
        .ok()
        .filter(|&start| start < count && start % WIDTH == 0 && start.to_string() == raw)
        .ok_or("invalid capacity page start; expected an aligned zero-based slot")?;
    Ok(start..(start + WIDTH).min(count))
}

#[cfg(test)]
#[test]
fn rolling_capacity_page_canonical_window() {
    assert_eq!(page_window("0", 9).unwrap(), 0..8);
    assert_eq!(page_window("8", 9).unwrap(), 8..9);
    assert_eq!(page_window("1016", 1024).unwrap(), 1016..1024);
    for raw in ["", " 0", "+0", "00", "7", "1024", "18446744073709551616"] {
        assert!(page_window(raw, 1024).is_err(), "{raw:?}");
    }
}

async fn verify_destinations(
    members: &[epoch::Member],
    require_empty: bool,
    profile: Profile,
) -> Result<()> {
    let candidates = switch::connect_members(members, None, profile)?;
    verify_pinned_destinations(&candidates, require_empty, profile).await
}

async fn verify_pinned_destinations(
    candidates: &[super::super::Frontend],
    require_empty: bool,
    profile: Profile,
) -> Result<()> {
    profile.check_peers(candidates).await?;
    let capacity_profile = if profile.large() {
        migration::Profile::Large
    } else {
        migration::Profile::Standard
    };
    for reading in capacity::probe(candidates, capacity_profile).await? {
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
        ("disposable-live-check-destinations", [head, entries]) => {
            return control
                .check_destinations(&current, head, entries, verify_destinations)
                .await;
        }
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
        ("disposable-live-capacity", [flag, head, start]) if flag == "--page" => {
            let page = control
                .capacity_page(&current, head, start, capacity::probe)
                .await?;
            println!("{page}");
            return Ok(());
        }
        ("disposable-live-capacity", flags)
            if flags.is_empty() || matches!(flags,[f] if f=="--require-writable") =>
        {
            control.observed(&current).await?;
            // Include candidates in the read inventory. Never claim full
            // write readiness while a slot is blocked or routing is split.
            let peers = switch::connect_members(&current.owners, None, map.profile)?;
            let sample = capacity::expanded(&peers, map.profile.large()).await?;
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
