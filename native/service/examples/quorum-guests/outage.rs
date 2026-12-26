//! Join bounded serial and switch logs from both ten-guest boots.
//! Volume receipts name the previous boot in the same slot. The control
//! guest independently checks the bootstrap, membership and replica data.
use super::{
    Phase, Result, evidence, outage_cold, outage_control, outage_role, pending_host, read_log,
    require,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path};

pub(super) fn events<'a>(log: &'a str, kernel: &mut String) -> Result<Vec<&'a str>> {
    let mut lines = log.lines();
    let version = lines.next().ok_or("missing guest header")?;
    require(
        version.starts_with("Linux ")
            && version.ends_with(" aarch64 Linux")
            && version.len() <= 256
            && version.bytes().all(|b| b == b' ' || b.is_ascii_graphic()),
        "invalid Linux guest header",
    )?;
    if kernel.is_empty() {
        version.clone_into(kernel);
    }
    require(version == kernel, "different guest kernel")?;
    require(
        lines.next_back() == Some(super::EXIT),
        "expected clean terminal guest exit",
    )?;
    Ok(lines.collect())
}

fn decode(row: &str) -> Result<Value> {
    evidence::parse(row).map_err(|e| e.to_string())
}

fn compare_copies(fresh: &str, reopened: &str) -> Result<()> {
    let without_time = |row: &str| -> Result<Value> {
        let mut value = decode(row)?;
        let time = value.as_object_mut().and_then(|m| m.remove("elapsed_us"));
        require(time.is_some_and(|v| v.is_u64()), "missing copy duration")?;
        Ok(value)
    };
    require(
        without_time(fresh)? == without_time(reopened)?,
        "ordered owner pins or copy results changed during reboot",
    )
}

fn disk(events: &mut Vec<&str>, id: usize, first: &str) -> Result<()> {
    let (role, slot) = if id <= 7 {
        ("owner", id - 1)
    } else {
        ("voter", id - 7)
    };
    let receipt = format!("OUTAGE_DISK role={role} slot={slot} previous={first}");
    require(
        events.first() == Some(&receipt.as_str()),
        "volume receipt does not name the original guest",
    )?;
    events.remove(0);
    Ok(())
}

fn controller(
    fresh: &[&str],
    cold: &[&str],
    pooled: bool,
    continuous: bool,
) -> Result<(String, String, Value)> {
    // Both fresh summaries are emitted after the final router shutdown.
    // Validate the cold summaries independently before comparing them.
    let (second, config, revision) = outage_cold::check(cold, pooled)?;
    let [initial @ .., state, copies, complete] = fresh else {
        return Err("missing fresh placement evidence".into());
    };
    let state = state
        .strip_prefix("OUTAGE_CATALOG ")
        .ok_or("missing fresh catalog status")?;
    let copies = copies
        .strip_prefix("OUTAGE_COPIES ")
        .ok_or("missing fresh copy summary")?;
    require(
        decode(state)? == decode(cold.get(1).ok_or("missing cold status")?)?,
        "catalog revision, accounting or placement changed during reboot",
    )?;
    compare_copies(copies, cold.get(3).ok_or("missing cold copies")?)?;
    let mut timeline = initial.to_vec();
    timeline.push(complete);
    let (first, fingerprint, overlap, respawn) =
        outage_control::check(&timeline, pooled, continuous)?;
    require(fingerprint == config, "bootstrap changed during reboot")?;
    let mut audit = json!({
            "config_sha256": config, "catalog_revision": revision, "first_write_overlap_us": overlap,
            "repairs_before_router_stop": 6, "repairs_after_router_restart": 6,
            "repairs_before_voter_rejoin": 0, "objects": 9, "actions": 9, "routes": 18, "copies": 27
    });
    if let Some(respawn) = respawn {
        audit["pool_respawn"] = respawn;
    }
    Ok((first, second, audit))
}

pub(super) fn networks(log: &str, phase: Phase, boot: &str) -> Result<[Value; 3]> {
    let mut lines = log.lines();
    let mut counters = [Value::Null, Value::Null, Value::Null];
    for (index, row) in counters.iter_mut().enumerate() {
        let slot = index + 1;
        let prefix = format!("LAN phase={} boot={boot} slot={slot} ", phase.name());
        let fields = lines
            .next()
            .and_then(|line| line.strip_prefix(&prefix))
            .ok_or("wrong switch phase, control boot or network slot")?;
        *row = super::lan_counters(fields)?;
        require(
            row["sent"].as_u64().is_some_and(|n| n > 0) && row["dropped"] == 0,
            "silent or dropping guest network",
        )?;
    }
    require(lines.next().is_none(), "surplus switch receipt")?;
    Ok(counters)
}

pub(super) fn check(root: &Path) -> Result<Value> {
    check_boots(
        root,
        "forge-quorum-outage-guests-v1",
        Provenance::Legacy,
        |a, b| controller(a, b, false, false),
    )
}

pub(super) fn pooled(root: &Path, continuous: bool) -> Result<Value> {
    check_boots(
        root,
        if continuous {
            "forge-quorum-pool-continuity-guests-v1"
        } else {
            "forge-quorum-pool-guests-v1"
        },
        Provenance::Pooled,
        |a, b| controller(a, b, true, continuous),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Provenance {
    Legacy,
    Pending,
    Pooled,
}

pub(super) fn pending(root: &Path, strict: bool) -> Result<Value> {
    check_boots(
        root,
        if strict {
            "forge-quorum-pending-guests-v2"
        } else {
            "forge-quorum-pending-guests-v1"
        },
        if strict {
            Provenance::Pending
        } else {
            Provenance::Legacy
        },
        super::pending::controller,
    )
}

// Both drills run the same nine owner/voter disks, two boots and physical
// outage sequence. Only the control guest's catalog and copy proof differs.
fn check_boots(
    root: &Path,
    schema: &str,
    provenance: Provenance,
    control: impl Fn(&[&str], &[&str]) -> Result<(String, String, Value)>,
) -> Result<Value> {
    let strict = provenance != Provenance::Legacy;
    let mut kernel = String::new();
    let mut boots = BTreeSet::new();
    let mut voters = BTreeSet::new();
    let mut cluster = None;
    let mut receipt = None;
    let mut first_boots = std::array::from_fn(|_| String::new());
    let mut cold_boots = std::array::from_fn(|_| String::new());
    let mut witnesses = std::array::from_fn(|_| String::new());
    let log = |phase: Phase, name: &str| {
        let file = root.join(phase.name()).join(name);
        read_log(&file).map_err(|e| format!("{}: {e}", file.display()))
    };
    for id in 1..=10 {
        let name = format!("node{id}.log");
        let a = log(Phase::Fresh, &name)?;
        let b = log(Phase::Reopen, &name)?;
        let first = events(&a, &mut kernel)?;
        let mut cold = events(&b, &mut kernel)?;
        let (u, v) = if id == 1 {
            let (u, v, summary) = control(&first, &cold)?;
            receipt = Some(summary);
            (u, v)
        } else {
            let (u, members) = outage_role::check(&first, Phase::Fresh, id)?;
            if strict {
                for (i, (node, prefix)) in pending_host::WITNESSES.into_iter().enumerate() {
                    if node == id {
                        witnesses[i] = (*first
                            .iter()
                            .find(|line| line.starts_with(prefix))
                            .ok_or("missing validated outage witness")?)
                        .into();
                    }
                }
            }
            disk(&mut cold, id, &u)?;
            let (v, reopened) = outage_role::check(&cold, Phase::Reopen, id)?;
            require(
                members == reopened,
                "voter identity changed on cold restart",
            )?;
            if let Some((c, member)) = members {
                require(
                    *cluster.get_or_insert(c) == c && voters.insert(member),
                    "expected distinct voters from one cluster",
                )?;
            }
            (u, v)
        };
        first_boots[id - 1] = u.clone();
        cold_boots[id - 1] = v.clone();
        require(
            boots.insert(u) && boots.insert(v),
            "guest boot identity reused",
        )?;
    }
    require(voters.len() == 3, "missing voter identity")?;
    let audit = receipt.ok_or("missing controller")?;
    let fresh_host = log(Phase::Fresh, "host.log")?;
    let cold_host = log(Phase::Reopen, "host.log")?;
    let (fresh_lan, cold_lan) = if strict {
        let split = |host, phase, boots| match provenance {
            Provenance::Pending => {
                let order = audit["order"]
                    .as_str()
                    .ok_or("missing pending protocol order")?;
                pending_host::split(host, phase, order, boots, &witnesses)
            }
            Provenance::Pooled => pending_host::split_pooled(host, phase, boots, &witnesses),
            Provenance::Legacy => unreachable!(),
        };
        let (first_disks, fresh_lan) = split(&fresh_host, Phase::Fresh, &first_boots)?;
        let (cold_disks, cold_lan) = split(&cold_host, Phase::Reopen, &cold_boots)?;
        require(
            first_disks == cold_disks,
            "launcher disk changed at the same guest slot",
        )?;
        (fresh_lan, cold_lan)
    } else {
        (fresh_host.as_str(), cold_host.as_str())
    };
    let mut result = json!({"schema":schema,"unique_boots":boots.len(),
        "kernel":kernel,"matched_role_disks":9,"audit":audit,
        "fresh_lan":networks(fresh_lan, Phase::Fresh, &first_boots[0])?,
        "reopen_lan":networks(cold_lan, Phase::Reopen, &cold_boots[0])?});
    if strict {
        result["launcher_bound_slots"] = json!(10);
        result["launcher_matched_disks"] = json!(10);
        result["launcher_outage_witnesses"] = json!(4);
    }
    Ok(result)
}

#[cfg(test)]
#[path = "pending_host_tests.rs"]
mod pending_host_tests;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn networks_belong_to_one_control_boot_in_slot_order() {
        let rows = (1..=3)
            .map(|slot| format!("LAN phase=fresh boot=a slot={slot} sent=1 dropped=0 retries=2\n"))
            .collect::<String>();
        let verify = |text: &str| networks(text, Phase::Fresh, "a");
        assert_eq!(verify(&rows).unwrap()[2]["retries"], 2);
        assert!(networks(&rows, Phase::Reopen, "a").is_err());
        assert!(networks(&rows, Phase::Fresh, "b").is_err());
        for invalid in [
            rows.replace("slot=1", "slot=2"),
            rows.replace("boot=a slot=2", "boot=z slot=2"),
            rows.replace("phase=fresh boot=a slot=3 ", ""),
            rows.replace("sent=1", "sent=0"),
            rows.replace("dropped=0", "dropped=1"),
            rows.lines().take(2).collect::<Vec<_>>().join("\n"),
            rows.repeat(2),
        ] {
            assert!(verify(&invalid).is_err());
        }
    }

    #[test]
    fn cross_slot_and_cross_trial_receipts_do_not_match() {
        let events = vec!["OUTAGE_DISK role=owner slot=2 previous=first", "ready"];
        assert!(disk(&mut events.clone(), 2, "first").is_err());
        assert!(disk(&mut events.clone(), 3, "other").is_err());
        let mut ok = events;
        disk(&mut ok, 3, "first").unwrap();
        assert_eq!(ok, ["ready"]);
    }
    #[test]
    fn only_elapsed_time_can_change_on_direct_verification() {
        let first = r#"{"old_owner_ids":["a","b"],"elapsed_us":3}"#;
        compare_copies(first, r#"{"old_owner_ids":["a","b"],"elapsed_us":25}"#).unwrap();
        assert!(compare_copies(first, r#"{"old_owner_ids":["b","a"],"elapsed_us":25}"#).is_err());
        assert!(compare_copies(first, r#"{"old_owner_ids":["a","b"]}"#).is_err());
    }
}
