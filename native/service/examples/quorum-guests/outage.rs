//! Join bounded serial and switch logs from both ten-guest boots.
//! Volume receipts name the previous boot in the same slot. The control
//! guest independently checks the bootstrap, membership and replica data.
use super::{
    Phase, Result, evidence, lan, outage_cold, outage_control, outage_role, read_log, require,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path};

fn events<'a>(log: &'a str, kernel: &mut String) -> Result<Vec<&'a str>> {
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

fn controller(fresh: &mut Vec<&str>, cold: &[&str]) -> Result<(String, String, Value)> {
    // Both fresh summaries are emitted after the final router shutdown.
    // Validate the cold summaries independently before comparing them.
    let (second, config, revision) = outage_cold::check(cold)?;
    let [.., state, copies, _] = fresh.as_slice() else {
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
    fresh.drain(fresh.len() - 3..fresh.len() - 1);
    let (first, fingerprint, overlap) = outage_control::check(fresh)?;
    require(fingerprint == config, "bootstrap changed during reboot")?;
    Ok((
        first,
        second,
        json!({
            "config_sha256": config, "catalog_revision": revision, "first_write_overlap_us": overlap,
            "repairs_before_router_stop": 6, "repairs_after_router_restart": 6,
            "repairs_before_voter_rejoin": 0, "objects": 9, "actions": 9, "routes": 18, "copies": 27
        }),
    ))
}

pub(super) fn check(root: &Path) -> Result<Value> {
    let mut kernel = String::new();
    let mut boots = BTreeSet::new();
    let mut voters = BTreeSet::new();
    let mut cluster = None;
    let mut audit = Value::Null;
    let log = |phase: Phase, name: &str| {
        let file = root.join(phase.name()).join(name);
        read_log(&file).map_err(|e| format!("{}: {e}", file.display()))
    };
    for id in 1..=10 {
        let name = format!("node{id}.log");
        let a = log(Phase::Fresh, &name)?;
        let b = log(Phase::Reopen, &name)?;
        let mut first = events(&a, &mut kernel)?;
        let mut cold = events(&b, &mut kernel)?;
        let (u, v) = if id == 1 {
            let (u, v, summary) = controller(&mut first, &cold)?;
            audit = summary;
            (u, v)
        } else {
            let (u, members) = outage_role::check(&first, Phase::Fresh, id)?;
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
        require(
            boots.insert(u) && boots.insert(v),
            "guest boot identity reused",
        )?;
    }
    require(voters.len() == 3, "missing voter identity")?;
    let networks = |phase| -> Result<[Value; 3]> {
        let counters = lan::<3>(&log(phase, "host.log")?)?;
        for row in &counters {
            require(
                row["sent"].as_u64().is_some_and(|n| n > 0) && row["dropped"] == 0,
                "silent or dropping guest network",
            )?;
        }
        Ok(counters)
    };
    Ok(
        json!({"schema":"forge-quorum-outage-guests-v1","unique_boots":boots.len(),
        "kernel":kernel,"matched_role_disks":9,"audit":audit,
        "fresh_lan":networks(Phase::Fresh)?,"reopen_lan":networks(Phase::Reopen)?}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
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
