//! Bind the fresh and reopened control logs for pending destination loss.

use crate::{
    Phase, Result, boot_id,
    pending_fresh::{self, BYTES, elapsed, exact, parse},
    require,
};
use serde_json::{Value, json};

const COLD_ROUTERS: [u16; 2] = [18101, 18102];

fn control<'a>(events: &'a [&'a str], phase: Phase) -> Result<(&'a str, &'a [&'a str])> {
    let [ready, body @ .., complete] = events else {
        return Err("incomplete pending-loss control log".into());
    };
    let phase = phase.name();
    let boot = ready
        .strip_prefix(&format!("CONTROL_READY phase={phase} boot="))
        .filter(|candidate| boot_id(candidate))
        .ok_or("invalid pending-loss control readiness")?;
    require(
        *complete == format!("CONTROL_COMPLETE phase={phase} boot={boot}"),
        "control completion differs from readiness",
    )?;
    Ok((boot, body))
}

pub(super) fn controller(fresh: &[&str], cold: &[&str]) -> Result<(String, String, Value)> {
    let (first, fresh) = control(fresh, Phase::Fresh)?;
    let (second, cold) = control(cold, Phase::Reopen)?;
    require(first != second, "pending-loss control boot was reused")?;
    let fresh = pending_fresh::check(fresh)?;

    let [status, routed, action, copies, completed] = cold else {
        return Err("expected the four cold pending-loss receipts and completion".into());
    };
    exact(
        &parse(status, "cold catalog status")?,
        fresh.committed_status(),
        "cold catalog status",
    )?;
    exact(
        &parse(routed, "cold routed probe")?,
        fresh.routed_receipt(COLD_ROUTERS),
        "cold routed probe",
    )?;
    let action = parse(action, "cold action probe")?;
    exact(
        &action,
        json!({
            "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"verify",
            "ports":COLD_ROUTERS, "first":255, "count":1, "verified_items":1,
            "verified_routes":2, "verified_bytes":2 * BYTES, "elapsed_us":elapsed(&action)?,
            "passed":true,
        }),
        "cold action probe",
    )?;
    let copies = parse(copies, "cold direct audit")?;
    exact(
        &copies,
        fresh.direct_receipt(elapsed(&copies)?),
        "cold direct audit",
    )?;
    let expected = format!(
        "QUORUM_GROWTH_PENDING_REOPEN_COMPLETE boot={second} order={} config_sha256={} route_sha256={} pending_revision={} catalog_revision={} verified=7 routes=14 statuses=14 copies=21 moved=7 action_routes=2 debts=0 voters=3",
        fresh.mode,
        fresh.bootstrap_sha256,
        fresh.route_sha256,
        fresh.pending_revision,
        fresh.revision
    );
    require(
        *completed == expected,
        "cold completion disagrees with fresh placement, boot or coverage",
    )?;
    Ok((
        first.to_owned(),
        second.to_owned(),
        json!({
            "order":fresh.mode, "config_sha256":fresh.bootstrap_sha256,
            "route_sha256":fresh.route_sha256, "pending_revision":fresh.pending_revision,
            "catalog_revision":fresh.revision, "owner_ids":fresh.owner_ids,
            "objects":7, "actions":1, "routes":14, "statuses":14, "copies":21,
            "moved":7, "action_routes":2, "aborts":1, "repairs":0, "voters":3,
        }),
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const FIRST: &str = "11111111-2222-4333-8444-555555555555";
    const SECOND: &str = "22222222-2222-4333-8444-555555555555";

    fn envelope(phase: &str, boot: &str, mut rows: Vec<String>) -> Vec<String> {
        rows.insert(0, format!("CONTROL_READY phase={phase} boot={boot}"));
        rows.push(format!("CONTROL_COMPLETE phase={phase} boot={boot}"));
        rows
    }

    pub(crate) fn fixture(batch: bool) -> (Vec<String>, Vec<String>) {
        let fresh = pending_fresh::tests::fixture(batch);
        let order = if batch {
            "guest-batch-first"
        } else {
            "guest-stream-first"
        };
        let n = fresh.len();
        // Reuse the synthetic fresh placement. Vary cold-specific ports and
        // measured ages to demonstrate that the comparison is semantic.
        let mut routed = parse(&fresh[n - 2], "fixture routed").unwrap();
        routed["router_ports"] = json!([18101, 18102]);
        let mut copies = parse(&fresh[n - 1], "fixture copies").unwrap();
        copies["elapsed_us"] = json!(512);
        let action = json!({
            "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"verify",
            "ports":[18101,18102], "first":255, "count":1, "verified_items":1,
            "verified_routes":2, "verified_bytes":262144, "elapsed_us":79, "passed":true,
        });
        let completion = format!(
            "QUORUM_GROWTH_PENDING_REOPEN_COMPLETE boot={SECOND} order={order} config_sha256={} route_sha256={} pending_revision=9 catalog_revision=30 verified=7 routes=14 statuses=14 copies=21 moved=7 action_routes=2 debts=0 voters=3",
            "0a".repeat(32),
            "0b".repeat(32),
        );
        let cold = vec![
            fresh[n - 3].clone(),
            routed.to_string(),
            action.to_string(),
            copies.to_string(),
            completion,
        ];
        (
            envelope("fresh", FIRST, fresh),
            envelope("reopen", SECOND, cold),
        )
    }

    fn verify(fresh: &[String], cold: &[String]) -> Result<(String, String, Value)> {
        let fresh: Vec<_> = fresh.iter().map(String::as_str).collect();
        let cold: Vec<_> = cold.iter().map(String::as_str).collect();
        controller(&fresh, &cold)
    }

    #[test]
    fn joins_distinct_boots_and_their_exact_placement() {
        for batch in [true, false] {
            let (fresh, cold) = fixture(batch);
            let (first, second, summary) = verify(&fresh, &cold).unwrap();
            assert_eq!((first.as_str(), second.as_str()), (FIRST, SECOND));
            assert_eq!(summary["pending_revision"], 9);
            assert_eq!(summary["catalog_revision"], 30);
            assert_eq!(summary["actions"], 1);
            assert_eq!(summary["owner_ids"].as_array().unwrap().len(), 6);
        }
    }

    #[test]
    fn rejects_swapped_receipts_and_a_reused_or_misnamed_boot() {
        let (fresh, mut cold) = fixture(true);
        cold.swap(2, 3);
        assert!(verify(&fresh, &cold).is_err());
        let (_, cold) = fixture(false);
        assert!(verify(&fresh, &cold).is_err());
        let (_, mut cold) = fixture(true);
        cold[0] = format!("CONTROL_READY phase=reopen boot={FIRST}");
        cold[6] = format!("CONTROL_COMPLETE phase=reopen boot={FIRST}");
        assert!(verify(&fresh, &cold).is_err());
        let (_, mut cold) = fixture(true);
        cold[6] = format!("CONTROL_COMPLETE phase=fresh boot={SECOND}");
        assert!(verify(&fresh, &cold).is_err());
    }

    #[test]
    fn rejects_mixed_placements_and_incomplete_cold_coverage() {
        let (fresh, cold) = fixture(true);
        for (index, key, value) in [
            (1, "repairs", json!(1)),
            (2, "pending_revision", json!(8)),
            (2, "router_ports", json!([19000, 19001])),
            (3, "elapsed_us", json!(0)),
            (3, "elapsed_us", json!(90_000_001)),
            (4, "elapsed_us", json!(90_000_001)),
            (4, "verified_copies", json!(20)),
            (4, "extra", json!(true)),
        ] {
            let mut altered = cold.clone();
            let mut row = parse(&altered[index], "fixture edit").unwrap();
            row[key] = value;
            altered[index] = row.to_string();
            assert!(verify(&fresh, &altered).is_err(), "accepted wrong {key}");
        }
        let mut altered = cold.clone();
        let mut direct = parse(&altered[4], "fixture direct").unwrap();
        direct["new_owner_ids"].as_array_mut().unwrap().swap(0, 1);
        altered[4] = direct.to_string();
        assert!(verify(&fresh, &altered).is_err());
        let mut altered = cold;
        altered[5] = altered[5].replace(&"0b".repeat(32), &"0c".repeat(32));
        assert!(verify(&fresh, &altered).is_err());
    }
}
