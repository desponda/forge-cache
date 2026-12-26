//! Offline evidence from the combined-outage control guest after its cold boot.
use crate::{Result, boot_id, evidence, lower_hex, require};
use serde_json::{Value, json};
use std::collections::BTreeSet;

const SCHEMA: &str = "forge-quorum-growth-probe-v1";
const ROUTERS: [u16; 2] = [18_101, 18_102];
const GROUPS: [[u16; 3]; 2] = [[19_101, 19_102, 19_103], [19_104, 19_105, 19_106]];
const FIRST: u64 = 255;
const LAST: u64 = 263;
const COUNT: u64 = LAST - FIRST + 1;
const ROUTES: u64 = COUNT * 2;
const COPIES: u64 = COUNT * 3;
const MOVED: u64 = 7;
const BLOB_BYTES: u64 = 128 << 10;

fn digest(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(lower_hex) && text.bytes().any(|byte| byte != b'0')
}

fn parse(line: &str, name: &str) -> Result<Value> {
    evidence::parse(line).map_err(|err| format!("invalid cold {name} JSON: {err}"))
}

fn catalog(line: &str) -> Result<i64> {
    let row = parse(line, "catalog status")?;
    let revision = row["revision"]
        .as_i64()
        .filter(|&revision| revision > 0)
        .ok_or("missing positive cold catalog revision")?;
    require(
        row == json!({
            "aborts": 0, "acks": 2, "actions": COUNT, "destination": null,
            "generation": 2, "groups": GROUPS, "objects": COUNT, "repairs": 0,
            "revision": revision, "state": "active", "weight": null, "worker_revision": null,
        }),
        "cold catalog does not report the expected active two-copy layout",
    )?;
    Ok(revision)
}

fn elapsed(row: &Value) -> Result<u64> {
    row["elapsed_us"]
        .as_u64()
        .filter(|&value| value > 0)
        .ok_or_else(|| "missing positive probe elapsed_us".into())
}

fn routed(line: &str, pooled: bool) -> Result<()> {
    let row = parse(line, "routed probe")?;
    let ports = if pooled { [19000; 2] } else { ROUTERS };
    require(
        row == json!({
            "count": COUNT, "elapsed_us": elapsed(&row)?, "event": "summary", "first": FIRST,
            "mode": "verify", "passed": true, "ports": ports, "schema": SCHEMA,
            "verified_bytes": ROUTES * BLOB_BYTES, "verified_items": COUNT, "verified_routes": ROUTES,
        }),
        "incorrect cold routed verification receipt",
    )
}

fn pin(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|text| digest(text))
        .ok_or_else(|| "invalid cold owner pin".into())
}

fn pins(value: &Value) -> Result<[&str; 3]> {
    let Some([a, b, c]) = value.as_array().map(Vec::as_slice) else {
        return Err("expected three cold owner pins per group".into());
    };
    Ok([pin(a)?, pin(b)?, pin(c)?])
}

fn direct(line: &str) -> Result<()> {
    let row = parse(line, "direct probe")?;
    let old = pins(&row["old_owner_ids"])?;
    let new = pins(&row["new_owner_ids"])?;
    require(
        old.into_iter().chain(new).collect::<BTreeSet<_>>().len() == 6,
        "duplicate cold owner pin",
    )?;
    // The guest verifies these pins against the ordered CONFIG roster before
    // printing the probe receipt. This log contains the observed pins only.
    require(
        row == json!({
            "count": COUNT, "elapsed_us": elapsed(&row)?, "event": "summary", "first": FIRST,
            "last": LAST, "mode": "guest-direct", "moved_items": MOVED,
            "new_owner_ids": new, "new_ports": GROUPS[1], "old_owner_ids": old,
            "old_ports": GROUPS[0], "passed": true, "schema": SCHEMA,
            "verified_bytes": COPIES * BLOB_BYTES, "verified_copies": COPIES,
            "verified_items": COUNT, "weight": 1,
        }),
        "incorrect cold direct verification receipt",
    )
}

pub(crate) fn check(events: &[&str], pooled: bool) -> Result<(String, String, i64)> {
    let &[ready, status, routed_row, direct_row, reopen, complete] = events else {
        return Err("expected exactly six ordered cold control records".into());
    };
    let boot = ready
        .strip_prefix("CONTROL_READY phase=reopen boot=")
        .filter(|candidate| boot_id(candidate))
        .ok_or("missing or invalid cold control boot identity")?;

    let revision = catalog(status)?;
    routed(routed_row, pooled)?;
    direct(direct_row)?;

    let prefix = format!("QUORUM_GROWTH_REOPEN_COMPLETE boot={boot} config_sha256=");
    let (config, summary) = reopen
        .strip_prefix(&prefix)
        .and_then(|tail| tail.split_once(' '))
        .filter(|(hash, _)| digest(hash))
        .ok_or("missing or invalid cold bootstrap fingerprint or boot binding")?;
    let counts = format!(
        "catalog_revision={revision} verified={COUNT} routes={ROUTES} copies={COPIES} moved={MOVED}"
    );
    require(
        summary == counts,
        "cold completion counts or revision disagree",
    )?;
    require(
        complete == format!("CONTROL_COMPLETE phase=reopen boot={boot}"),
        "missing or mismatched cold control completion",
    )?;
    Ok((boot.to_owned(), config.to_owned(), revision))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &str = "12345678-9012-3456-7890-123456789abc";
    const OTHER_BOOT: &str = "abcdef01-2345-6789-abcd-ef0123456789";

    fn fixture() -> Vec<String> {
        let status = json!({
            "aborts": 0, "acks": 2, "actions": 9, "destination": null,
            "generation": 2, "groups": [[19101,19102,19103],[19104,19105,19106]],
            "objects": 9, "repairs": 0, "revision": 41, "state": "active",
            "weight": null, "worker_revision": null,
        });
        let routed = json!({
            "count": 9, "elapsed_us": 14, "event": "summary", "first": 255,
            "mode": "verify", "passed": true, "ports": [18101,18102],
            "schema": "forge-quorum-growth-probe-v1", "verified_bytes": 2359296,
            "verified_items": 9, "verified_routes": 18,
        });
        let direct = json!({
            "count": 9, "elapsed_us": 11, "event": "summary", "first": 255, "last": 263,
            "mode": "guest-direct", "moved_items": 7,
            "old_owner_ids": ["1".repeat(64), "2".repeat(64), "3".repeat(64)],
            "new_owner_ids": ["4".repeat(64), "5".repeat(64), "6".repeat(64)],
            "old_ports": [19101,19102,19103], "new_ports": [19104,19105,19106],
            "passed": true, "schema": "forge-quorum-growth-probe-v1",
            "verified_bytes": 3538944, "verified_copies": 27, "verified_items": 9, "weight": 1,
        });
        vec![
            format!("CONTROL_READY phase=reopen boot={BOOT}"),
            status.to_string(),
            routed.to_string(),
            direct.to_string(),
            format!(
                "QUORUM_GROWTH_REOPEN_COMPLETE boot={BOOT} config_sha256={} catalog_revision=41 verified=9 routes=18 copies=27 moved=7",
                "b".repeat(64)
            ),
            format!("CONTROL_COMPLETE phase=reopen boot={BOOT}"),
        ]
    }

    fn read(lines: &[String]) -> Result<(String, String, i64)> {
        check(&lines.iter().map(String::as_str).collect::<Vec<_>>(), false)
    }

    #[test]
    fn complete_cold_evidence_binds_boot_fingerprint_and_status_revision() {
        assert_eq!(read(&fixture()).unwrap(), (BOOT.into(), "b".repeat(64), 41));
    }

    #[test]
    fn pooled_cold_verification_requires_the_single_stable_endpoint_twice() {
        let mut rows = fixture();
        let check_pooled =
            |rows: &[String]| check(&rows.iter().map(String::as_str).collect::<Vec<_>>(), true);
        assert!(check_pooled(&rows).is_err());
        let mut routed = evidence::parse(&rows[2]).unwrap();
        routed["ports"] = json!([19000, 19000]);
        rows[2] = routed.to_string();
        assert!(check_pooled(&rows).is_ok());
        assert!(read(&rows).is_err());
    }

    #[test]
    fn cold_evidence_rejects_changed_status_probe_and_pin_fields() {
        for (line, key, replacement) in [
            (1, "acks", json!(3)),
            (1, "generation", json!(1)),
            (1, "repairs", json!(1)),
            (2, "mode", json!("seed")),
            (2, "passed", json!(false)),
            (2, "ports", json!([18102, 18101])),
            (2, "verified_routes", json!(17)),
            (2, "unexpected", json!(true)),
            (3, "new_ports", json!([19104, 19105, 19105])),
            (3, "verified_copies", json!(26)),
            (3, "new_owner_ids", json!(["4".repeat(64), "5".repeat(64)])),
            (
                3,
                "new_owner_ids",
                json!(["4".repeat(64), "5".repeat(64), "1".repeat(64)]),
            ),
            (
                3,
                "new_owner_ids",
                json!(["4".repeat(64), "5".repeat(64), "0".repeat(64)]),
            ),
        ] {
            let mut lines = fixture();
            let mut row = evidence::parse(&lines[line]).unwrap();
            row[key] = replacement;
            lines[line] = row.to_string();
            assert!(read(&lines).is_err(), "accepted changed {key}");
        }
    }

    #[test]
    fn cold_evidence_rejects_incomplete_duplicate_and_contradictory_markers() {
        let mut lines = fixture();
        lines.remove(0);
        assert!(read(&lines).is_err());

        let mut lines = fixture();
        lines.push(lines[5].clone());
        assert!(read(&lines).is_err());

        let mut lines = fixture();
        lines[1].insert_str(1, "\"acks\":2,");
        assert!(read(&lines).is_err());

        let mut lines = fixture();
        lines[4] = lines[4].replace("catalog_revision=41", "catalog_revision=40");
        assert!(read(&lines).is_err());

        let mut lines = fixture();
        lines[4] = lines[4].replace(&"b".repeat(64), &"B".repeat(64));
        assert!(read(&lines).is_err());

        let mut lines = fixture();
        lines[5] = lines[5].replace(BOOT, OTHER_BOOT);
        assert!(read(&lines).is_err());
    }
}
