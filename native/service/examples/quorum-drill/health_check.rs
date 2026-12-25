//! Check a single-group quorum health receipt against the drill's owner roster.

#[path = "../support/evidence_json.rs"]
mod evidence_json;

use super::{COMMAND, process::invalid};
use serde_json::json;
use std::io;

const RECEIPT_LIMIT: usize = 2048;

pub(super) fn verify(bytes: &[u8], owners: [u16; 3], offline: Option<usize>) -> io::Result<()> {
    if bytes.len() > RECEIPT_LIMIT {
        return Err(invalid("quorum health receipt exceeds 2048 bytes"));
    }
    if offline.is_some_and(|slot| slot >= owners.len())
        || owners.contains(&0)
        || owners[0] == owners[1]
        || owners[0] == owners[2]
        || owners[1] == owners[2]
    {
        return Err(invalid(
            "expected three distinct owner ports and a valid offline slot",
        ));
    }
    let text = std::str::from_utf8(bytes).map_err(|error| invalid(error.to_string()))?;
    let actual = evidence_json::parse(text).map_err(|error| invalid(error.to_string()))?;
    let revision = actual["revision"]
        .as_i64()
        .filter(|&value| value > 0)
        .ok_or_else(|| invalid("expected a positive CONFIG revision"))?;
    let rows = actual["groups"][0]["owners"]
        .as_array()
        .filter(|rows| rows.len() == owners.len())
        .ok_or_else(|| invalid("expected three owner probe records"))?;

    let mut expected_owners = Vec::with_capacity(owners.len());
    for (slot, (&port, row)) in owners.iter().zip(rows).enumerate() {
        // Milliseconds are floored, so even a completed probe can report zero.
        // The containing drill command bounds all probes, including scheduling.
        let elapsed = row["elapsed_ms"]
            .as_u64()
            .filter(|&value| u128::from(value) < COMMAND.as_millis())
            .ok_or_else(|| invalid("owner probe elapsed_ms outside the command budget"))?;
        let status = match (offline == Some(slot), row["status"].as_str()) {
            (false, Some("ok")) => "ok",
            (true, Some(status @ ("transport_error" | "timeout"))) => status,
            _ => {
                return Err(invalid(format!(
                    "unexpected quorum health status for owner {slot}"
                )));
            }
        };
        expected_owners.push(json!({"port": port, "elapsed_ms": elapsed, "status": status}));
    }

    let expected = json!({
        "schema": "forge-quorum-health-v1",
        "state": "active",
        "revision": revision,
        "generation": 1,
        "acks": 3,
        "repairs": 0,
        "groups": [{
            "group": 0,
            "ports": owners,
            "weight": 1,
            "buckets": 65536,
            "owners": expected_owners,
            "responding_members": if offline.is_some() { 2 } else { 3 },
            "status": if offline.is_some() { "one_unavailable" } else { "full" },
        }],
        "destination": null,
    });
    if actual != expected {
        return Err(invalid(
            "quorum health layout, owner order or evidence fields differ",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    const PORTS: [u16; 3] = [19081, 19082, 19083];
    const HEALTHY: &str = concat!(
        r#"{"schema":"forge-quorum-health-v1","state":"active","revision":37,"generation":1,"acks":3,"repairs":0,"destination":null,"groups":[{"group":0,"ports":[19081,19082,19083],"weight":1,"buckets":65536,"responding_members":3,"status":"full","owners":["#,
        r#"{"port":19081,"status":"ok","elapsed_ms":0},{"port":19082,"status":"ok","elapsed_ms":1},{"port":19083,"status":"ok","elapsed_ms":2}]}]}"#,
        "\n",
    );

    fn check(value: &Value, offline: Option<usize>) -> io::Result<()> {
        verify(&serde_json::to_vec(value).unwrap(), PORTS, offline)
    }

    #[test]
    fn accepts_full_health_and_either_failure_for_each_expected_offline_owner() {
        let healthy: Value = serde_json::from_str(HEALTHY).unwrap();
        assert!(verify(HEALTHY.as_bytes(), PORTS, None).is_ok());
        for offline in 0..3 {
            for status in ["transport_error", "timeout"] {
                let mut row = healthy.clone();
                let group = &mut row["groups"][0];
                group["status"] = json!("one_unavailable");
                group["responding_members"] = json!(2);
                group["owners"][offline]["status"] = json!(status);
                group["owners"][offline]["elapsed_ms"] = json!(2000);
                check(&row, Some(offline)).unwrap();
                assert!(check(&row, None).is_err());
                assert!(check(&row, Some((offline + 1) % 3)).is_err());
                row["groups"][0]["owners"][offline]["status"] = json!("identity_mismatch");
                assert!(check(&row, Some(offline)).is_err());
            }
        }
    }

    #[test]
    fn rejects_contradictory_metadata_layout_and_probe_records() {
        let healthy: Value = serde_json::from_str(HEALTHY).unwrap();
        for (field, value) in [
            ("/schema", json!("forge-quorum-health-v2")),
            ("/state", json!("copying")),
            ("/revision", json!(0)),
            ("/revision", json!(u64::MAX)),
            ("/revision", json!(37.0)),
            ("/generation", json!(2)),
            ("/acks", json!(2)),
            ("/repairs", json!(1)),
            ("/destination", json!({})),
            ("/groups/0/group", json!(1)),
            ("/groups/0/ports", json!([19082, 19081, 19083])),
            ("/groups/0/weight", json!(2)),
            ("/groups/0/buckets", json!(65535)),
            ("/groups/0/responding_members", json!(2)),
            ("/groups/0/status", json!("one_unavailable")),
            ("/groups/0/owners/0/port", json!(19082)),
            ("/groups/0/owners/0/status", json!("wrong_role")),
            ("/groups/0/owners/0/elapsed_ms", json!(-1)),
            ("/groups/0/owners/0/elapsed_ms", json!(1.0)),
            ("/groups/0/owners/0/elapsed_ms", json!(30_000)),
        ] {
            let mut row = healthy.clone();
            *row.pointer_mut(field).unwrap() = value;
            assert!(check(&row, None).is_err(), "{field}");
        }
        assert!(verify(HEALTHY.as_bytes(), [19081, 19081, 19083], None).is_err());
        assert!(check(&healthy, Some(3)).is_err());
    }

    #[test]
    fn rejects_duplicate_decoded_keys_unknown_fields_and_bad_framing() {
        for row in [
            HEALTHY.replace(r#""revision":37"#, r#""revision":37,"revision":37"#),
            HEALTHY.replace(r#""port":19081"#, r#""port":19081,"p\u006frt":19081"#),
            HEALTHY.replace(r#""weight":1"#, r#""weight":1,"extra":1"#),
            HEALTHY.replace(r#""elapsed_ms":0"#, r#""elapsed_ms":0,"extra":1"#),
            HEALTHY.replace(r#""repairs":0,"#, ""),
            format!("{HEALTHY}null"),
            format!("{HEALTHY}{}", " ".repeat(RECEIPT_LIMIT)),
        ] {
            assert!(verify(row.as_bytes(), PORTS, None).is_err(), "{row}");
        }
        assert!(verify(&[0xff], PORTS, None).is_err());
    }
}
