//! Check the interrupted-read receipt against the relay's separate TCP samples.
use super::{evidence_json, process::invalid};
use serde_json::{Value, json};
use std::io;

const RECEIPT_LIMIT: usize = 512;
const PREFIX: u64 = 65_536;
const CAP: u64 = 98_304;
const STDOUT_BYTES: u64 = 131_089;
// Record 0, lane 2 of the forge-quorum-probe-v1 corpus.
const STDOUT_SHA256: &str = "8f18fef122d75b7109eb8e2a5a1905e3bce903f453df26be957656ba33fe6bfc";

pub(super) fn verify(
    receipt: &[u8],
    port: u16,
    before: [(u64, u64, u64); 2],
    after: [(u64, u64, u64); 2],
) -> io::Result<Value> {
    if port == 0 || receipt.len() > RECEIPT_LIMIT {
        return Err(invalid(
            "expected a bound port and a mid-read receipt of at most 512 bytes",
        ));
    }
    let text = std::str::from_utf8(receipt).map_err(|error| invalid(error.to_string()))?;
    let actual = evidence_json::parse(text).map_err(|error| invalid(error.to_string()))?;
    let interrupted = bounded(&actual, "interrupted_bytes", PREFIX, CAP)?;
    let retries = bounded(&actual, "read_retries", 1, 9)?;
    let prefix_to_cut = bounded(&actual, "prefix_to_cut_us", 1, 30_000_000)?;
    // The interrupted initial RPC counts as the first retry. Each failed
    // whole replay before success adds one retry and a 100 ms backoff.
    let minimum_recovery = ((retries - 1) * 100_000).max(1);
    let recovery = bounded(
        &actual,
        "switch_to_verified_us",
        minimum_recovery,
        15_000_000,
    )?;
    let expected = json!({
        "schema": "forge-endpoint-mid-read-v1",
        "port": port,
        "resource": format!("blobs/{STDOUT_SHA256}/{STDOUT_BYTES}"),
        "sha256": STDOUT_SHA256,
        "size_bytes": STDOUT_BYTES,
        "prefix_bytes": PREFIX,
        "interrupted_bytes": interrupted,
        "initial_transport_failures": 1,
        "read_retries": retries,
        "verified_bytes": STDOUT_BYTES,
        "terminal_success": true,
        "action_verified": true,
        "written_after": 0,
        "prefix_to_cut_us": prefix_to_cut,
        "switch_to_verified_us": recovery,
    });
    if actual != expected {
        return Err(invalid(
            "mid-read receipt differs from the expected operation or record identity",
        ));
    }

    // Each tuple counts successful upstream connections and then TCP bytes
    // accepted toward the router and toward the client, in that order.
    let [
        (primary_connections, primary_sent, primary_received),
        standby_before,
    ] = before;
    if primary_connections != 1
        || primary_sent == 0
        || !(PREFIX..=CAP).contains(&primary_received)
        || standby_before != (0, 0, 0)
    {
        return Err(invalid(
            "expected exactly one capped primary connection and no standby traffic before switch",
        ));
    }
    let [
        (connections_after, sent_after, received_after),
        (standby_connections, standby_sent, standby_received),
    ] = after;
    if connections_after != 1
        || sent_after < primary_sent
        || received_after < primary_received
        || received_after > CAP
        || interrupted > received_after
    {
        return Err(invalid(
            "primary relay counters do not support the interrupted prefix",
        ));
    }
    if standby_connections == 0 || standby_sent == 0 || standby_received < STDOUT_BYTES {
        return Err(invalid(
            "standby relay counters do not support a complete new read",
        ));
    }
    Ok(actual)
}

fn bounded(row: &Value, key: &str, min: u64, max: u64) -> io::Result<u64> {
    row[key]
        .as_u64()
        .filter(|value| (min..=max).contains(value))
        .ok_or_else(|| invalid(format!("invalid mid-read {key}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PORT: u16 = 19199;
    const SHA: &str = "8f18fef122d75b7109eb8e2a5a1905e3bce903f453df26be957656ba33fe6bfc";
    const BEFORE: [(u64, u64, u64); 2] = [(1, 144, 65_536), (0, 0, 0)];
    const AFTER: [(u64, u64, u64); 2] = [(1, 180, 98_304), (1, 250, 131_089)];

    fn receipt() -> Value {
        json!({
            "schema": "forge-endpoint-mid-read-v1",
            "port": 19199,
            "resource": format!("blobs/{SHA}/131089"),
            "sha256": SHA,
            "size_bytes": 131_089,
            "prefix_bytes": 65_536,
            "interrupted_bytes": 65_536,
            "initial_transport_failures": 1,
            "read_retries": 1,
            "verified_bytes": 131_089,
            "terminal_success": true,
            "action_verified": true,
            "written_after": 0,
            "prefix_to_cut_us": 51,
            "switch_to_verified_us": 491,
        })
    }

    #[test]
    fn accepts_exact_record_and_capped_primary_with_whole_standby_read() {
        let row = receipt();
        let raw = format!("{row}\n");
        assert_eq!(verify(raw.as_bytes(), PORT, BEFORE, AFTER).unwrap(), row);
        let mut row = receipt();
        row["interrupted_bytes"] = json!(98_304);
        row["read_retries"] = json!(9);
        row["prefix_to_cut_us"] = json!(30_000_000);
        row["switch_to_verified_us"] = json!(15_000_000);
        let before = [(1, 144, 98_304), (0, 0, 0)];
        assert!(verify(row.to_string().as_bytes(), PORT, before, AFTER).is_ok());
    }

    #[test]
    fn rejects_malformed_or_fabricated_operation_witnesses() {
        let raw = receipt().to_string();
        for bad in [
            format!("{{\"port\":19199,{}", &raw[1..]),
            format!("{{\"p\\u006frt\":19199,{}", &raw[1..]),
            format!("{{\"extra\":0,{}", &raw[1..]),
            format!("{raw}\n{raw}"),
            format!("{raw}{}", " ".repeat(RECEIPT_LIMIT)),
            "null".to_owned(),
        ] {
            assert!(
                verify(bad.as_bytes(), PORT, BEFORE, AFTER).is_err(),
                "{bad}"
            );
        }
        let mut missing = receipt();
        missing.as_object_mut().unwrap().remove("terminal_success");
        assert!(verify(missing.to_string().as_bytes(), PORT, BEFORE, AFTER).is_err());
        for (key, bad) in [
            ("schema", json!("forge-endpoint-v1")),
            ("port", json!(0)),
            ("resource", json!(format!("blobs/{SHA}/131088"))),
            ("sha256", json!("0".repeat(64))),
            ("size_bytes", json!(131_090)),
            ("verified_bytes", json!(131_088)),
            ("prefix_bytes", json!(65_535)),
            ("interrupted_bytes", json!(65_535)),
            ("interrupted_bytes", json!(98_305)),
            ("initial_transport_failures", json!(0)),
            ("read_retries", json!(0)),
            ("read_retries", json!(10)),
            ("read_retries", json!(2)), // Additional retry without enough time for backoff.
            ("read_retries", json!(1.0)),
            ("terminal_success", json!(false)),
            ("action_verified", json!(false)),
            ("written_after", json!(1)),
            ("prefix_to_cut_us", json!(0)),
            ("prefix_to_cut_us", json!(30_000_001)),
            ("switch_to_verified_us", json!(15_000_001)),
        ] {
            let mut row = receipt();
            row[key] = bad;
            assert!(
                verify(row.to_string().as_bytes(), PORT, BEFORE, AFTER).is_err(),
                "{key}: {row}"
            );
        }
        assert!(verify(raw.as_bytes(), PORT + 1, BEFORE, AFTER).is_err());
        assert!(verify(&[0xff], PORT, BEFORE, AFTER).is_err());
    }

    #[test]
    fn rejects_valid_receipt_without_matching_relay_evidence() {
        let raw = receipt().to_string();
        for bad_before in [
            [(2, 144, 65_536), BEFORE[1]],
            [(1, 0, 65_536), BEFORE[1]],
            [(1, 144, 65_535), BEFORE[1]],
            [(1, 144, 98_305), BEFORE[1]],
            [BEFORE[0], (1, 0, 0)],
            [BEFORE[0], (0, 1, 0)],
            [BEFORE[0], (0, 0, 1)],
        ] {
            assert!(
                verify(raw.as_bytes(), PORT, bad_before, AFTER).is_err(),
                "{bad_before:?}"
            );
        }
        for bad_after in [
            [(2, 180, 98_304), AFTER[1]],
            [(1, 143, 98_304), AFTER[1]],
            [(1, 180, 65_535), AFTER[1]],
            [(1, 180, 98_305), AFTER[1]],
            [AFTER[0], (0, 250, 131_089)],
            [AFTER[0], (1, 0, 131_089)],
            [AFTER[0], (1, 250, 131_088)],
        ] {
            assert!(
                verify(raw.as_bytes(), PORT, BEFORE, bad_after).is_err(),
                "{bad_after:?}"
            );
        }
        let mut row = receipt();
        row["interrupted_bytes"] = json!(80_000);
        let after = [(1, 180, 79_999), AFTER[1]];
        assert!(verify(row.to_string().as_bytes(), PORT, BEFORE, after).is_err());
    }
}
