//! Match the client receipt to independent primary and standby relay samples.

#[path = "../support/evidence_json.rs"]
mod evidence_json;

use super::process::invalid;
use serde_json::{Value, json};
use std::io;

const RECEIPT_LIMIT: usize = 512;

pub(super) fn verify(
    receipt: &[u8],
    port: u16,
    before: [(u64, u64, u64); 2],
    after: [(u64, u64, u64); 2],
) -> io::Result<Value> {
    if port == 0 || receipt.len() > RECEIPT_LIMIT {
        return Err(invalid(
            "expected a bound endpoint port and a receipt of at most 512 bytes",
        ));
    }
    let text = std::str::from_utf8(receipt).map_err(|error| invalid(error.to_string()))?;
    let actual = evidence_json::parse(text).map_err(|error| invalid(error.to_string()))?;
    let retries = actual["read_retries"]
        .as_u64()
        .filter(|&count| count <= 9)
        .ok_or_else(|| invalid("invalid endpoint read retry count"))?;
    let recovery_us = actual["recovery_us"]
        .as_u64()
        .filter(|&elapsed| elapsed <= 15_000_000)
        .ok_or_else(|| invalid("invalid endpoint recovery duration"))?;
    let expected = json!({
        "schema": "forge-endpoint-v1",
        "port": port,
        "verified_before": 1,
        "verified_after": 2,
        "written_after": 1,
        "read_retries": retries,
        "recovery_us": recovery_us,
    });
    if actual != expected {
        return Err(invalid(
            "endpoint receipt differs from the expected schema, port or operation counts",
        ));
    }

    let [(primary_connections, sent, received), standby_before] = before;
    if primary_connections == 0 || sent == 0 || received == 0 || standby_before != (0, 0, 0) {
        return Err(invalid("expected primary traffic only before failover"));
    }

    let [
        (connections_after, sent_after, received_after),
        standby_after,
    ] = after;
    // The pre-failover connection can still add bytes while it drains.
    if connections_after != primary_connections || sent_after < sent || received_after < received {
        return Err(invalid(
            "primary reconnected or its relay counters regressed",
        ));
    }
    let (standby_connections, standby_sent, standby_received) = standby_after;
    if standby_connections == 0 || standby_sent == 0 || standby_received == 0 {
        return Err(invalid(
            "expected a new standby connection with traffic in both directions",
        ));
    }
    Ok(actual)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PORT: u16 = 19199;
    const GOOD: &str = r#"{"schema":"forge-endpoint-v1","port":19199,"verified_before":1,"verified_after":2,"written_after":1,"read_retries":9,"recovery_us":15000000}"#;
    const BEFORE: [(u64, u64, u64); 2] = [(1, 301, 203), (0, 0, 0)];
    const AFTER: [(u64, u64, u64); 2] = [(1, 310, 203), (1, 214, 708)];

    #[test]
    fn accepts_boundaries_and_residual_primary_bytes() {
        let parsed = verify(format!("{GOOD}\n").as_bytes(), PORT, BEFORE, AFTER).unwrap();
        assert_eq!(parsed, serde_json::from_str::<Value>(GOOD).unwrap());
        let immediate = GOOD
            .replace("\"read_retries\":9", "\"read_retries\":0")
            .replace("15000000", "0");
        assert!(verify(immediate.as_bytes(), PORT, BEFORE, AFTER).is_ok());
    }

    #[test]
    fn rejects_invalid_shape_port_and_accounting() {
        assert!(verify(GOOD.as_bytes(), PORT + 1, BEFORE, AFTER).is_err());
        for bad in [
            GOOD.replace("forge-endpoint-v1", "forge-endpoint-v2"),
            GOOD.replace("\"verified_before\":1", "\"verified_before\":0"),
            GOOD.replace("\"verified_after\":2", "\"verified_after\":1"),
            GOOD.replace("\"written_after\":1", "\"written_after\":0"),
            GOOD.replace("\"written_after\":1", "\"written_after\":1.0"),
            GOOD.replace("\"read_retries\":9", "\"read_retries\":10"),
            GOOD.replace("15000000", "15000001"),
            GOOD.replace(",\"read_retries\":9", ""),
            GOOD.replace("\"port\":19199", "\"port\":19199,\"port\":19199"),
            GOOD.replace("\"port\":19199", r#""port":19199,"p\u006frt":19199"#),
            format!("{{\"extra\":0,{}", &GOOD[1..]),
            format!("{GOOD}\nnull"),
            format!("{GOOD}{}", " ".repeat(RECEIPT_LIMIT)),
        ] {
            assert!(
                verify(bad.as_bytes(), PORT, BEFORE, AFTER).is_err(),
                "{bad}"
            );
        }
        assert!(verify(&[0xff], PORT, BEFORE, AFTER).is_err());
    }

    #[test]
    fn rejects_invalid_relay_transitions() {
        for bad_before in [
            [(0, 301, 203), BEFORE[1]],
            [(1, 0, 203), BEFORE[1]],
            [(1, 301, 0), BEFORE[1]],
            [BEFORE[0], (1, 0, 0)],
            [BEFORE[0], (0, 1, 0)],
            [BEFORE[0], (0, 0, 1)],
        ] {
            assert!(verify(GOOD.as_bytes(), PORT, bad_before, AFTER).is_err());
        }
        for bad_after in [
            [(2, 310, 203), AFTER[1]],
            [(0, 310, 203), AFTER[1]],
            [(1, 300, 203), AFTER[1]],
            [(1, 310, 202), AFTER[1]],
            [AFTER[0], (0, 214, 708)],
            [AFTER[0], (1, 0, 708)],
            [AFTER[0], (1, 214, 0)],
        ] {
            assert!(verify(GOOD.as_bytes(), PORT, BEFORE, bad_after).is_err());
        }
    }
}
