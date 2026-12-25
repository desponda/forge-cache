//! Direct copy receipt for the fixed traffic comparison cohort.
use super::{Result, evidence, lower_hex, require};
use serde_json::json;
use std::collections::BTreeSet;

const PORTS: [[u16; 3]; 2] = [[19_101, 19_102, 19_103], [19_104, 19_105, 19_106]];
const ITEMS: u64 = 160;
const MOVED: u64 = 84;
const COPIES: u64 = ITEMS * 3;
const BLOB_BYTES: u64 = 128 << 10;
const MAX_ROW_BYTES: usize = 4096;
const MAX_ELAPSED_US: u64 = 120_000_000;

fn pin(field: &str) -> Option<&str> {
    field
        .strip_prefix('"')
        .and_then(|field| field.strip_suffix('"'))
        .filter(|pin| {
            pin.len() == 64 && pin.bytes().all(lower_hex) && pin.bytes().any(|byte| byte != b'0')
        })
}

fn pins(roster: &str) -> Result<[&str; 3]> {
    // route_pins emits three quoted 64-character lowercase hex values.
    require(
        roster.len() == 3 * 66 + 2,
        "invalid traffic pin roster length",
    )?;
    let mut fields = roster.split(',');
    let [Some(a), Some(b), Some(c), None] =
        [fields.next(), fields.next(), fields.next(), fields.next()]
    else {
        return Err("expected three ordered traffic owner pins".into());
    };
    match (pin(a), pin(b), pin(c)) {
        (Some(a), Some(b), Some(c)) => Ok([a, b, c]),
        _ => Err("invalid traffic owner pin".into()),
    }
}

pub(super) fn check(row: &str, source: &str, destination: &str) -> Result<()> {
    require(
        row.len() <= MAX_ROW_BYTES && !row.contains(['\r', '\n']),
        "expected one bounded traffic direct receipt line",
    )?;
    let source = pins(source)?;
    let destination = pins(destination)?;
    require(
        source
            .into_iter()
            .chain(destination)
            .collect::<BTreeSet<_>>()
            .len()
            == 6,
        "traffic direct receipt needs six distinct catalog owner pins",
    )?;
    let row =
        evidence::parse(row).map_err(|error| format!("invalid traffic direct JSON: {error}"))?;
    let elapsed = row["elapsed_us"]
        .as_u64()
        .filter(|value| (1..=MAX_ELAPSED_US).contains(value))
        .ok_or("traffic direct elapsed_us is outside the 120-second budget")?;
    require(
        row == json!({
            "schema": "forge-quorum-growth-probe-v1",
            "event": "summary",
            "mode": "guest-direct",
            "passed": true,
            "first": 0,
            "last": ITEMS - 1,
            "count": ITEMS,
            "weight": 1,
            "old_ports": PORTS[0],
            "new_ports": PORTS[1],
            "old_owner_ids": source,
            "new_owner_ids": destination,
            "verified_items": ITEMS,
            "verified_copies": COPIES,
            "verified_bytes": COPIES * BLOB_BYTES,
            "moved_items": MOVED,
            "elapsed_us": elapsed,
        }),
        "traffic direct receipt differs from the fixed cohort or ordered catalog pins",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn fixture() -> (Value, String, String) {
        let old = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
        let new = ["d".repeat(64), "e".repeat(64), "f".repeat(64)];
        let source = serde_json::to_string(&old).unwrap();
        let destination = serde_json::to_string(&new).unwrap();
        let row = json!({
            "count": 160, "elapsed_us": 192860, "event": "summary", "first": 0,
            "last": 159, "mode": "guest-direct", "moved_items": 84,
            "new_owner_ids": new, "new_ports": [19104, 19105, 19106],
            "old_owner_ids": old, "old_ports": [19101, 19102, 19103],
            "passed": true, "schema": "forge-quorum-growth-probe-v1",
            "verified_bytes": 62914560, "verified_copies": 480, "verified_items": 160, "weight": 1,
        });
        (
            row,
            source[1..source.len() - 1].to_owned(),
            destination[1..destination.len() - 1].to_owned(),
        )
    }

    #[test]
    fn accepts_exact_cohort_and_ordered_pins() {
        let (row, source, destination) = fixture();
        check(&row.to_string(), &source, &destination).unwrap();
    }

    #[test]
    fn rejects_wrong_fields_and_bounds() {
        let (row, source, destination) = fixture();
        for (key, value) in [
            ("schema", json!("forge-quorum-growth-probe-v2")),
            ("event", json!("verified")),
            ("mode", json!("direct")),
            ("passed", json!("true")),
            ("first", json!(1)),
            ("last", json!(160)),
            ("weight", json!(2)),
            ("count", json!(159)),
            ("verified_items", json!(161)),
            ("moved_items", json!(76)),
            ("verified_copies", json!(479)),
            ("verified_bytes", json!(62914559)),
            ("elapsed_us", json!(0)),
            ("elapsed_us", json!(-1)),
            ("elapsed_us", json!(1.5)),
            ("elapsed_us", json!(120_000_001)),
            ("old_ports", json!([19102, 19101, 19103])),
            ("new_ports", json!([19104, 19105, 19107])),
            ("unrecognized", Value::Null),
        ] {
            let mut altered = row.clone();
            altered[key] = value;
            assert!(
                check(&altered.to_string(), &source, &destination).is_err(),
                "{key}"
            );
        }
        let raw = row.to_string();
        for bad in [
            format!("{{\"count\":160,{}", raw.strip_prefix('{').unwrap()),
            format!("{{\"cou\\u006et\":160,{}", raw.strip_prefix('{').unwrap()),
            format!("{raw} {raw}"),
            format!("{raw}\n"),
            format!("{raw}{}", " ".repeat(4096)),
        ] {
            assert!(check(&bad, &source, &destination).is_err());
        }
    }

    #[test]
    fn rejects_swapped_malformed_and_nonunique_pins() {
        let (mut row, source, destination) = fixture();
        assert!(check(&row.to_string(), &destination, &source).is_err());
        row["old_owner_ids"].as_array_mut().unwrap().swap(0, 1);
        assert!(check(&row.to_string(), &source, &destination).is_err());

        let (mut row, source, _) = fixture();
        row["new_owner_ids"] = row["old_owner_ids"].clone();
        assert!(check(&row.to_string(), &source, &source).is_err());

        let (row, source, destination) = fixture();
        for malformed in [
            source.replace('a', "A"),
            source.replace('a', "0"),
            source.replace('a', "g"),
            format!("[{source}]"),
            format!("{source},"),
            format!("{source}\n"),
        ] {
            assert!(check(&row.to_string(), &malformed, &destination).is_err());
        }
    }
}
