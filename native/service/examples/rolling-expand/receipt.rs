use super::{RECEIPT_LIMIT, Result};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub(super) const MAX_ADDITIONS: usize = 8;
const INLINE_STORES: usize = 8;
pub(super) const MAX_STORES: usize = 1024;
pub(super) const ROSTER_LIMIT: usize = 80 * 1024;

pub(super) fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && value.bytes().any(|b| b != b'0')
}

pub(super) fn string(value: &Value) -> Result<&str> {
    value
        .as_str()
        .ok_or_else(|| "expected a string in rolling evidence".into())
}

fn pin_field(value: &Value, field: &str) -> Result<String> {
    let text = string(&value[field])?;
    if !digest(text) {
        return Err(format!("invalid {field} in rolling evidence").into());
    }
    Ok(text.into())
}

pub(super) fn members<'a>(
    entries: impl IntoIterator<Item = &'a str>,
    limit: usize,
) -> Result<Vec<String>> {
    let mut ports = BTreeSet::new();
    let mut pins = BTreeSet::new();
    let mut parsed = Vec::new();
    for entry in entries {
        let (port, pin) = entry.split_once('=').ok_or("expected PORT=PIN entries")?;
        let number: u16 = port.parse()?;
        if number == 0
            || number.to_string() != port
            || !digest(pin)
            || !ports.insert(number)
            || !pins.insert(pin)
            || parsed.len() == limit
        {
            return Err(
                format!("expected at most {limit} unique canonical owner ports and pins").into(),
            );
        }
        parsed.push(entry.into());
    }
    if parsed.is_empty() {
        return Err("expected at least one owner".into());
    }
    Ok(parsed)
}

pub(super) fn additions(list: &str) -> Result<Vec<String>> {
    if list.len() > MAX_ADDITIONS * 71 {
        return Err("oversized additions list".into());
    }
    members(list.split(','), MAX_ADDITIONS)
}

pub(super) fn desired(list: &str) -> Result<Vec<String>> {
    // Five port digits, '=', sixty-four pin digits and a separator.
    if list.len() > MAX_STORES * 71 {
        return Err("oversized desired CAS roster".into());
    }
    members(list.split(','), MAX_STORES)
}

pub(super) fn roster(value: &Value, limit: usize) -> Result<Vec<String>> {
    let entries = value.as_array().ok_or("missing CAS roster")?;
    if entries.len() > limit {
        return Err("oversized CAS roster".into());
    }
    members(
        entries.iter().map(string).collect::<Result<Vec<_>>>()?,
        limit,
    )
}

#[derive(Clone)]
pub(super) struct Receipt {
    pub(super) raw: Vec<u8>,
    pub(super) root: String,
    pub(super) head: String,
    pub(super) fleet: String,
    pub(super) generation: u64,
    // Compact evidence keeps no member list until its own diagnostic is verified.
    pub(super) roster: Vec<String>,
    pub(super) count: usize,
    pub(super) info: Value,
}

impl Receipt {
    pub(super) fn parse(raw: Vec<u8>) -> Result<Self> {
        if raw.len() > RECEIPT_LIMIT {
            return Err("oversized rolling receipt".into());
        }
        let info: Value = serde_json::from_slice(&raw)?;
        if info.as_object().map(|o| o.len()) != Some(11) || format!("{info}\n").as_bytes() != raw {
            return Err("expected exact canonical rolling receipt".into());
        }
        let root = pin_field(&info, "root_id")?;
        let head = pin_field(&info, "head_sha256")?;
        let fleet = pin_field(&info, "fleet_sha256")?;
        pin_field(&info, "base_sha256")?;
        pin_field(&info, "proposal_root")?;
        let parent = string(&info["parent_sha256"])?;
        let generation = info["generation"].as_u64().ok_or("invalid generation")?;
        let phase = string(&info["phase"])?;
        let (roster, count) = match (info.get("cas"), info.get("cas_count")) {
            (Some(value), None) => {
                let members = roster(value, INLINE_STORES)?;
                let count = members.len();
                (members, count)
            }
            (None, Some(value)) => {
                let count = value
                    .as_u64()
                    .filter(|&n| n > INLINE_STORES as u64 && n <= MAX_STORES as u64)
                    .ok_or("invalid compact CAS count")?;
                (Vec::new(), count as usize)
            }
            _ => return Err("expected one CAS receipt representation".into()),
        };
        let valid_change = match (string(&info["change"])?, generation) {
            ("initial", 0) => {
                phase == "active" && parent == "0".repeat(64) && info["replaced_slot"].is_null()
            }
            ("append", 1..) => digest(parent) && info["replaced_slot"].is_null(),
            ("replace", 1..) => {
                digest(parent)
                    && info["replaced_slot"]
                        .as_u64()
                        .is_some_and(|i| i < count as u64)
            }
            _ => false,
        };
        if !matches!(phase, "active" | "prepared")
            || !valid_change
            || parent == head
            || info.get("replaced_slot").is_none()
        {
            return Err("invalid rolling phase or transition receipt".into());
        }
        Ok(Self {
            raw,
            root,
            head,
            fleet,
            generation,
            roster,
            count,
            info,
        })
    }

    pub(super) fn compact(&self) -> bool {
        self.count > INLINE_STORES
    }

    pub(super) fn attach(&mut self, raw: &[u8]) -> Result<()> {
        if !self.compact() || raw.len() > ROSTER_LIMIT {
            return Err("unexpected or oversized roster diagnostic".into());
        }
        let mut wrapper: Value = serde_json::from_slice(raw)?;
        if format!("{wrapper}\n").as_bytes() != raw {
            return Err("expected canonical roster diagnostic".into());
        }
        let object = wrapper
            .as_object_mut()
            .filter(|obj| obj.len() == 1)
            .ok_or("expected a roster diagnostic envelope")?;
        let mut row = object.remove("roster").ok_or("missing roster diagnostic")?;
        let fields = row.as_object_mut().ok_or("invalid roster diagnostic")?;
        if fields.contains_key("cas_count") {
            return Err("unexpected count in roster diagnostic".into());
        }
        let owners = fields
            .remove("cas")
            .ok_or("missing diagnostic CAS roster")?;
        let owners = roster(&owners, MAX_STORES)?;
        fields.insert("cas_count".into(), json!(owners.len()));
        if row != self.info {
            return Err("roster diagnostic disagrees with its receipt".into());
        }
        self.roster = owners;
        Ok(())
    }

    pub(super) fn active(&self) -> bool {
        self.info["phase"] == "active"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(value: &Value) -> Vec<u8> {
        format!("{value}\n").into_bytes()
    }

    fn fixture_members(count: usize) -> Vec<String> {
        (1..=count)
            .map(|i| format!("{}={i:064x}", 19000 + i))
            .collect()
    }

    fn receipt(count: usize) -> Value {
        json!({
            "base_sha256":"a".repeat(64), "fleet_sha256":"b".repeat(64),
            "root_id":"c".repeat(64), "proposal_root":"d".repeat(64),
            "phase":"prepared", "generation":2, "parent_sha256":"e".repeat(64),
            "head_sha256":"f".repeat(64), "change":"append", "replaced_slot":null,
            "cas_count":count,
        })
    }

    fn diagnostic(row: &Value, members: &[String]) -> Value {
        let mut view = row.clone();
        view.as_object_mut().unwrap().remove("cas_count");
        view["cas"] = json!(members);
        json!({"roster":view})
    }

    #[test]
    fn rolling_expand_cli_diagnostic_cannot_substitute_a_different_receipt() {
        let row = receipt(9);
        let members = fixture_members(9);
        let roster = diagnostic(&row, &members);
        let raw = encode(&row);
        let mut compact = Receipt::parse(raw.clone()).unwrap();
        for (field, other) in [
            ("base_sha256", json!("9".repeat(64))),
            ("root_id", json!("9".repeat(64))),
            ("fleet_sha256", json!("9".repeat(64))),
            ("proposal_root", json!("9".repeat(64))),
            ("phase", json!("active")),
            ("generation", json!(1)),
            ("parent_sha256", json!("9".repeat(64))),
            ("head_sha256", json!("9".repeat(64))),
            ("replaced_slot", json!(0)),
        ] {
            let mut wrong = roster.clone();
            wrong["roster"][field] = other;
            assert!(compact.attach(&encode(&wrong)).is_err(), "{field}");
        }
        assert!(
            compact
                .attach(&encode(&diagnostic(&row, &members[..8])))
                .is_err()
        );
        let mut duplicate = members.clone();
        duplicate[8] = duplicate[0].clone();
        assert!(
            compact
                .attach(&encode(&diagnostic(&row, &duplicate)))
                .is_err()
        );
        assert!(compact.attach(&encode(&row)).is_err());
        assert!(Receipt::parse(encode(&roster)).is_err());
        compact.attach(&encode(&roster)).unwrap();
        assert_eq!(compact.raw, raw);
        assert_eq!(compact.roster, members);
    }

    #[test]
    fn rolling_expand_cli_bounds_additions_and_receipt_representations_separately() {
        let members = fixture_members(MAX_STORES);
        assert!(additions(&members[..8].join(",")).is_ok());
        assert!(additions(&members[..9].join(",")).is_err());
        assert!(Receipt::parse(encode(&receipt(8))).is_err());
        assert!(Receipt::parse(encode(&receipt(MAX_STORES + 1))).is_err());
        let row = receipt(MAX_STORES);
        let mut compact = Receipt::parse(encode(&row)).unwrap();
        compact
            .attach(&encode(&diagnostic(&row, &members)))
            .unwrap();
        assert_eq!(compact.roster.len(), MAX_STORES);
        let mut inline = row;
        inline.as_object_mut().unwrap().remove("cas_count");
        inline["cas"] = json!(members[..9]);
        assert!(Receipt::parse(encode(&inline)).is_err());
        inline["cas"] = json!(members[..8]);
        assert!(Receipt::parse(encode(&inline)).is_ok());
    }
}
