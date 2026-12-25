use super::process::{Result, invalid};
use serde_json::{Value, json};

pub const COMPANION_FIRST: u32 = 1 << 31;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    Seed,
    Verify,
    Unavailable,
    Missing,
    ReadOnly,
    OwnerOutage,
}

impl Probe {
    fn name(self) -> &'static str {
        match self {
            Self::Seed => "seed",
            Self::Verify => "verify",
            Self::Unavailable => "unavailable",
            Self::Missing => "missing",
            Self::ReadOnly => "read-only",
            Self::OwnerOutage => "owner-outage",
        }
    }

    pub fn args(self, port: u16, first: u32, count: u8) -> [String; 4] {
        [
            self.name().into(),
            port.to_string(),
            first.to_string(),
            count.to_string(),
        ]
    }

    pub fn receipt(self, stdout: &[u8], port: u16, first: u32, count: u8) -> Result<Value> {
        let line = stdout
            .strip_suffix(b"\n")
            .filter(|line| !line.contains(&b'\n') && !line.contains(&b'\r'))
            .ok_or_else(|| invalid("expected exactly one newline-terminated probe receipt"))?;
        let actual: Value = serde_json::from_slice(line)
            .map_err(|error| invalid(format!("invalid probe receipt JSON: {error}")))?;
        let count = u64::from(count);
        let first = u64::from(first);
        let verify = matches!(self, Self::Seed | Self::Verify | Self::ReadOnly);
        let refusals = matches!(self, Self::Unavailable | Self::ReadOnly | Self::OwnerOutage);
        let refused_first = match self {
            Self::Unavailable | Self::OwnerOutage => Some(first),
            Self::ReadOnly => Some(first + u64::from(COMPANION_FIRST)),
            _ => None,
        };
        let retryable_range = match self {
            Self::ReadOnly => 0..=4 * count,
            Self::OwnerOutage => 4 * count..=4 * count,
            _ => 0..=0,
        };
        let retryable = actual["retryable_presence_probes"]
            .as_u64()
            .filter(|probes| retryable_range.contains(probes))
            .ok_or_else(|| invalid("invalid retryable presence count in probe receipt"))?;
        let expected = json!({
            "schema": "forge-quorum-probe-v1",
            "mode": self.name(),
            "port": port,
            "first": first,
            "count": count,
            "verified_records": if verify { count } else { 0 },
            "verified_bytes": if verify { (first..first + count).map(record_bytes).sum() } else { 0u64 },
            "missing_records": if self == Self::Missing { count } else { 0 },
            "refused_first": refused_first,
            "refused_blob_writes": if refusals { 3 * count } else { 0 },
            "refused_action_updates": if refusals { count } else { 0 },
            "refused_action_reads": if matches!(self, Self::Unavailable | Self::OwnerOutage) { count } else { 0 },
            "retryable_presence_probes": retryable,
        });
        if actual != expected {
            return Err(invalid(format!(
                "probe receipt does not match expected evidence {expected}"
            )));
        }
        Ok(actual)
    }
}

// The v1 corpus has 131,226 fixed bytes per record and three size cycles.
fn record_bytes(id: u64) -> u64 {
    131_226 + 4093 * (id % 9) + 8191 * (id % 7) + 131 * (id % 5)
}
