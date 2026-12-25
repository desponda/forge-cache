use serde_json::Value;
use std::{collections::BTreeSet, io};

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

fn require(condition: bool, reason: &'static str) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(invalid(reason))
    }
}

pub(super) fn number(row: &Value, field: &str) -> io::Result<u64> {
    row[field]
        .as_u64()
        .ok_or_else(|| invalid(format!("invalid {field}")))
}

pub(super) fn text<'a>(row: &'a Value, field: &str) -> io::Result<&'a str> {
    row[field]
        .as_str()
        .ok_or_else(|| invalid(format!("expected a string for {field}")))
}

pub(super) fn positive_metric(row: &Value, field: &str) -> io::Result<f64> {
    row[field]
        .as_f64()
        .filter(|value| value.is_finite() && *value > 0.0)
        .ok_or_else(|| invalid(format!("expected a positive finite {field}")))
}

pub(super) fn rpc_timing(row: &Value, calls: u64, clients: u64) -> io::Result<(f64, f64)> {
    let elapsed = positive_metric(row, "elapsedMs")?;
    let rpc = &row["rpcMs"];
    let mut previous_rank = 0;
    let mut previous_value = 0.0;
    let mut required_lane_time = 0.0;
    for (percentile, field) in [(50, "p50"), (95, "p95"), (99, "p99")] {
        let rank = (calls * percentile).div_ceil(100);
        let value = positive_metric(rpc, field)?;
        require(
            previous_value <= value
                && value <= elapsed
                && (previous_rank != rank || previous_value == value),
            "RPC percentiles disagree with ordering, sample count or elapsed time",
        )?;
        // Sorted samples from this rank onward spend at least the increment
        // over the previous percentile. Measure in elapsed-time units so the
        // bound is finite even for very large reported times.
        required_lane_time += (value - previous_value) / elapsed * (calls - rank + 1) as f64;
        previous_rank = rank;
        previous_value = value;
    }
    require(
        required_lane_time <= clients as f64 * (1.0 + 1e-12),
        "RPC percentiles exceed client lane time",
    )?;
    Ok((elapsed, previous_value))
}

pub(super) fn check_device_boot(device: &Value, usage_boot: &str) -> io::Result<()> {
    require(
        usage_boot == text(device, "boot_id")?,
        "device boot ID differs from its guest-usage delta",
    )
}

pub(super) fn check_linked_boots<'a>(
    router_boot: &str,
    boots: impl IntoIterator<Item = io::Result<&'a str>>,
) -> io::Result<()> {
    let mut seen = BTreeSet::new();
    for (index, boot) in boots.into_iter().enumerate() {
        let boot = boot?;
        require(
            index != 0 || boot == router_boot,
            "router boot ID differs from scale evidence",
        )?;
        require(seen.insert(boot), "guest boot ID reused within scale phase")?;
    }
    Ok(())
}

pub(super) fn valid_boot_id(id: &str) -> bool {
    id.len() == 36
        && id != "00000000-0000-0000-0000-000000000000"
        && id.bytes().enumerate().all(|(i, byte)| match i {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase(),
        })
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Evidence {
    pub series: String,
    pub service_build: String,
    pub client_build: String,
    pub source: String,
    pub trial: u64,
    pub pass: u64,
    pub boot_id: String,
    pub owners: u64,
}

impl Evidence {
    pub fn read(row: &Value) -> io::Result<Self> {
        require(
            row.as_object().is_some_and(|fields| fields.len() == 10)
                && row["schema"] == "guest-scale-evidence-v1",
            "expected one guest-scale-evidence-v1 record with health and verify reports",
        )?;
        let series = label(row, "series")?;
        let service_build = fingerprint(row, "serviceBuild")?;
        let client_build = fingerprint(row, "clientBuild")?;
        let source = label(row, "source")?;
        require(
            matches!(source.as_str(), "capture" | "legacy-log"),
            "expected capture or legacy-log evidence",
        )?;
        let trial = number(row, "trial")?;
        let pass = number(row, "pass")?;
        require(
            trial != 0 && (1..=4).contains(&pass),
            "invalid trial or pass number",
        )?;
        let boot_id = label(row, "routerBootId")?;
        require(valid_boot_id(&boot_id), "invalid router boot ID")?;
        Ok(Self {
            series,
            service_build,
            client_build,
            source,
            trial,
            pass,
            boot_id,
            owners: topology(&row["health"])?,
        })
    }
}

fn fingerprint(row: &Value, field: &str) -> io::Result<String> {
    row[field]
        .as_str()
        .filter(|value| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        })
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("invalid {field} SHA-256 fingerprint")))
}

fn label(row: &Value, field: &str) -> io::Result<String> {
    row[field]
        .as_str()
        .filter(|value| {
            (1..=128).contains(&value.len())
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("invalid {field}")))
}

fn topology(health: &Value) -> io::Result<u64> {
    let groups = health["groups"]
        .as_array()
        .filter(|groups| matches!(groups.len(), 1 | 2 | 4))
        .ok_or_else(|| invalid("expected health for one, two or four groups"))?;
    require(
        number(health, "generation")? == 1,
        "expected initial generation health",
    )?;
    for (index, group) in groups.iter().enumerate() {
        let first = 19101 + index as u64 * 3;
        let ports = [first, first + 1, first + 2];
        let is_expected_port = |(value, expected): (&Value, u64)| value.as_u64() == Some(expected);
        require(
            number(group, "group")? == index as u64
                && number(group, "weight")? == 1
                && number(group, "buckets")? == 65_536 / groups.len() as u64
                && number(group, "responding_members")? == 3
                && group["status"] == "full"
                && group["ports"].as_array().is_some_and(|list| {
                    list.len() == ports.len() && list.iter().zip(ports).all(is_expected_port)
                })
                && group["owners"].as_array().is_some_and(|list| {
                    list.len() == ports.len()
                        && list.iter().zip(ports).all(|(owner, port)| {
                            is_expected_port((&owner["port"], port)) && owner["status"] == "ok"
                        })
                }),
            "guest health disagrees with the full ordered initial topology",
        )?;
    }
    Ok(groups.len() as u64 * 3)
}
