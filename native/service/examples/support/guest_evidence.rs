use serde_json::Value;
use std::io;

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

fn count(row: &Value, field: &str) -> io::Result<u64> {
    row[field]
        .as_u64()
        .ok_or_else(|| invalid(format!("invalid {field}")))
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
        let trial = count(row, "trial")?;
        let pass = count(row, "pass")?;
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
        count(health, "generation")? == 1,
        "expected initial generation health",
    )?;
    for (index, group) in groups.iter().enumerate() {
        let first = 19101 + index as u64 * 3;
        let ports = [first, first + 1, first + 2];
        let is_expected_port = |(value, expected): (&Value, u64)| value.as_u64() == Some(expected);
        require(
            count(group, "group")? == index as u64
                && count(group, "weight")? == 1
                && count(group, "buckets")? == 65_536 / groups.len() as u64
                && count(group, "responding_members")? == 3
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
