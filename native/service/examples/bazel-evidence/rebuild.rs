//! Verify the two-group Bazel replacement fixture's captured evidence.
use crate::evidence::{Report, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const OUTPUTS: [&str; 6] = [
    "admin.bundle",
    "admin.sources",
    "isolated.bundle",
    "isolated.sources",
    "shop.bundle",
    "shop.sources",
];
const OTHER_GROUP: &str = "shop.bundle";
const REBUILT_MIN: u64 = OUTPUTS.len() as u64 - 1;
const HEALTH_LIMIT: usize = 8 * 1024;
const REBUILD_LIMIT: usize = 128;

pub(crate) fn verify_health(
    code: i32,
    stdout: &str,
    groups: [[u16; 3]; 2],
    generation: u64,
    failed: &[(u16, &str)],
) -> Result<()> {
    let ports: BTreeSet<_> = groups.into_iter().flatten().collect();
    if ports.len() != 6 || ports.contains(&0) {
        return Err("replacement groups must contain six distinct nonzero ports".into());
    }
    let failures: BTreeMap<_, _> = failed.iter().copied().collect();
    if failures.len() != failed.len()
        || failures.iter().any(|(port, status)| {
            !ports.contains(port)
                || !matches!(
                    *status,
                    "transport_error"
                        | "identity_mismatch"
                        | "wrong_role"
                        | "rpc_error"
                        | "timeout"
                )
        })
    {
        return Err("invalid expected owner failures".into());
    }
    let expected_code = i32::from(!failures.is_empty());
    if code != expected_code {
        return Err(format!(
            "cluster-health exited {code}, expected {expected_code}"
        ));
    }
    if stdout.len() > HEALTH_LIMIT {
        return Err("cluster-health output exceeds 8 KiB".into());
    }
    let report: Value =
        serde_json::from_str(stdout).map_err(|e| format!("invalid cluster-health JSON: {e}"))?;
    if report["generation"] != json!(generation) {
        return Err(format!(
            "cluster-health did not report generation {generation}"
        ));
    }
    let Some([first, second]) = report["groups"].as_array().map(Vec::as_slice) else {
        return Err("cluster-health must contain exactly two groups".into());
    };
    for (index, (row, ports)) in [first, second].into_iter().zip(groups).enumerate() {
        if row["group"] != json!(index)
            || row["ports"] != json!(ports)
            || row["weight"] != 1
            || row["buckets"] != 32_768
        {
            return Err(format!(
                "cluster-health group {index} has the wrong placement"
            ));
        }
        let Some([a, b, c]) = row["owners"].as_array().map(Vec::as_slice) else {
            return Err(format!(
                "cluster-health group {index} must contain three owners"
            ));
        };
        let mut responding = 0;
        for (owner, port) in [a, b, c].into_iter().zip(ports) {
            let expected = failures.get(&port).copied().unwrap_or("ok");
            if owner["port"] != json!(port) || owner["status"] != expected {
                return Err(format!(
                    "cluster-health group {index} expected owner {port} to be {expected}"
                ));
            }
            responding += usize::from(expected == "ok");
        }
        let status = ["lost", "two_unavailable", "one_unavailable", "full"][responding];
        if row["responding_members"] != json!(responding) || row["status"] != status {
            return Err(format!(
                "cluster-health group {index} has inconsistent owner totals"
            ));
        }
    }
    Ok(())
}

pub(crate) fn verify_rebuilt(stdout: &str) -> Result<()> {
    if stdout.len() > REBUILD_LIMIT {
        return Err("rebuild output exceeds 128 bytes".into());
    }
    let Some(count) = stdout
        .trim()
        .strip_prefix("generation=2 rebuilt=")
        .filter(|count| !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|count| count.parse::<u64>().ok())
    else {
        return Err(format!("invalid rebuild summary: {stdout:?}"));
    };
    if count < REBUILT_MIN {
        return Err(format!(
            "rebuilt={count}, expected at least {REBUILT_MIN} objects"
        ));
    }
    Ok(())
}

pub(crate) fn verify_cold(report: &Report) -> Result<()> {
    if report.hits != 0 || report.misses != OUTPUTS.len() || report.artifacts.len() != OUTPUTS.len()
    {
        return Err("cold replacement fixture must have six artifacts, all cache misses".into());
    }
    let mut digests = BTreeSet::new();
    for name in OUTPUTS {
        let artifact = report
            .artifacts
            .get(name)
            .ok_or_else(|| format!("missing cold artifact {name}"))?;
        let hash = artifact.sha256.as_str();
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(format!("malformed SHA-256 for cold artifact {name}"));
        }
        if !digests.insert(hash) {
            return Err(format!("repeated SHA-256 for cold artifact {name}"));
        }
        // With two equal initial groups, the low bit of the first digest byte
        // selects the group. Only the shop bundle belongs to the unaffected group.
        let group = u8::from_str_radix(&hash[..2], 16)
            .map_err(|err| format!("invalid SHA-256 prefix for {name}: {err}"))?
            % 2;
        if group != u8::from(name == OTHER_GROUP) {
            return Err(format!(
                "cold artifact {name} belongs to unexpected group {group}"
            ));
        }
    }
    Ok(())
}
