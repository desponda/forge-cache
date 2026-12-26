//! Verify the fixed interrupted read and three acknowledged duplicate CAS writes.
use crate::{Result, evidence, require};
use serde_json::{Value, json};

const MAX_US: u64 = 60_000_000;
const WRITE_DIGEST: &str = "49d9f86c97f3e6b060a43908470d6c74b93e7bddad1859b796be274f16bf4fbe";

fn times(value: &Value) -> Option<[u64; 3]> {
    let [a, b, c] = value.as_array()?.as_slice() else {
        return None;
    };
    let result = [a.as_u64()?, b.as_u64()?, c.as_u64()?];
    (result.is_sorted() && result[2] <= MAX_US).then_some(result)
}

pub(super) fn check(line: &str, respawn: &Value) -> Result<Value> {
    require(line.len() <= 1536, "oversized pool continuity receipt")?;
    let mut row = evidence::parse(line).map_err(|error| error.to_string())?;
    let number = |name: &str| {
        row[name]
            .as_u64()
            .filter(|&value| value <= MAX_US)
            .ok_or_else(|| format!("invalid continuity field {name}"))
    };
    let prefix = number("prefix_us")?;
    let kill = number("kill_us")?;
    let start = number("gap_start_us")?;
    let end = number("gap_end_us")?;
    let ready = number("replacement_ready_us")?;
    let client = number("client_port")?;
    let Some((before, during, after, retry)) = (|| {
        let [before, during, after] = row["writes_us"].as_array()?.as_slice() else {
            return None;
        };
        Some((
            times(before)?,
            times(during)?,
            times(after)?,
            times(&row["read_retry_us"])?,
        ))
    })() else {
        return Err("missing or disordered write and retry intervals".into());
    };
    let transport = row["transport"]
        .as_str()
        .filter(|kind| matches!(*kind, "io" | "reset" | "goaway"))
        .ok_or("held read must report a recognized transport failure")?;
    require(
        (1024..=65535).contains(&client)
            && client != 19000
            && before[2] <= prefix
            && prefix <= kill
            && kill <= start
            && start < end
            && end <= ready
            && ready <= after[0]
            && start <= during[0]
            && during[2] <= end
            && start <= retry[0]
            && retry[2] <= end
            && retry[1].max(during[0]) < retry[2].min(during[1]),
        "continuity activity did not fit the observed worker fault and recovery windows",
    )?;
    require(
        row == json!({
            "schema": "forge-quorum-growth-probe-v1", "event": "pool_continuity",
            "boot": respawn["boot"], "port": 19000,
            "retired": respawn["retired"], "survivor": respawn["survivor"],
            "replacement": respawn["replacement"],
            "read_id": 255, "write_id": 262, "client_port": client, "write_sha256": WRITE_DIGEST,
            "prefix_wire_bytes": 16384, "prefix_us": prefix, "kill_us": kill,
            "gap_start_us": start, "gap_end_us": end, "replacement_ready_us": ready,
            "transport": transport, "read_failures": 1, "write_refusals": 0,
            "writes_acknowledged": 3, "writes_verified": 3, "retry_verified_bytes": 131072,
            "read_retry_us": retry, "writes_us": [before, during, after], "passed": true,
        }),
        "continuity proof disagrees with the exact worker, payload or outcome counts",
    )?;
    row["interruption_to_verified_us"] = json!(retry[2] - retry[0]);
    row["kill_to_verified_us"] = json!(retry[2] - kill);
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_cross_trial_interruption_and_false_green_writes() {
        let boot = "11111111-2222-4333-8444-555555555555";
        let respawn = json!({"boot":boot, "retired":31, "survivor":32, "replacement":33});
        let row = json!({
            "schema":"forge-quorum-growth-probe-v1","event":"pool_continuity",
            "boot":boot,"port":19000,"retired":31,"survivor":32,"replacement":33,
            "read_id":255,"write_id":262,"client_port":39077,
            "write_sha256":"49d9f86c97f3e6b060a43908470d6c74b93e7bddad1859b796be274f16bf4fbe",
            "prefix_wire_bytes":16384,"prefix_us":20,"kill_us":22,"gap_start_us":25,
            "gap_end_us":66,"replacement_ready_us":80,"transport":"reset",
            "read_failures":1,"write_refusals":0,"writes_acknowledged":3,"writes_verified":3,
            "retry_verified_bytes":131072,"read_retry_us":[26,30,49],
            "writes_us":[[1,8,15],[28,45,60],[85,105,126]],"passed":true,
        });
        let verified = check(&row.to_string(), &respawn).unwrap();
        assert_eq!(verified["interruption_to_verified_us"], 23);
        assert_eq!(verified["kill_to_verified_us"], 27);
        for (field, tampered) in [
            ("retired", json!(30)),
            ("boot", json!("wrong trial")),
            ("read_failures", json!(0)),
            ("transport", json!("permission-denied")),
            ("read_retry_us", json!([26, 30, 68])),
            ("read_retry_us", json!([26, 27, 28])),
            // The readback ran concurrently, but the write itself was
            // already acknowledged before the retry started.
            (
                "writes_us",
                json!([[1, 8, 15], [28, 29, 60], [85, 105, 126]]),
            ),
            ("write_refusals", json!(1)),
            ("writes_verified", json!(2)),
            (
                "writes_us",
                json!([[1, 8, 15], [28, 45, 67], [85, 105, 126]]),
            ),
            (
                "writes_us",
                json!([[1, 8, 15], [28, 45, 60], [79, 105, 126]]),
            ),
            ("write_sha256", json!("different digest")),
        ] {
            let mut bad = row.clone();
            bad[field] = tampered;
            assert!(
                check(&bad.to_string(), &respawn).is_err(),
                "accepted {field}"
            );
        }
        let repeated =
            row.to_string()
                .replacen("\"retired\":31", "\"retired\":31,\"retired\":31", 1);
        assert!(check(&repeated, &respawn).is_err());
    }
}
