use crate::Result;
use serde_json::{Value, json};

const SERIAL_HASH: &str = "a252dbcafadcecf3482c55d833f74cf97ce5ca0e4aa0d4f94f1b2a41e7b2ee25";
const LANE_HASH: &str = "5d3c2ddc7b491b45cc08232152215440a97a97cd1c420628db0deedf6ef99539";

fn metric(cell: &Value, name: &str) -> Result<f64> {
    cell[name]
        .as_f64()
        .filter(|value| value.is_finite() && *value >= 0.0)
        .ok_or_else(|| format!("missing or invalid measurement {name}").into())
}

fn cell(row: &Value, op: &str, width: u64, warm: u64, n: u64, concurrent: bool) -> Result<()> {
    if row["op"] != op
        || row["width"] != width
        || row["warm"] != warm
        || row["n"] != n
        || row["errors"] != 0
    {
        return Err(format!("unexpected admission cell {op}/{width}/{warm}/{n}").into());
    }
    for name in ["elapsedMs", "rps", "blobsPerSec"] {
        if metric(row, name)? <= 0.0 {
            return Err(format!("expected a positive measurement {name}").into());
        }
    }
    let (p50, p95, p99) = (
        metric(row, "p50Ms")?,
        metric(row, "p95Ms")?,
        metric(row, "p99Ms")?,
    );
    if !(p50 <= p95 && p95 <= p99) {
        return Err("admission percentiles are out of order".into());
    }
    for name in ["userMs", "systemMs", "clientCpuMs"] {
        metric(row, name)?;
    }
    for name in ["rssBeforeKiB", "rssAfterKiB", "lifetimePeakKiB"] {
        if row[name].as_u64().is_none() {
            return Err(format!("missing or invalid memory measurement {name}").into());
        }
    }
    if concurrent {
        let samples = row["samplesMs"]
            .as_array()
            .ok_or("missing admission samples")?;
        if samples.len() != n as usize
            || !samples.iter().all(|sample| {
                sample
                    .as_f64()
                    .is_some_and(|value| value.is_finite() && value >= 0.0)
            })
        {
            return Err("wrong sample count or invalid sample in lane receipt".into());
        }
        let expected = (metric(row, "userMs")? + metric(row, "systemMs")?) * 1000.0 / n as f64;
        let actual = metric(row, "serverCpuUsPerPut")?;
        if (actual - expected).abs() > 1e-7 * expected.max(1.0) {
            return Err("lane CPU per put disagrees with server CPU totals".into());
        }
    } else if row.get("samplesMs").is_some() || row.get("serverCpuUsPerPut").is_some() {
        return Err("unexpected lane-only evidence in serial receipt".into());
    }
    Ok(())
}

pub fn parse(output: &str, sequence: &str, ticks: usize) -> Result<Value> {
    let line = output
        .strip_suffix('\n')
        .filter(|line| !line.contains(['\r', '\n']))
        .ok_or("expected exactly one newline-terminated rpc-replay receipt")?;
    let report: Value = serde_json::from_str(line)?;
    let (field, geometry, corpus, hash) = match sequence {
        "0" => ("order", json!([0]), 2320, SERIAL_HASH),
        "1,16" => ("order", json!([1, 16]), 2320, SERIAL_HASH),
        "16,1" => ("order", json!([16, 1]), 2320, SERIAL_HASH),
        "lanes=0" => ("lanes", json!(0), 576, LANE_HASH),
        "lanes=1" => ("lanes", json!(1), 576, LANE_HASH),
        "lanes=4" => ("lanes", json!(4), 576, LANE_HASH),
        "lanes=8" => ("lanes", json!(8), 576, LANE_HASH),
        _ => return Err("unknown admission trial sequence".into()),
    };
    let expected_tick = 1000.0 / ticks as f64;
    if report.as_object().is_none_or(|row| row.len() != 8)
        || report["seed"] != 42
        || report["bytes"] != 61_440
        || report["blobs"] != corpus
        || report["node"] != "rust/rpc-replay"
        || report["requestHash"] != hash
        || report[field] != geometry
        || (metric(&report, "tickMs")? - expected_tick).abs() > f64::EPSILON * expected_tick
    {
        return Err("unexpected admission trace, geometry, or runtime evidence".into());
    }
    let cells = report["cells"]
        .as_array()
        .ok_or("missing admission cells")?;
    match (sequence, cells.as_slice()) {
        ("0" | "lanes=0", []) => {}
        ("lanes=1" | "lanes=4" | "lanes=8", [only]) => cell(only, "put", 1, 64, 512, true)?,
        ("1,16" | "16,1", [first, second, hot]) => {
            let (one, wide) = if sequence == "1,16" {
                (first, second)
            } else {
                (second, first)
            };
            cell(one, "put", 1, 16, 128, false)?;
            cell(wide, "put", 16, 8, 128, false)?;
            cell(hot, "hot", 1, 32, 512, false)?;
        }
        _ => return Err("unexpected admission cell count".into()),
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base(sequence: &str) -> Value {
        let mut result = json!({
            "seed": 42, "bytes": 61440, "blobs": 2320, "node": "rust/rpc-replay",
            "tickMs": 10.0, "requestHash": SERIAL_HASH, "cells": [],
        });
        match sequence {
            "0" => result["order"] = json!([0]),
            "1,16" => result["order"] = json!([1, 16]),
            "16,1" => result["order"] = json!([16, 1]),
            "lanes=4" => {
                result["lanes"] = json!(4);
                result["blobs"] = json!(576);
                result["requestHash"] = json!(LANE_HASH);
            }
            _ => unreachable!(),
        }
        result
    }

    fn metrics(op: &str, width: u64, warm: u64, n: u64) -> Value {
        json!({
            "op": op, "width": width, "warm": warm, "n": n, "errors": 0,
            "elapsedMs": 1.0, "rps": 1.0, "blobsPerSec": 1.0,
            "p50Ms": 0.3, "p95Ms": 0.6, "p99Ms": 0.9,
            "userMs": 120.0, "systemMs": 8.0, "clientCpuMs": 0.0,
            "rssBeforeKiB": 500, "rssAfterKiB": 1200, "lifetimePeakKiB": 1300,
        })
    }

    #[test]
    fn treats_reopen_and_measured_receipts_as_distinct_contracts() {
        assert!(parse(&format!("{}\n", base("0")), "0", 100).is_ok());
        assert!(parse(&format!("{}\n", base("0")), "lanes=0", 100).is_err());
        assert!(parse(&base("0").to_string(), "0", 100).is_err());
        let mut report = base("16,1");
        report["cells"] = json!([
            metrics("put", 16, 8, 128),
            metrics("put", 1, 16, 128),
            metrics("hot", 1, 32, 512)
        ]);
        assert!(parse(&format!("{report}\n"), "16,1", 100).is_ok());
        report["cells"].as_array_mut().unwrap().swap(0, 1);
        assert!(parse(&format!("{report}\n"), "16,1", 100).is_err());
    }

    #[test]
    fn refuses_wrong_corpus_counts_errors_and_lane_cpu_accounting() {
        let mut report = base("lanes=4");
        let mut cell = metrics("put", 1, 64, 512);
        cell["samplesMs"] = json!(vec![0.5; 512]);
        cell["serverCpuUsPerPut"] = json!(250.0);
        report["cells"] = json!([cell]);
        assert!(parse(&format!("{report}\n"), "lanes=4", 100).is_ok());
        for (path, value) in [
            ("/blobs", json!(575)),
            ("/requestHash", json!(SERIAL_HASH)),
            ("/lanes", json!(8)),
            ("/cells/0/errors", json!(1)),
            ("/cells/0/n", json!(511)),
            ("/cells/0/samplesMs", json!([1.0])),
            ("/cells/0/serverCpuUsPerPut", json!(251.0)),
        ] {
            let mut damaged = report.clone();
            *damaged.pointer_mut(path).unwrap() = value;
            assert!(
                parse(&format!("{damaged}\n"), "lanes=4", 100).is_err(),
                "{path}"
            );
        }
    }
}
