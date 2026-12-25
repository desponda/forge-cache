use crate::Result;
use serde_json::{Value, json};

const SERIAL_HASH: &str = "a252dbcafadcecf3482c55d833f74cf97ce5ca0e4aa0d4f94f1b2a41e7b2ee25";
const LANE_HASH: &str = "5d3c2ddc7b491b45cc08232152215440a97a97cd1c420628db0deedf6ef99539";
const PERCENTILES: [(&str, usize); 3] = [("p50Ms", 50), ("p95Ms", 95), ("p99Ms", 99)];

fn metric(cell: &Value, name: &str) -> Result<f64> {
    cell[name]
        .as_f64()
        .filter(|value| value.is_finite() && *value >= 0.0)
        .ok_or_else(|| format!("missing or invalid measurement {name}").into())
}

fn float_slack(value: f64) -> f64 {
    value.abs() * (8.0 * f64::EPSILON)
}

fn check_rate(row: &Value, name: &str, count: u64, elapsed: f64) -> Result<()> {
    let reported = metric(row, name)?;
    let numerator = count as f64 * 1000.0;
    // Elapsed time and rates are emitted without decimal rounding.
    // Inversion maps the upper elapsed bound to the lower rate bound.
    let low = numerator / (elapsed + float_slack(elapsed));
    let high = numerator / (elapsed - float_slack(elapsed));
    let slack = float_slack(reported);
    if reported == 0.0 || reported + slack < low || reported - slack > high {
        return Err(format!("measurement {name} disagrees with elapsed time and count").into());
    }
    Ok(())
}

fn rounded_bounds(value: f64, scale: f64) -> Result<(f64, f64)> {
    let scaled = value * scale;
    if !scaled.is_finite()
        || value < 0.0
        || (value - scaled.round() / scale).abs() > float_slack(value)
    {
        return Err("invalid rounded admission latency".into());
    }
    let uncertainty = 0.5 / scale + float_slack(value);
    Ok(((value - uncertainty).max(0.0), value + uncertainty))
}

fn check_latency(row: &Value, n: usize, lanes: Option<usize>, elapsed: f64) -> Result<()> {
    let mut quantiles = [(0, (0.0, 0.0)); 3];
    let mut previous = 0.0;
    for ((rank, bounds), (name, percentile)) in quantiles.iter_mut().zip(PERCENTILES) {
        let value = metric(row, name)?;
        if value < previous {
            return Err("admission percentiles are out of order".into());
        }
        previous = value;
        *rank = (n * percentile).div_ceil(100) - 1;
        *bounds = rounded_bounds(value, 10_000.0)?;
    }
    let elapsed_upper = elapsed + float_slack(elapsed) * n as f64;
    let Some(lanes) = lanes else {
        let [(r50, (p50, _)), (r95, (p95, _)), (r99, (p99, _))] = quantiles;
        // A serial phase contains at least this much time in measured RPCs.
        let minimum = (r95 - r50) as f64 * p50 + (r99 - r95) as f64 * p95 + (n - r99) as f64 * p99;
        if minimum > elapsed_upper {
            return Err("serial percentiles cannot fit within elapsed time".into());
        }
        return Ok(());
    };

    let samples = row["samplesMs"]
        .as_array()
        .filter(|samples| samples.len() == n)
        .ok_or("missing admission samples or wrong sample count")?;
    let mut lane_elapsed = [0.0; 8];
    let mut ordered = Vec::with_capacity(n);
    for (index, sample) in samples.iter().enumerate() {
        let value = sample.as_f64().ok_or("invalid admission sample")?;
        let bounds = rounded_bounds(value, 1_000_000.0)?;
        lane_elapsed[index % lanes] += bounds.0;
        ordered.push(bounds);
    }
    if lane_elapsed[..lanes]
        .iter()
        .any(|&total| total > elapsed_upper)
    {
        return Err("lane samples cannot fit within elapsed time".into());
    }
    ordered.sort_unstable_by(|left, right| left.0.total_cmp(&right.0));
    for (rank, (p_low, p_high)) in quantiles {
        let (s_low, s_high) = ordered[rank];
        // Both fields round the same observation at different precision.
        if p_low > s_high || s_low > p_high {
            return Err("admission percentile disagrees with its nearest-rank sample".into());
        }
    }
    Ok(())
}

fn cell(row: &Value, op: &str, width: u64, warm: u64, n: u64, lanes: Option<usize>) -> Result<()> {
    if row["op"] != op
        || row["width"] != width
        || row["warm"] != warm
        || row["n"] != n
        || row["errors"] != 0
    {
        return Err(format!("unexpected admission cell {op}/{width}/{warm}/{n}").into());
    }
    let elapsed = metric(row, "elapsedMs")?;
    if elapsed + float_slack(elapsed) < 0.000_001 {
        return Err("elapsed time must represent at least one nanosecond".into());
    }
    check_rate(row, "rps", n, elapsed)?;
    check_rate(row, "blobsPerSec", n * width, elapsed)?;
    check_latency(row, n as usize, lanes, elapsed)?;
    for name in ["userMs", "systemMs", "clientCpuMs"] {
        metric(row, name)?;
    }
    let rss = |name: &str| -> Result<u64> {
        row[name]
            .as_u64()
            .ok_or_else(|| format!("missing or invalid memory measurement {name}").into())
    };
    rss("rssBeforeKiB")?;
    // The producer gets these together from the ending /proc/PID/status.
    // VmHWM can regress across snapshots; the starting high water is absent.
    if rss("rssAfterKiB")? > rss("lifetimePeakKiB")? {
        return Err("ending RSS exceeds the high water in the same sample".into());
    }
    if lanes.is_some() {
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
        ("lanes=1", [only]) => cell(only, "put", 1, 64, 512, Some(1))?,
        ("lanes=4", [only]) => cell(only, "put", 1, 64, 512, Some(4))?,
        ("lanes=8", [only]) => cell(only, "put", 1, 64, 512, Some(8))?,
        ("1,16" | "16,1", [first, second, hot]) => {
            let (one, wide) = if sequence == "1,16" {
                (first, second)
            } else {
                (second, first)
            };
            cell(one, "put", 1, 16, 128, None)?;
            cell(wide, "put", 16, 8, 128, None)?;
            cell(hot, "hot", 1, 32, 512, None)?;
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
            "elapsedMs": 2 * n, "rps": 500, "blobsPerSec": 500 * width,
            "p50Ms": 0.3, "p95Ms": 0.6, "p99Ms": 0.9,
            "userMs": 120.0, "systemMs": 8.0, "clientCpuMs": 0.0,
            "rssBeforeKiB": 500, "rssAfterKiB": 1200, "lifetimePeakKiB": 1300,
        })
    }

    fn lanes() -> Value {
        let mut report = base("lanes=4");
        let mut row = metrics("put", 1, 64, 512);
        // Deliberately shuffled. The sorted ranks 256, 487 and 507 fall
        // at different values and straddle both lower rank boundaries.
        let samples: Vec<_> = (0..512)
            .map(|i| match (i * 37) % 512 {
                0..=254 => 0.1,
                255..=485 => 0.3,
                486..=505 => 0.6,
                _ => 0.9,
            })
            .collect();
        row["samplesMs"] = json!(samples);
        row["serverCpuUsPerPut"] = json!(250.0);
        report["cells"] = json!([row]);
        report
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
    fn checks_serial_width_and_elapsed_with_unrounded_rates() {
        let mut report = base("1,16");
        report["cells"] = json!([
            metrics("put", 1, 16, 128),
            metrics("put", 16, 8, 128),
            metrics("hot", 1, 32, 512)
        ]);
        let elapsed = 136.392_999_999_999_97;
        let rps = 128_000.0 / elapsed;
        let wide = &mut report["cells"][1];
        wide["elapsedMs"] = json!(elapsed);
        wide["rps"] = json!(rps);
        wide["blobsPerSec"] = json!((2_048_000.0_f64 / elapsed).next_up());
        assert!(parse(&format!("{report}\n"), "1,16", 100).is_ok());

        report["cells"][1]["blobsPerSec"] = json!(rps);
        assert!(parse(&format!("{report}\n"), "1,16", 100).is_err());
        report["cells"][1]["blobsPerSec"] = json!(2_048_000.0 / elapsed);
        // Each percentile is below elapsed, but the slowest two calls
        // already exceed the total elapsed time.
        report["cells"][1]["p99Ms"] = json!(80.0);
        assert!(parse(&format!("{report}\n"), "1,16", 100).is_err());
    }

    #[test]
    fn refuses_wrong_corpus_counts_errors_and_lane_cpu_accounting() {
        let report = lanes();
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

    #[test]
    fn refuses_impossible_rates_latency_and_same_sample_rss() {
        let report = lanes();
        for (path, value) in [
            ("/cells/0/rps", json!(500.01)),
            ("/cells/0/blobsPerSec", json!(499.99)),
            ("/cells/0/elapsedMs", json!(1024.0001)),
            ("/cells/0/p50Ms", json!(0.1)),
            ("/cells/0/p95Ms", json!(0.3)),
            ("/cells/0/p99Ms", json!(0.6)),
            ("/cells/0/p95Ms", json!(0.60001)),
            ("/cells/0/rssAfterKiB", json!(1301)),
        ] {
            let mut damaged = report.clone();
            *damaged.pointer_mut(path).unwrap() = value;
            assert!(
                parse(&format!("{damaged}\n"), "lanes=4", 100).is_err(),
                "{path}"
            );
        }
    }

    #[test]
    fn accepts_quantile_rounding_ambiguity_and_a_lower_later_hwm() {
        let mut report = lanes();
        let row = &mut report["cells"][0];
        row["samplesMs"] = json!(vec![1.234950; 512]);
        row["rssBeforeKiB"] = json!(1301);
        for rank in ["p50Ms", "p95Ms", "p99Ms"] {
            row[rank] = json!(1.2349);
        }
        row["p99Ms"] = json!(1.235);
        assert!(parse(&format!("{report}\n"), "lanes=4", 100).is_ok());
    }

    #[test]
    fn refuses_samples_that_cannot_fit_a_single_lane() {
        let mut report = lanes();
        let row = &mut report["cells"][0];
        // Put 24 large samples on lane 0, where their durations alone
        // exceed the reported phase.
        let samples = row["samplesMs"].as_array_mut().unwrap();
        for index in (0..96).step_by(4) {
            samples[index] = json!(50.0);
        }
        // The top 24 values now drive p99. Derive p50 and p95 from the
        // mutated samples so only the impossible timing rejects the row.
        let mut sorted: Vec<_> = samples.iter().map(|s| s.as_f64().unwrap()).collect();
        sorted.sort_unstable_by(f64::total_cmp);
        for (name, index) in [("p50Ms", 255), ("p95Ms", 486), ("p99Ms", 506)] {
            row[name] = json!(sorted[index]);
        }
        assert!(parse(&format!("{report}\n"), "lanes=4", 100).is_err());
    }
}
