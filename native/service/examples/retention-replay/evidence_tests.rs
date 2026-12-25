use super::*;

fn pressure_row(trial: usize, pressure: bool, readers: Option<usize>) -> Value {
    let elapsed = 400;
    // One refusal in the final wave. Exactly three from that wave and
    // four from its predecessor must survive along with the action pin.
    let successes = if pressure { 127 } else { 128 };
    let (stored, tail, gap, inspections, refused) = if pressure {
        (8, 18, 109, 146, 1)
    } else {
        (136, 0, 0, 0, 0)
    };
    let hits: Vec<_> = if pressure {
        vec![0, 128, 129, 130, 131, 132, 133, 134]
    } else {
        (0..136).collect()
    };
    let mut row = json!({
        "version": 1, "trial": trial, "mode": if pressure {"pressure"} else {"append"},
        "writers": 4, "capacity_bytes": capacity(pressure), "elapsed_ns": elapsed,
        "verified_reopen": true, "succeeded": successes, "rejected": refused,
        "successes_per_second": successes as f64 * 1e9 / elapsed as f64,
        "p50_ns": 10, "p95_ns": 10, "p99_ns": 10,
        "results": (0..128).map(|i| json!({"ns": 10, "ok": i < successes})).collect::<Vec<_>>(),
        "survivor_indices": hits,
        "metrics": {"stored": stored, "tail": tail, "gap": gap, "full": refused, "invalid": 0,
            "inspections": inspections, "candidates": inspections, "rotations": 0}
    });
    if let Some(readers) = readers {
        let counters = |values: [usize; 6]| {
            UPLOAD
                .into_iter()
                .zip(values)
                .map(|(name, value)| format!("forge_cache_upload_{name}_total {value}"))
                .collect::<Vec<_>>()
        };
        row["readers"] = json!(readers);
        row["upload_before"] = json!(counters([8, 0, 8, 0, 0, 8]));
        row["upload"] = json!(counters([134, 2, 135, 0, 17, 108]));
        row["lanes"] = json!(vec![
            json!({"samples_ns": [10, 10], "progress": 1});
            readers
        ]);
        row["peak_rss_kib"] = Value::Null;
    }
    row
}

fn churn_row(readers: usize, second: bool) -> Value {
    let timing = json!({"n": 64, "p50_ns": 1, "p95_ns": 1, "p99_ns": 1, "max_ns": 1,
        "insufficient": true, "ops_per_second": 64e6, "samples_ns": vec![1; 64]});
    let rotations = usize::from(second);
    json!({"version": 1, "trial": 1, "policy": if second { "second-chance" } else { "fifo" },
        "readers": readers, "capacity_bytes": capacity(true), "elapsed_ns": 1000,
        "peak_rss_kib": 256, "verified_reopen": true, "block_bytes": BLOCK,
        "blob_bytes": 2 * BLOCK, "action_bytes": ACTION,
        "write": timing, "read": timing, "progress": vec![1; readers],
        "metrics": {"stored": 8, "tail": 9, "gap": 55, "full": 0, "invalid": 0,
            "inspections": 74, "candidates": 74 - rotations, "rotations": rotations}
    })
}

fn report(mode: Mode, rows: &[Value]) -> Result<Vec<Value>> {
    let text = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    check(mode, text.as_bytes())
}

#[test]
fn churn_keeps_order_and_excludes_both_policies_when_a_lane_stalls() {
    let mut rows = [
        churn_row(1, false),
        churn_row(1, true),
        churn_row(4, true),
        churn_row(4, false),
    ];
    rows[1]["progress"][0] = json!(0);
    let output = report(Mode::Churn, &rows).unwrap();
    assert_eq!(output.len(), 4);
    assert_eq!(output[0]["excluded_trials"], json!([1]));
    assert_eq!(output[1]["paired"], 0);
    assert_eq!(output[1]["read"]["p99_ns"], Value::Null);
    assert_eq!(output[2]["paired"], 1);
    rows.swap(2, 3);
    assert!(report(Mode::Churn, &rows).is_err());
    rows.swap(2, 3);
    rows[1]["metrics"]["rotations"] = json!(0);
    assert!(report(Mode::Churn, &rows).is_err());
    rows[1] = churn_row(1, true);
    rows[0]["write"]["p99_ns"] = json!(2);
    assert!(report(Mode::Churn, &rows).is_err());
}

#[test]
fn pressure_rejects_wrong_survivors_reopen_witness_or_wave_times() {
    let rows = [pressure_row(1, true, None), pressure_row(1, false, None)];
    let output = report(Mode::Pressure, &rows).unwrap();
    assert_eq!(output[0]["succeeded"]["median"], 127.0);
    assert!(report(Mode::Pressure, &rows[..1]).is_err());
    for (key, value) in [
        ("verified_reopen", json!(false)),
        ("elapsed_ns", json!(319)),
        (
            "survivor_indices",
            json!([0, 127, 129, 130, 131, 132, 133, 134]),
        ),
        (
            "survivor_indices",
            json!([0, 128, 129, 130, 131, 132, 133, 135]),
        ),
    ] {
        let mut broken = rows.clone();
        broken[0][key] = value;
        assert!(report(Mode::Pressure, &broken).is_err(), "{key}");
    }
    // Historical input permits concatenated two-trial subprocess runs.
    let mut repeated = rows.to_vec();
    repeated.extend([pressure_row(2, false, None), pressure_row(2, true, None)]);
    repeated.extend(rows);
    assert_eq!(report(Mode::Pressure, &repeated).unwrap()[0]["pairs"], 3);
}

#[test]
fn mixed_checks_queue_window_and_propagates_excluded_pairs() {
    let mut rows = [
        pressure_row(1, true, Some(0)),
        pressure_row(1, true, Some(4)),
    ];
    let output = report(Mode::Mixed, &rows).unwrap();
    assert_eq!(output[1]["read"]["n"]["median"], 8.0);
    rows[1]["lanes"][0]["progress"] = json!(0);
    let output = report(Mode::Mixed, &rows).unwrap();
    assert_eq!(output[0]["excluded_trials"], json!([1]));
    assert_eq!(output[1]["write"]["pairs"], 0);
    let mut broken = rows.clone();
    broken[1]["lanes"][0]["samples_ns"] = json!([201, 201]);
    assert!(report(Mode::Mixed, &broken).is_err());
    let mut broken = rows.clone();
    broken[1]["upload"][2] = json!("forge_cache_upload_flushes_total 134");
    assert!(report(Mode::Mixed, &broken).is_err());
    let mut broken = rows;
    broken[1]["upload"][0] = broken[1]["upload"][1].clone();
    assert!(report(Mode::Mixed, &broken).is_err());
}

#[test]
fn malformed_and_oversized_input_cannot_produce_a_summary() {
    let mut line = vec![b' '; 8193];
    line.push(b'}');
    assert!(check(Mode::Pressure, &line[..]).is_err());
    assert!(check(Mode::Mixed, &vec![b' '; LINE_BYTES + 1][..]).is_err());
    assert!(check(Mode::Churn, b"{}\n".as_slice()).is_err());
    assert!(check(Mode::Churn, b"\n".as_slice()).is_err());
}
