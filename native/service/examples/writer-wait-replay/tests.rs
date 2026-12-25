use super::*;

fn fixture(version: u64, rounds: usize) -> Vec<Value> {
    // This oracle spells out the two first-round orders and fixed raw
    // sample values rather than calling the validator's rank or lock helpers.
    let order = [
        [0, 1, 4],
        [1, 4, 0],
        [4, 0, 1],
        [4, 1, 0],
        [1, 0, 4],
        [0, 4, 1],
    ];
    let timing = json!({"samples": (1..=128).rev().collect::<Vec<_>>(), "p50":64, "p95":122, "p99":127, "max":128});
    let mut rows = Vec::new();
    for (round, widths) in order[..rounds].iter().enumerate() {
        for readers in widths {
            let mut row = json!({
                "version":version, "pause_us":1000, "round":round+1, "readers":readers,
                "cycles":128, "bytes":262144, "verified_reopen":true, "timeout":false,
                "wait_ns":timing, "hold_ns":timing, "elapsed_ns":20000+round,
                "reads": vec![json!({"old":2,"new":3,"survivor":5,"generations":4}); *readers],
                "insufficient":false,
            });
            if version == 1 {
                rows.push(row);
            } else {
                let [a, b] = if round % 2 == 0 {
                    ["std", "tokio"]
                } else {
                    ["tokio", "std"]
                };
                row["lock"] = json!(a);
                rows.push(row.clone());
                row["lock"] = json!(b);
                rows.push(row);
            }
        }
    }
    rows
}

fn replay(rows: &[Value]) -> Result<(Vec<Value>, bool)> {
    let ndjson = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    summarize(ndjson.as_bytes())
}

#[test]
fn v1_keeps_excluded_trials_in_the_coverage_summary() {
    let mut rows = fixture(1, 2);
    rows[1]["timeout"] = json!(true);
    rows[3]["reads"][0] = json!({"old":0,"new":0,"survivor":0,"generations":0});
    rows[3]["insufficient"] = json!(true);

    let (summary, timed_out) = replay(&rows).unwrap();
    assert!(timed_out);
    assert_eq!(summary.len(), 3);
    assert!(!summary[0].as_object().unwrap().contains_key("lock"));
    assert_eq!(
        summary[0]["elapsed_ns"],
        json!({"min":20000,"median":20000.5,"max":20001})
    );
    assert_eq!(summary[0]["zero_snapshot_trials"], 2);
    assert_eq!(
        summary[1],
        json!({
            "version":1,"pause_us":1000,"readers":1,"usable":0,
            "insufficient_rounds":[2],"timeout_rounds":[1],
            "reader_generations":{"min":0,"median":2,"max":4},
            "all_elapsed_ns":{"min":20000,"median":20000.5,"max":20001},
            "total_snapshots":5,"zero_snapshot_trials":1,"snapshots":null,"elapsed_ns":null,
            "wait_ns":{"p50":null,"p95":null,"p99":null,"max":null},
            "hold_ns":{"p50":null,"p95":null,"p99":null,"max":null},
        })
    );
    assert_eq!(
        summary[2]["wait_ns"]["p95"],
        json!({"min":122,"median":122,"max":122})
    );
}

#[test]
fn v2_requires_alternating_pairs_and_preserves_summary_order() {
    let rows = fixture(2, 2);
    let (summary, timed_out) = replay(&rows).unwrap();
    assert!(!timed_out);
    let identities: Vec<_> = summary
        .iter()
        .map(|row| {
            (
                row["readers"].as_u64().unwrap(),
                row["lock"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        identities,
        [
            (0, "std"),
            (0, "tokio"),
            (1, "std"),
            (1, "tokio"),
            (4, "std"),
            (4, "tokio")
        ]
    );
    assert!(summary.iter().all(|row| row["usable"] == 2));
    let mut swapped = rows.clone();
    swapped.swap(6, 7);
    assert!(replay(&swapped).is_err());
    assert!(replay(&rows[..11]).is_err());
    assert!(replay(&fixture(2, 6)).is_ok());
    let mut extra = fixture(2, 6);
    extra.push(extra[0].clone());
    assert!(replay(&extra).is_err());
}

#[test]
fn rejects_bad_identity_timing_and_reader_accounting() {
    let rows = fixture(1, 1);
    for (field, changed) in [
        ("version", json!(2)),
        ("pause_us", json!(0)),
        ("round", json!(2)),
        ("readers", json!(4)),
        ("cycles", json!(127)),
        ("bytes", json!(0)),
        ("verified_reopen", json!(false)),
        ("lock", Value::Null),
        ("insufficient", json!(true)),
        ("timeout", json!(1)),
        ("elapsed_ns", json!(16511)),
        ("elapsed_ns", json!(9007199254740992u64)),
    ] {
        let mut bad = rows.clone();
        bad[1][field] = changed;
        assert!(replay(&bad).is_err(), "accepted invalid {field}");
    }
    for (field, changed) in [
        ("survivor", json!(6)),
        ("generations", json!(1)),
        ("generations", json!(6)),
        ("old", json!(0.5)),
    ] {
        let mut bad = rows.clone();
        bad[1]["reads"][0][field] = changed;
        assert!(replay(&bad).is_err(), "accepted invalid reader {field}");
    }
    let mut bad = rows.clone();
    bad[1]["hold_ns"]["samples"].as_array_mut().unwrap().pop();
    assert!(replay(&bad).is_err());
    bad = rows.clone();
    bad[1]["wait_ns"]["p99"] = json!(128);
    assert!(replay(&bad).is_err());

    let mut excessive = rows;
    for reader in excessive[2]["reads"].as_array_mut().unwrap() {
        *reader = json!({"old":9007199254740991u64, "new":0, "survivor":9007199254740991u64, "generations":63});
    }
    excessive[2]["insufficient"] = json!(true);
    assert!(replay(&excessive).is_err());
}

#[test]
fn line_limit_counts_bytes_and_accepts_a_final_line_without_newline() {
    let rows: Vec<_> = fixture(1, 1)
        .into_iter()
        .map(|row| row.to_string())
        .collect();
    let pad = " ".repeat(MAX_LINE - rows[0].len());
    let exact = format!("{}{pad}\n{}\n{}", rows[0], rows[1], rows[2]);
    assert!(summarize(exact.as_bytes()).is_ok());
    assert!(summarize(format!(" {exact}").as_bytes()).is_err());
    assert!(summarize(format!("{exact}\n\n").as_bytes()).is_err());
    assert!(summarize(&b""[..]).is_err());
}
