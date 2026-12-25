use super::*;

fn load(mode: &str, first: u64, count: u64) -> Value {
    json!({
        "workload": "guest-load-v1",
        "mode": mode,
        "port": 19000,
        "first": first,
        "count": count,
        "blobBytes": 131072,
        "totalBytes": count * 131072,
        "batchItems": 16,
        "rpcCalls": count.div_ceil(16),
    })
}

fn scale_load(mode: &str, first: u64, count: u64) -> Value {
    let mut record = load(mode, first, count);
    record["workload"] = json!("guest-load-scale-v1");
    record["requestedCount"] = json!(count);
    record["clients"] = json!(2);
    record["successfulRpcCalls"] = record["rpcCalls"].clone();
    record["failedRpcCalls"] = json!(0);
    record["failures"] = json!([]);
    record["passed"] = json!(true);
    record
}

fn device(guest: u64, read: u64, write: u64, flushes: Option<u64>) -> Value {
    json!({
        "guest": guest,
        "role": if guest == 1 { "router" } else { "owner" },
        "device": "vda",
        "disk": {
            "read_bytes": read,
            "write_bytes": write,
            "flushes": flushes,
            "logical_bytes": 0,
            "write_amplification": null,
        }
    })
}

fn phase(name: &str, kind: &str, loads: Vec<Value>, devices: Vec<Value>) -> Value {
    json!({"phase": name, "kind": kind, "groups": 1, "loads": loads, "devices": devices})
}

fn manifest(baseline: Vec<Value>, phases: Vec<Value>) -> Value {
    json!({"schema": "forge-guest-cost-input-v1", "baseline": baseline, "phases": phases})
}

fn idle_devices() -> Vec<Value> {
    (1..=4).map(|i| device(i, 0, 0, Some(0))).collect()
}

#[test]
fn counts_original_payload_once_and_keeps_router_separate() {
    let mut devices = vec![
        device(4, 2048, 144_384, Some(3)),
        device(1, 0, 8192, Some(1)),
        device(2, 512, 139_264, Some(3)),
        device(3, 1024, 140_288, Some(2)),
    ];
    for d in &mut devices {
        d["network"] = json!({"rx_bytes": 1000, "tx_bytes": 2000});
    }
    let input = manifest(
        vec![],
        vec![phase(
            "seed-1",
            "seed",
            vec![scale_load("seed", 0, 1)],
            devices,
        )],
    );
    let report = summarize(&input).unwrap();
    let p = &report["phases"][0];
    assert_eq!(p["unique_seed_bytes"], 131_072);
    assert_eq!(p["nominal_three_copy_payload_bytes"], 393_216);
    assert_eq!(p["owners"]["read_bytes"], 3584);
    assert_eq!(p["owners"]["write_bytes"], 423_936);
    assert_eq!(p["owners"]["write_bytes_per_unique_seed_byte"], 3.234375);
    assert_eq!(p["owners"]["flushes"], 8);
    assert_eq!(p["router"]["write_bytes"], 8192);
    assert_eq!(p["router"]["write_bytes_per_unique_seed_byte"], 0.0625);
    assert_eq!(p["all_guests"]["write_bytes"], 432_128);
    assert_eq!(
        p["all_guests"]["write_bytes_per_unique_seed_byte"],
        3.296875
    );
    assert_eq!(
        p["all_guests"]["network"],
        json!({"rx_bytes":4000,"tx_bytes":8000})
    );
    assert_eq!(p["devices"][3]["guest"], 4);
    assert_eq!(p["stable_hit_items"], Value::Null);
}

#[test]
fn stable_hits_use_prior_seed_coverage_without_creating_a_write_divisor() {
    let mut devices = idle_devices();
    devices[0]["network"] = json!({"rx_bytes": 0, "tx_bytes": 0});
    devices[2]["disk"]["flushes"] = Value::Null;
    devices[2]["disk"]["write_bytes"] = json!(512);
    let fixture = manifest(
        vec![load("seed", 0, 1)],
        vec![
            phase("set-up", "seed", vec![load("seed", 1, 2)], idle_devices()),
            phase(
                "hits-1",
                "hits",
                vec![load("verify", 0, 3), scale_load("verify", 1, 2)],
                devices,
            ),
        ],
    );
    let result = summarize(&fixture).unwrap();
    let seed = &result["phases"][0];
    let hits = &result["phases"][1];
    assert_eq!(seed["all_guests"]["write_bytes_per_unique_seed_byte"], 0.0);
    assert_eq!(hits["stable_hit_items"], 5);
    assert_eq!(hits["verified_bytes"], 655_360);
    assert_eq!(hits["unique_seed_bytes"], 0);
    assert_eq!(hits["owners"]["write_bytes"], 512);
    assert_eq!(
        hits["owners"]["write_bytes_per_unique_seed_byte"],
        Value::Null
    );
    assert_eq!(hits["owners"]["flushes"], Value::Null);
    assert_eq!(hits["router"]["flushes"], 0);
    assert_eq!(hits["all_guests"]["network"], Value::Null);
    assert_eq!(
        hits["router"]["network"],
        json!({"rx_bytes":0,"tx_bytes":0})
    );
}

#[test]
fn mixed_and_zero_upload_phases_keep_their_measurements() {
    let input = manifest(
        vec![load("seed", 0, 16)],
        vec![
            phase(
                "growth",
                "mixed",
                vec![load("seed", 16, 1), load("verify", 15, 2)],
                idle_devices(),
            ),
            phase("pause", "mixed", vec![], idle_devices()),
        ],
    );
    let result = summarize(&input).unwrap();
    assert_eq!(result["phases"][0]["unique_seed_bytes"], 131_072);
    assert_eq!(
        result["phases"][0]["nominal_three_copy_payload_bytes"],
        Value::Null
    );
    assert_eq!(result["phases"][0]["stable_hit_items"], Value::Null);
    assert_eq!(
        result["phases"][1]["all_guests"]["write_bytes_per_unique_seed_byte"],
        Value::Null
    );
}

#[test]
fn rejects_missing_duplicate_and_mislabeled_device_reports() {
    let fixture = manifest(
        vec![],
        vec![phase(
            "one",
            "seed",
            vec![load("seed", 0, 1)],
            idle_devices(),
        )],
    );
    for (index, field, value) in [
        (0, "role", json!("owner")),
        (0, "guest", json!(2)),
        (1, "guest", json!(3)),
        (3, "guest", json!(13)),
        (2, "device", json!("/dev/vda")),
        (1, "disk", json!({"read_bytes":0,"write_bytes":0})),
        (2, "network", json!({"rx_bytes":0})),
    ] {
        let mut mutated = fixture.clone();
        mutated["phases"][0]["devices"][index][field] = value;
        assert!(summarize(&mutated).is_err(), "accepted {field}");
    }
    let mut mutated = fixture.clone();
    mutated["phases"][0]["devices"]
        .as_array_mut()
        .unwrap()
        .pop();
    assert!(summarize(&mutated).is_err());
    for (field, value) in [
        ("write_bytes", json!(1)),
        ("read_bytes", json!(-1)),
        ("flushes", json!("unknown")),
        ("logical_bytes", json!(131072)),
        ("write_amplification", json!(0.0)),
    ] {
        let mut mutated = fixture.clone();
        mutated["phases"][0]["devices"][2]["disk"][field] = value;
        assert!(summarize(&mutated).is_err(), "accepted {field}");
    }
}

#[test]
fn larger_topologies_count_all_and_only_the_configured_guests() {
    for groups in 2..=4 {
        let mut sample = phase(
            "idle",
            "mixed",
            vec![],
            (1..=1 + 3 * groups)
                .map(|i| device(i, 512, 1024, Some(0)))
                .collect(),
        );
        sample["groups"] = json!(groups);
        let report = summarize(&manifest(vec![], vec![sample.clone()])).unwrap();
        assert_eq!(
            report["phases"][0]["owners"]["read_bytes"],
            3 * groups * 512
        );
        assert_eq!(report["phases"][0]["router"]["read_bytes"], 512);
        sample["devices"].as_array_mut().unwrap().pop();
        assert!(summarize(&manifest(vec![], vec![sample])).is_err());
    }
}

#[test]
fn rejects_replayed_uploads_holes_bad_counters_and_incomplete_loads() {
    let baseline = vec![load("seed", 0, 1), load("seed", 2, 1)];
    for (kind, bad) in [
        ("seed", load("seed", 0, 1)),
        ("hits", load("verify", 0, 3)),
        ("hits", load("seed", 1, 1)),
        ("seed", load("seed", u64::MAX, 2)),
    ] {
        assert!(
            summarize(&manifest(
                baseline.clone(),
                vec![phase("bad", kind, vec![bad], idle_devices())]
            ))
            .is_err()
        );
    }
    for (field, value) in [
        ("passed", json!(false)),
        ("failedRpcCalls", json!(1)),
        ("successfulRpcCalls", json!(0)),
        ("rpcCalls", json!(0)),
        ("requestedCount", json!(2)),
        ("totalBytes", json!(131_071)),
        ("port", json!(19090)),
        ("workload", json!("guest-load-v2")),
        ("mode", json!("audit")),
    ] {
        let mut bad = scale_load("seed", 1, 1);
        bad[field] = value;
        let input = manifest(
            baseline.clone(),
            vec![phase("bad", "seed", vec![bad], idle_devices())],
        );
        assert!(summarize(&input).is_err(), "accepted {field}");
    }
    let last = manifest(
        vec![load("seed", u64::MAX - 1, 1), load("seed", u64::MAX, 1)],
        vec![phase(
            "last",
            "hits",
            vec![load("verify", u64::MAX - 1, 2)],
            idle_devices(),
        )],
    );
    assert!(summarize(&last).is_ok());
}

#[test]
fn checks_aggregate_overflow_even_with_partial_optional_evidence() {
    for (field, first, second) in [
        ("read_bytes", u64::MAX - 511, 512),
        ("write_bytes", u64::MAX - 511, 512),
        ("flushes", u64::MAX, 1),
    ] {
        let mut devices = idle_devices();
        devices[1]["disk"][field] = json!(first);
        devices[2]["disk"][field] = json!(second);
        devices[3]["disk"]["flushes"] = Value::Null;
        assert!(
            summarize(&manifest(
                vec![],
                vec![phase("oversized", "mixed", vec![], devices)]
            ))
            .is_err()
        );
    }
    let mut devices = idle_devices();
    devices[0]["network"] = json!({"rx_bytes": u64::MAX, "tx_bytes": 0});
    devices[1]["network"] = json!({"rx_bytes": 1, "tx_bytes": 0});
    assert!(
        summarize(&manifest(
            vec![],
            vec![phase("oversized-net", "mixed", vec![], devices)]
        ))
        .is_err()
    );
}

#[test]
fn parser_rejects_ambiguous_invalid_and_oversized_input() {
    for text in [
        r#"{"items":[{"role":"router","role":"owner"}]}"#,
        r#"{"role":"router","r\u006fle":"owner"}"#,
        r#"{"phases":[],"phases":[]}"#,
        r#"{"x":[1,]}"#,
        r#"{"x":1,}"#,
        r#"{} []"#,
        r#"{"x":[[[[[[[[[[[[1]]]]]]]]]]]]}"#,
    ] {
        assert!(input::parse(text.as_bytes()).is_err(), "accepted {text}");
    }
    assert!(input::parse(io::repeat(b' ')).is_err());
    let fixture = manifest(vec![], vec![phase("zero", "mixed", vec![], idle_devices())]);
    let decoded = input::parse(fixture.to_string().as_bytes()).unwrap();
    assert!(summarize(&decoded).is_ok());
}
