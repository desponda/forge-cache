use super::*;
use std::path::PathBuf;

fn run(outage: bool) -> Run {
    Run {
        striped: false,
        root: PathBuf::new(),
        tools: Default::default(),
        outage,
        mode: "singletons".into(),
        clients: 1,
        first: u64::from(outage),
        count: 1,
        affected_ids: if outage { vec![1] } else { vec![] },
    }
}

#[test]
fn accounting_requires_the_selected_profile_and_the_exact_distribution() {
    let rows = (0..8)
        .map(|lane| json!({"lane": lane, "limit": 8192, "used": 0, "mod_revision": "9"}))
        .collect::<Vec<_>>();
    let mut report = json!({"receipt_lanes": rows});
    assert!(accounting(&report, false, 1, 0, 9).is_err());
    assert!(accounting(&json!({}), true, 1, 0, 9).is_err());
    accounting(&report, true, 1, 0, 9).unwrap();
    let lane = usize::from(corpus::digest(&corpus::payload(1))[0] & 7);
    report["receipt_lanes"][lane]["used"] = json!(1);
    assert!(accounting(&report, true, 1, 1, 9).is_err());
    report["receipt_lanes"][lane]["mod_revision"] = json!("10");
    accounting(&report, true, 1, 1, 9).unwrap();
    report["receipt_lanes"][lane]["limit"] = json!(8193);
    assert!(accounting(&report, true, 1, 1, 9).is_err());
}

fn receipt(run: &Run) -> Value {
    let singleton = run.mode == "singletons";
    let batch = if singleton { 1 } else { 16 };
    let phase = |port, batch: usize| {
        let calls = run.count.div_ceil(batch);
        let samples: Vec<_> = (1..=calls).map(|i| 8 * i).collect();
        let ranks = json!({"p50": 8 * calls.div_ceil(2), "p95": 8 * calls, "p99": 8 * calls});
        let mut value = json!({
            "rpc_calls": calls, "elapsed_ns": 128, "rpc_ns": ranks,
            "rpc_resource_exhausted_by_router": {"19000": {}, "19001": {}},
            "clients": [{"client": 0,
                "confirmed_ids": (0..run.count).map(|i| run.first + i as u64).collect::<Vec<_>>(),
                "rpc": {
                    "port": port, "rpc_calls": calls, "offered_items": run.count,
                    "confirmed_items": run.count, "items_without_verdict": 0,
                    "partial_rpcs": 0, "fatal": null, "rpc_resource_exhausted": {},
                    "rpc_statuses": {"OK": calls}, "item_statuses": {"OK": run.count},
                    "samples_ns_sorted": samples, "rpc_ns": ranks,
                }
            }]
        });
        if singleton {
            value["rpc_plan"] = json!({
                "batch_items": batch, "expected_calls": calls,
                "expected_calls_by_client": [calls],
            });
        }
        value
    };
    // ID 0 belongs to the healthy group. IDs 1 and 3 are affected
    // while 2 is unaffected. Keep expected debt independent of the validator.
    let repairs = match (run.outage, run.first, run.count) {
        (true, 1, 1) => 1,
        (true, 1, 3) => 2,
        _ => 0,
    };
    json!({
        "workload": format!("forge-quorum-{}-v1", run.mode),
        "corpus": "forge-quorum-load-v1", "ports": ROUTERS, "acks": ACKS,
        "first": run.first, "count": run.count, "clients": 1,
        "wall_ns": 300, "blob_bytes": 4096, "batch_items": batch,
        "acknowledged_items": run.count, "verified_items": run.count,
        "catalog_error": null, "passed": !run.outage,
        "catalog": {"generation": 1, "placement_revision": 3, "before_cut": 3,
            "after_cut": 4, "committed_items": run.count, "repairs": repairs,
            "acked_without_receipt": [], "committed_without_ack": [],
            "committed_without_verified_bytes": [],
            "acknowledged_commit_bytes_per_second": 32_000_000_000.0 * run.count as f64,
            "clients":[{"client":0, "first":run.first, "port":ROUTERS[0],
                "offered_items":run.count, "committed_items":run.count,
                "verified_items":run.count}]
        },
        "write": phase(ROUTERS[0], batch), "cross_read": phase(ROUTERS[1], 16),
        "reconciliation": {"rpc_calls":0, "offered_items":0, "attempted_items":0,
            "not_attempted_items":0, "verified_items":0, "clients":[], "unreconciled_keys":[]}
    })
}

#[test]
fn an_outage_can_only_explain_the_inner_debt_failure() {
    let outage = run(true);
    let value = receipt(&outage);
    assert!(load(&outage, &value, Some(1), 3).is_ok());
    assert!(load(&outage, &value, Some(0), 3).is_err());
    assert!(load(&outage, &value, None, 3).is_err());
    let healthy = run(false);
    assert!(load(&healthy, &receipt(&healthy), Some(0), 3).is_ok());

    for (pointer, replacement) in [
        ("/catalog/repairs", json!(0)),
        ("/catalog/acked_without_receipt", json!([0])),
        ("/cross_read/clients/0/rpc/port", json!(ROUTERS[0])),
        (
            "/write/clients/0/rpc/item_statuses",
            json!({"RESOURCE_EXHAUSTED": 1}),
        ),
        ("/write/clients/0/rpc/fatal", json!("incomplete reply")),
        ("/reconciliation/offered_items", json!(1)),
    ] {
        let mut bad = value.clone();
        *bad.pointer_mut(pointer).unwrap() = replacement;
        assert!(load(&outage, &bad, Some(1), 3).is_err(), "{pointer}");
    }
}

#[test]
fn rejects_contradictory_outage_accounting_and_reconciled_refusals() {
    let mut outage = run(true);
    outage.count = 3;
    outage.affected_ids = vec![1, 3];
    let value = receipt(&outage);
    assert_eq!(load(&outage, &value, Some(1), 3).unwrap(), 2);
    for (path, unexpected) in [
        ("/catalog/repairs", json!(1)),
        ("/catalog/repairs", json!(3)),
        ("/catalog/clients/0/committed_items", json!(2)),
        ("/catalog/clients/0/port", json!(ROUTERS[1])),
        ("/catalog/after_cut", json!(3)),
        ("/passed", json!(true)),
    ] {
        let mut changed = value.clone();
        *changed.pointer_mut(path).unwrap() = unexpected;
        assert!(load(&outage, &changed, Some(1), 3).is_err(), "{path}");
    }

    let mut refused = value.clone();
    refused["write"]["clients"][0]["rpc"]["item_statuses"] = json!({"OK":2, "ABORTED":1});
    assert_eq!(
        load(&outage, &refused, Some(1), 3).unwrap_err(),
        "write lane 0 router 19000 reported 1 item ABORTED; see load.out"
    );
    refused["reconciliation"] = json!({
        "rpc_calls":1, "offered_items":1, "attempted_items":1, "not_attempted_items":0,
        "verified_items":1, "clients":[{"verified_ids":[3]}], "unreconciled_keys":[]
    });
    assert!(load(&outage, &refused, Some(1), 3).is_err());
}

#[test]
fn reported_pressure_requires_the_assigned_lane_and_router() {
    let run = run(false);
    let mut value = receipt(&run);
    value["cross_read"]["clients"][0]["rpc"]["rpc_statuses"] = json!({"RESOURCE_EXHAUSTED":1});
    assert_eq!(
        load(&run, &value, Some(1), 3).unwrap_err(),
        "cross_read lane 0 router 19001 reported 1 RPC RESOURCE_EXHAUSTED; see load.out"
    );
    value["cross_read"]["clients"][0]["rpc"]["port"] = json!(ROUTERS[0]);
    assert!(reported_pressure(&run, &value).is_none());
    assert!(load(&run, &value, Some(1), 3).is_err());
}

#[test]
fn timed_samples_must_explain_the_healthy_summary_in_both_modes() {
    let mut run = run(false);
    run.count = 3;
    let value = receipt(&run);
    assert_eq!(load(&run, &value, Some(0), 3).unwrap(), 0);
    for (path, unexpected) in [
        ("/write/clients/0/rpc/samples_ns_sorted", json!([8, 24, 16])),
        (
            "/write/clients/0/rpc/samples_ns_sorted",
            json!([80, 80, 80]),
        ),
        ("/cross_read/clients/0/rpc/samples_ns_sorted", json!([8, 8])),
        ("/write/clients/0/rpc/rpc_ns/p50", json!(8)),
        ("/write/rpc_ns/p99", json!(16)),
        ("/write/rpc_plan/expected_calls_by_client", json!([2])),
        (
            "/cross_read/rpc_resource_exhausted_by_router/19001",
            json!({"unknown":1}),
        ),
        ("/catalog/acknowledged_commit_bytes_per_second", json!(1)),
        ("/wall_ns", json!(255)),
        ("/reconciliation/verified_items", json!(1)),
    ] {
        let mut changed = value.clone();
        *changed.pointer_mut(path).unwrap() = unexpected;
        assert!(load(&run, &changed, Some(0), 3).is_err(), "{path}");
    }

    run.mode = "receipts".into();
    let mut value = receipt(&run);
    assert_eq!(load(&run, &value, Some(0), 3).unwrap(), 0);
    value["catalog"]["clients"][0]["verified_items"] = json!(2);
    assert!(load(&run, &value, Some(0), 3).is_err());
}

#[test]
fn health_and_status_keep_the_exact_active_roster_and_revision() {
    let groups = std::array::from_fn::<_, 2, _>(|group| {
        let ports = OWNERS[group];
        json!({
            "group": group, "weight": 1, "buckets": 32768, "ports": ports,
            "responding_members": if group == 0 {2} else {3},
            "status": if group == 0 {"one_unavailable"} else {"full"},
            "owners": ports.map(|port| json!({
                "port":port, "elapsed_ms":0,
                "status": if port == DOWN {"transport_error"} else {"ok"}
            }))
        })
    });
    let report = json!({
        "schema":"forge-quorum-health-v1", "state":"active", "revision":3,
        "generation":1, "acks":ACKS, "destination":null, "repairs":2, "groups":groups,
    });
    health(&report, true, 3, 2).unwrap();
    for (field, unexpected) in [
        ("/revision", json!(4)),
        ("/repairs", json!(1)),
        ("/groups/0/responding_members", json!(3)),
        ("/groups/0/owners/0/status", json!("ok")),
        ("/groups/0/owners/1/port", json!(DOWN)),
        ("/groups/1/owners/0/elapsed_ms", json!("0")),
    ] {
        let mut changed = report.clone();
        *changed.pointer_mut(field).unwrap() = unexpected;
        assert!(health(&changed, true, 3, 2).is_err(), "{field}");
    }
    assert!(health(&report, false, 3, 2).is_err());

    let mut report = json!({
        "state":"active", "revision":3, "generation":1, "acks":ACKS, "destination":null,
        "weight":null, "groups":OWNERS, "objects":3, "actions":0, "aborts":0,
        "worker_revision":null, "repairs":2,
    });
    assert_eq!(status(&report, 3, Some(3)).unwrap(), (3, 2));
    assert!(status(&report, 4, Some(3)).is_err());
    assert!(status(&report, 3, Some(4)).is_err());
    report["repairs"] = json!(4);
    assert!(status(&report, 3, Some(3)).is_err());
    report["repairs"] = json!(2);
    report["receipt_serial"] = json!(1);
    assert!(status(&report, 3, Some(3)).is_err());
}

#[test]
fn stopped_inventory_binds_the_corpus_digest_and_cut() {
    let run = run(false);
    let mut page = json!({
        "schema": "forge-quorum-inventory-v1", "kind": "receipts",
        "generation": 1, "placement_revision": 3, "revision": 6, "remaining": 0,
        "next_cursor": null, "entries": [{
            "sha256": "7147816e2988029fb21b6b455bb4e9760286cd952f918664c7b762ddc6ec08fe",
            "size": "4096", "mod_revision": "5"
        }]
    });
    assert_eq!(Inventory::new(&run).observe(&page, 3).unwrap(), Some(6));
    page["entries"][0]["mod_revision"] = json!("7");
    assert!(Inventory::new(&run).observe(&page, 3).is_err());
    page["entries"][0]["mod_revision"] = json!("5");
    page["entries"][0]["sha256"] = json!("00".repeat(32));
    assert!(Inventory::new(&run).observe(&page, 3).is_err());
}

#[test]
fn direct_readback_requires_the_original_group_and_every_affected_id_once() {
    let mut run = run(true);
    run.first = 0;
    run.count = 4;
    run.affected_ids = vec![1, 3];
    let receipt = json!({
        "schema": "forge-quorum-restored-owner-v1", "corpus": VERSION, "port": 19101,
        "group": 0, "first": 0, "count": 4, "verified_items": 2,
        "verified_bytes": 8192, "verified_ids": [1, 3], "passed": true,
    });
    assert!(restored_owner(&run, &receipt).is_ok());
    for (key, wrong) in [
        ("verified_ids", json!([1, 1])),
        ("verified_ids", json!([1, 2])),
        ("verified_ids", json!([1])),
        ("port", json!(19102)),
        ("group", json!(1)),
        ("verified_bytes", json!(4096)),
    ] {
        let mut bad = receipt.clone();
        bad[key] = wrong;
        assert!(restored_owner(&run, &bad).is_err(), "{key}");
    }
}

#[test]
fn capacity_pin_is_fenced_to_the_original_owner() {
    let pin = "aa".repeat(32);
    let mut report = json!({
        "schema": "forge-quorum-capacity-v1", "state": "active", "generation": 1,
        "revision": 3, "complete": true, "acks": 2, "destination": null,
        "groups": [{"group": 0, "weight": 1, "ports": [19101, 19102, 19103],
            "owners": [{"port": 19101, "status": "ok", "expected_member": pin}]}],
    });
    assert_eq!(owner_pin(&report, 3).unwrap(), pin);
    assert!(owner_pin(&report, 4).is_err());
    report["groups"][0]["owners"][0]["port"] = json!(19102);
    assert!(owner_pin(&report, 3).is_err());
}
