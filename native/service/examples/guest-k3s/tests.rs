use super::*;
use serde_json::json;

fn nodes_fixture() -> Value {
    json!({
        "kind": "List", "apiVersion": "v1",
        "items": (1..=4).rev().map(|n| json!({
            "kind": "Node", "metadata": {"name": format!("forge-node{n}")},
            "status": {"nodeInfo": {"operatingSystem": "linux"},
                       "conditions": [{"type":"MemoryPressure","status":"False"},
                                      {"type":"Ready","status":"True"}]}
        })).collect::<Vec<_>>()
    })
}

#[test]
fn nodes_require_the_four_ready_linux_guests() {
    let good = nodes_fixture();
    nodes(&good).unwrap();
    for (pointer, replacement) in [
        ("/items/0/metadata/name", json!("forge-node3")),
        ("/items/0/status/nodeInfo/operatingSystem", json!("windows")),
        ("/items/0/status/conditions/1/status", json!("False")),
        ("/items/0/metadata/deletionTimestamp", json!("now")),
        (
            "/items/0/status/conditions",
            json!([
                {"type":"Ready","status":"False"}, {"type":"Ready","status":"True"}
            ]),
        ),
    ] {
        let mut bad = good.clone();
        if pointer.ends_with("deletionTimestamp") {
            bad["items"][0]["metadata"]["deletionTimestamp"] = replacement;
        } else {
            *bad.pointer_mut(pointer).unwrap() = replacement;
        }
        assert!(nodes(&bad).is_err(), "{pointer}");
    }
    let mut extra = good.clone();
    extra["items"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind":"Node"}));
    assert!(nodes(&extra).is_err());
}

fn pod(name: &str, node: &str, uid: &str, claim: &str) -> Value {
    json!({
        "kind":"Pod", "apiVersion":"v1",
        "metadata":{"name":name, "namespace":"default", "uid":uid},
        "spec":{"nodeName":node,
                "nodeSelector":{"kubernetes.io/hostname":node},
                "containers":[{"name":"cache","volumeMounts":[{"name":"store","mountPath":"/data"}]}],
                "volumes":[{"name":"store","persistentVolumeClaim":{"claimName":claim}}]},
        "status":{"phase":"Running"}
    })
}

#[test]
fn placement_checks_actual_and_pinned_nodes_and_unique_uids() {
    let good = json!({"apiVersion":"v1", "kind":"List", "items":[
        pod("forge-owner2-0", "forge-node3", "pod-c", "data-c"),
        pod("forge-router-0", "forge-node1", "pod-a", "data-a"),
        pod("forge-owner3-0", "forge-node4", "pod-d", "data-d"),
        pod("forge-owner1-0", "forge-node2", "pod-b", "data-b")
    ]});
    placement(&good).unwrap();
    for (pointer, replacement) in [
        ("/items/0/spec/nodeName", json!("forge-node2")),
        (
            "/items/0/spec/nodeSelector/kubernetes.io~1hostname",
            json!("forge-node4"),
        ),
        ("/items/0/metadata/uid", json!("pod-a")),
        ("/items/0/metadata/name", json!("forge-owner1-0")),
        ("/items/0/metadata/namespace", json!("another")),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(pointer).unwrap() = replacement;
        assert!(placement(&bad).is_err(), "{pointer}");
    }
}

#[test]
fn mount_follows_the_single_writable_data_volume() {
    let good = pod("forge-router-0", "forge-node1", "pod-a", "data-a");
    assert_eq!(mount(&good, "forge-router-0").unwrap(), ("pod-a", "data-a"));
    assert!(mount(&good, "forge-owner1-0").is_err());
    for (pointer, replacement) in [
        (
            "/spec/containers/0/volumeMounts/0/mountPath",
            json!("/other"),
        ),
        ("/spec/containers/0/volumeMounts/0/name", json!("unmatched")),
        ("/spec/volumes/0/persistentVolumeClaim", json!(null)),
        (
            "/spec/volumes/0/persistentVolumeClaim/claimName",
            json!("data-a\nforged"),
        ),
        ("/metadata/uid", json!("")),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(pointer).unwrap() = replacement;
        assert!(mount(&bad, "forge-router-0").is_err(), "{pointer}");
    }
    let mut read_only = good.clone();
    read_only["spec"]["containers"][0]["volumeMounts"][0]["readOnly"] = json!(true);
    assert!(mount(&read_only, "forge-router-0").is_err());
    let mut ambiguous = good;
    ambiguous["spec"]["volumes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"store","emptyDir":{}}));
    assert!(mount(&ambiguous, "forge-router-0").is_err());
}

#[test]
fn volume_checks_both_bound_identities_and_the_reverse_reference() {
    let pvc = json!({
        "kind":"PersistentVolumeClaim", "apiVersion":"v1",
        "metadata":{"name":"data-a","namespace":"default","uid":"claim-a"},
        "spec":{"volumeName":"pv-a"}, "status":{"phase":"Bound"}
    });
    let pv = json!({
        "kind":"PersistentVolume", "apiVersion":"v1",
        "metadata":{"name":"pv-a","uid":"volume-a"},
        "spec":{"claimRef":{"name":"data-a","namespace":"default","uid":"claim-a"}},
        "status":{"phase":"Bound"}
    });
    assert_eq!(
        volume("data-a", &pvc, &pv).unwrap(),
        ["data-a", "claim-a", "pv-a", "volume-a"]
    );
    for (pointer, replacement) in [
        ("/metadata/name", json!("other-pv")),
        ("/metadata/uid", json!("volume-a surplus")),
        ("/spec/claimRef/name", json!("other")),
        ("/spec/claimRef/namespace", json!("other")),
        ("/spec/claimRef/uid", json!("previous-incarnation")),
        ("/status/phase", json!("Released")),
    ] {
        let mut bad = pv.clone();
        *bad.pointer_mut(pointer).unwrap() = replacement;
        assert!(volume("data-a", &pvc, &bad).is_err(), "{pointer}");
    }
    let mut wrong_pvc = pvc.clone();
    wrong_pvc["status"]["phase"] = json!("Pending");
    assert!(volume("data-a", &wrong_pvc, &pv).is_err());
    assert!(volume("unrelated", &pvc, &pv).is_err());
}

fn availability() -> Value {
    json!({
        "generation":1,
        "groups":[{"group":0,"ports":[19101,19102,19103],"responding_members":3,"status":"full",
                   "owners":[{"port":19102,"status":"ok"},{"port":19101,"status":"ok"},{"port":19103,"status":"ok"}]}]
    })
}

#[test]
fn health_cross_checks_summary_owner_identity_and_generation() {
    let full = availability();
    assert_eq!(health(&full, "full", None).unwrap(), 1);
    assert!(health(&full, "full", Some(2)).is_err());
    let mut outage = full;
    outage["groups"][0]["status"] = json!("one_unavailable");
    outage["groups"][0]["responding_members"] = json!(2);
    outage["groups"][0]["owners"][2]["status"] = json!("transport_error");
    assert_eq!(health(&outage, "one_unavailable", Some(1)).unwrap(), 1);
    assert!(health(&outage, "full", None).is_err());
    for (pointer, replacement) in [
        ("/groups/0/responding_members", json!(3)),
        ("/groups/0/owners/2/status", json!("identity_mismatch")),
        ("/groups/0/owners/2/status", json!("rpc_error")),
        ("/groups/0/owners/2/port", json!(19101)),
        ("/groups/0/ports/2", json!(19104)),
        ("/generation", json!("1")),
    ] {
        let mut bad = outage.clone();
        *bad.pointer_mut(pointer).unwrap() = replacement;
        assert!(health(&bad, "one_unavailable", None).is_err(), "{pointer}");
    }
    outage["groups"][0]["owners"][2]["status"] = json!("ok");
    outage["groups"][0]["owners"][1]["status"] = json!("timeout");
    assert!(health(&outage, "one_unavailable", None).is_err());
}

#[test]
fn debt_matches_top_level_and_group_counts_and_bytes() {
    let good = json!({
        "version":1, "generation":"1", "capacity":65536, "entries":16, "logical_bytes":2097152,
        "groups":[{"group":0,"entries":16,"logical_bytes":2097152}]
    });
    debt(&good, 1, 16).unwrap();
    for (pointer, replacement) in [
        ("/version", json!(2)),
        ("/generation", json!("01")),
        ("/entries", json!(15)),
        ("/logical_bytes", json!(0)),
        ("/groups/0/group", json!(1)),
        ("/groups/0/entries", json!(15)),
        ("/groups/0/logical_bytes", json!(0)),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(pointer).unwrap() = replacement;
        assert!(debt(&bad, 1, 16).is_err(), "{pointer}");
    }
    assert!(debt(&good, 2, 16).is_err());
    assert!(debt(&good, 1, u64::MAX).is_err());
    let mut extra = good;
    extra["groups"]
        .as_array_mut()
        .unwrap()
        .push(json!({"group":1,"entries":0,"logical_bytes":0}));
    assert!(debt(&extra, 1, 16).is_err());
}

#[test]
fn json_input_is_bounded_and_contains_one_document() {
    let mut exact = vec![b' '; MAX_JSON];
    exact[..2].copy_from_slice(b"{}");
    assert_eq!(json::read(exact.as_slice()).unwrap(), json!({}));
    exact.push(b' ');
    assert!(json::read(exact.as_slice()).is_err());
    assert!(json::read(b"{} {} ".as_slice()).is_err());
    assert!(json::read(b"not json".as_slice()).is_err());
}

#[test]
fn load_command_is_silent_only_for_the_exact_requested_receipt() {
    let report = json!({
        "workload":"guest-load-v1", "mode":"verify", "port":9092, "first":0,
        "count":48, "batchItems":16, "blobBytes":131072, "totalBytes":6291456,
        "rpcCalls":3, "elapsedMs":9, "rpcMs":{"p50":2,"p95":3,"p99":3},
    });
    let args = |mode, port, first, count| ["load", mode, port, first, count].map(OsString::from);
    let verify = args("verify", "9092", "0", "48");
    let raw = report.to_string();
    let read = |argv: &[OsString], input: &str| {
        let mut output = Vec::new();
        let outcome = dispatch(argv, input.as_bytes(), &mut output);
        assert!(output.is_empty());
        outcome
    };
    read(&verify, &raw).unwrap();
    read(
        &args("seed", "9092", "0", "48"),
        &raw.replace("verify", "seed"),
    )
    .unwrap();
    for argv in [
        args("seed", "9092", "0", "48"),
        args("audit", "9092", "0", "48"),
        args("verify", "19000", "0", "48"),
        args("verify", "9092", "32", "48"),
        args("verify", "9092", "0", "32"),
        args("verify", "0", "0", "48"),
        args("verify", "9092", "0", "0"),
        args("verify", "9092", "18446744073709551615", "2"),
    ] {
        assert!(read(&argv, &raw).is_err(), "{argv:?}");
    }
    for bad_receipt in [
        json!({"nested":report}).to_string(),
        format!("{raw}\n{raw}"),
        raw.replacen("\"count\":48", "\"count\":0,\"count\":48", 1),
        raw.replacen("\"count\":48", r#""c\u006funt":48,"count":48"#, 1),
        raw.replacen("\"p99\":3", "\"p99\":99,\"p99\":3", 1),
        raw.replacen("\"p99\":3", "\"p99\":4", 1),
        format!("{raw}{}", " ".repeat(MAX_JSON)),
        format!("{}0{}", "[".repeat(65), "]".repeat(65)),
    ] {
        assert!(read(&verify, &bad_receipt).is_err());
    }
}
