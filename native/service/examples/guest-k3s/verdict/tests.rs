use super::*;
use serde_json::json;

fn workload(mode: &str, port: u64, first: u64, count: u64) -> String {
    json!({"workload":"guest-load-v1","mode":mode,"port":port,"first":first,
        "count":count,"rpcCalls":count.div_ceil(16),"totalBytes":count*131072,
        "batchItems":16,"blobBytes":131072,"elapsedMs":5, "rpcMs":{"p50":1,"p95":1,"p99":1}})
    .to_string()
}

fn health_line(outage: bool) -> String {
    let (count, status, owner) = if outage {
        (2, "one_unavailable", "transport_error")
    } else {
        (3, "full", "ok")
    };
    format!(
        "guest-health {}",
        json!({"generation":1, "groups":[{
            "group":0, "ports":[19101,19102,19103], "status":status, "responding_members":count,
            "owners":[{"port":19101,"status":"ok"},{"port":19102,"status":"ok"},
                {"port":19103,"status":owner}]
        }]})
    )
}

fn repair(count: u64) -> String {
    let bytes = count * 131072;
    format!(
        "repair-status {}",
        json!({"version":1,"generation":"1","capacity":65536,
        "entries":count,"logical_bytes":bytes,
        "groups":[{"group":0,"entries":count,"logical_bytes":bytes}]})
    )
}

fn distributed_fixture() -> String {
    [
        "statefulset.apps/forge-owner1 created".into(),
        "statefulset.apps/forge-owner2 created".into(),
        "statefulset.apps/forge-owner3 created".into(),
        ROLLOUT.into(),
        ROLLOUT.into(),
        ROLLOUT.into(),
        "statefulset.apps/forge-router created".into(),
        ROLLOUT.into(),
        "forge-owner1 initial pod UID, claim, PVC UID, PV name, PV UID pod-a data-forge-owner1-0 claim-a pv-a volume-a".into(),
        "forge-owner2 initial pod UID, claim, PVC UID, PV name, PV UID pod-b data-forge-owner2-0 claim-b pv-b volume-b".into(),
        "forge-owner3 initial pod UID, claim, PVC UID, PV name, PV UID pod-c data-forge-owner3-0 claim-c pv-c volume-c".into(),
        "forge-router initial pod UID, claim, PVC UID, PV name, PV UID pod-r data-forge-router-0 claim-r pv-r volume-r".into(),
        health_line(false),
        repair(0),
        workload("seed", 19000, 0, 32),
        workload("verify", 19000, 0, 32),
        "statefulset.apps/forge-owner3 scaled".into(),
        health_line(true),
        workload("verify", 19000, 0, 32),
        workload("seed", 19000, 32, 16),
        workload("verify", 19000, 32, 16),
        repair(16),
        "statefulset.apps/forge-router scaled".into(),
        "statefulset.apps/forge-router scaled".into(),
        ROLLOUT.into(),
        "forge-router replacement pod and retained volume new-r data-forge-router-0 claim-r pv-r volume-r".into(),
        health_line(true),
        repair(16),
        workload("verify", 19000, 0, 48),
        "statefulset.apps/forge-owner3 scaled".into(),
        ROLLOUT.into(),
        "forge-owner3 replacement pod and retained volume new-c data-forge-owner3-0 claim-c pv-c volume-c".into(),
        health_line(false),
        repair(0),
        workload("verify", 19000, 0, 48),
        DISTRIBUTED_PASS.into(),
        "FORGE_VM_EXIT=0".into(),
    ].join("\r\n")
}

fn chart_fixture() -> String {
    [
        "statefulset.apps/forge-guest created".into(),
        ROLLOUT.into(),
        "persistentvolumeclaim/data-forge-guest-0 condition met".into(),
        workload("seed", 9092, 0, 32),
        workload("verify", 9092, 0, 32),
        "statefulset.apps/forge-guest configured".into(),
        ROLLOUT.into(),
        workload("verify", 9092, 0, 32),
        CHART_PASS.into(),
        "FORGE_VM_EXIT=0".into(),
    ]
    .join("\n")
}

fn chart_raw_log(before: Option<&Value>, after: Option<&Value>) -> String {
    let mut log = chart_fixture();
    for (marker, prefix, snapshot) in [
        (
            "statefulset.apps/forge-guest configured",
            CHART_BEFORE,
            before,
        ),
        (CHART_PASS, CHART_AFTER, after),
    ] {
        if let Some(snapshot) = snapshot {
            log = log.replacen(marker, &format!("{prefix}{snapshot}\n{marker}"), 1);
        }
    }
    log.replace('\n', "\r\n")
}

fn chart_snapshot(uid: &str, reopen: bool) -> Value {
    let mut report = json!({"kind":"List","apiVersion":"v1","items":[
        {"kind":"Pod","apiVersion":"v1","metadata":{"name":CHART_POD,"uid":uid,"namespace":"default",
            "ownerReferences":[{"kind":"StatefulSet","apiVersion":"apps/v1","name":"forge-guest",
                "uid":"chart-controller","controller":true}]},
            "spec":{"nodeName":"forge-node1","containers":[{"name":"cache",
                "command":["forge-service"],"args":["/data","9092"],
                "volumeMounts":[{"name":"data","mountPath":"/data"}]}],
                "volumes":[{"name":"data","persistentVolumeClaim":{"claimName":CHART_CLAIM}}]},
            "status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}},
        {"kind":"PersistentVolumeClaim","apiVersion":"v1","metadata":{
            "name":CHART_CLAIM,"uid":"claim-a","namespace":"default"},
            "spec":{"volumeName":"pv-a","storageClassName":"local-path"},"status":{"phase":"Bound"}},
        {"kind":"PersistentVolume","apiVersion":"v1","metadata":{"name":"pv-a","uid":"volume-a"},
            "spec":{"storageClassName":"local-path","hostPath":{"path":"/var/lib/lab/retained"},
                "claimRef":{
                "name":CHART_CLAIM,"uid":"claim-a","namespace":"default"}},"status":{"phase":"Bound"}}
    ]});
    if reopen {
        let pod = &mut report["items"][0];
        pod["spec"]["containers"][0]["env"] =
            json!([{"name":"FORGE_REQUIRE_EXISTING_STORE","value":"1"}]);
        pod["spec"]["initContainers"] = json!([{"name":"require-existing-store",
            "command":["/bin/sh","-ec"],"args":[STORE_CHECK_SCRIPT,"forge-store-check","/data"],
            "volumeMounts":[{"name":"data","mountPath":"/data","readOnly":true}]}]);
        pod["status"]["initContainerStatuses"] = json!([{"name":"require-existing-store",
            "state":{"terminated":{"exitCode":0}}}]);
    }
    report
}

#[test]
fn checks_distributed_progress_and_identity_without_echoing_ids() {
    let fixture = distributed_fixture();
    let mut output = Vec::new();
    run("distributed-routed", fixture.as_bytes(), &mut output).unwrap();
    let output: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(
        output,
        json!({"verdict":"pass","scenario":"distributed","evidence":"routed","generation":1,
        "verifiedBlobs":48,"verifiedBytes":6291456,"replacements":2,
        "retainedRepairEntries":16,"finalRepairEntries":0})
    );
    for (from, to) in [
        ("new-r", "pod-r"),
        ("new-c", "new-r"),
        ("new-c", "pod-a"),
        ("new-c data-forge-owner3-0", "new-c data-forge-owner2-0"),
        (
            "new-c data-forge-owner3-0 claim-c",
            "new-c data-forge-owner3-0 claim-x",
        ),
        (
            "new-r data-forge-router-0 claim-r pv-r volume-r",
            "new-r data-forge-router-0 claim-r pv-r different-volume",
        ),
        ("statefulset.apps/forge-router scaled", ""),
        (ROLLOUT, ""),
        (r#""first":32"#, r#""first":31"#),
        (r#""totalBytes":6291456"#, r#""totalBytes":6291455"#),
        (r#""responding_members":2"#, r#""responding_members":3"#),
        ("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1"),
        (
            "FORGE_VM_EXIT=0",
            "FORGE_VM_EXIT=0\nFAIL: unexpected terminal failure",
        ),
        (DISTRIBUTED_PASS, ""),
    ] {
        assert_ne!(from, to);
        assert!(fixture.contains(from));
        let bad = fixture.replacen(from, to, 1);
        let mut output = Vec::new();
        assert!(
            run("distributed-routed", bad.as_bytes(), &mut output).is_err(),
            "{from}"
        );
        assert!(output.is_empty());
    }
}

#[test]
fn old_routed_success_cannot_pass_the_direct_owner_verdict() {
    let fixture = distributed_fixture();
    let mut output = Vec::new();
    assert!(run("distributed", fixture.as_bytes(), &mut output).is_err());
    assert!(output.is_empty());
}

#[test]
fn requires_exact_stopped_mount_read_and_restore_witnesses_in_order() {
    let stopped =
        "owner-audit-stopped forge-owner3-0 new-c data-forge-owner3-0 claim-c pv-c volume-c";
    let mount =
        "owner-audit-mount forge-owner3-audit audit-c data-forge-owner3-0 claim-c pv-c volume-c";
    let verified = format!("owner-audit-workload {}", workload("verify", 9092, 0, 48));
    let restored =
        "owner-audit-restored forge-owner3-0 restored-c data-forge-owner3-0 claim-c pv-c volume-c";
    let audit = format!("{stopped}\r\n{mount}\r\n{verified}\r\n{restored}\r\n");
    let fixture =
        distributed_fixture().replace(DISTRIBUTED_PASS, &format!("{audit}{DISTRIBUTED_PASS}"));
    let mut output = Vec::new();
    run("distributed", fixture.as_bytes(), &mut output).unwrap();
    let output: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(output["evidence"], "direct-owner");
    assert_eq!(output["directOwnerVerifiedBlobs"], 48);
    assert_eq!(output["directOwnerVerifiedBytes"], 6291456);
    assert_eq!(output["replacements"], 3);
    assert!(run("distributed-routed", fixture.as_bytes(), &mut Vec::new()).is_err());

    let changed = [
        fixture.replace(stopped, ""),
        fixture.replace(mount, ""),
        fixture.replace(&verified, ""),
        fixture.replace(restored, ""),
        fixture.replace(
            &audit,
            &format!("{stopped}\n{verified}\n{mount}\n{restored}\n"),
        ),
        fixture
            .replace(&audit, "")
            .replacen(&repair(0), &format!("{audit}{}", repair(0)), 1),
        fixture.replace(stopped, &stopped.replace("new-c", "pod-c")),
        fixture.replace(mount, &mount.replace("audit-c", "new-r")),
        fixture.replace(mount, &mount.replace("pv-c", "pv-x")),
        fixture.replace(restored, &restored.replace("restored-c", "pod-c")),
        fixture.replace(restored, &restored.replace("restored-c", "audit-c")),
        fixture.replace(restored, &restored.replace("volume-c", "volume-x")),
        fixture.replace(
            &verified,
            &verified.replace(r#""port":9092"#, r#""port":19000"#),
        ),
        fixture.replace(
            &verified,
            &verified.replace(r#""count":48"#, r#""count":47"#),
        ),
        fixture.replace(
            &verified,
            &verified.replace(r#""port":9092"#, r#""port":19000,"port":9092"#),
        ),
        fixture.replace(&verified, &format!("{verified}\n{verified}")),
        fixture.replace(
            restored,
            &format!("diagnostic audit.stderr (first 2048 bytes)\n{restored}"),
        ),
        fixture.replace(
            DISTRIBUTED_PASS,
            &format!("FAIL: restore failed\n{DISTRIBUTED_PASS}"),
        ),
        fixture.replace("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1"),
    ];
    for (case, bad) in changed.into_iter().enumerate() {
        assert_ne!(bad, fixture, "fixture mutation {case}");
        let mut output = Vec::new();
        assert!(
            run("distributed", bad.as_bytes(), &mut output).is_err(),
            "case {case}"
        );
        assert!(output.is_empty());
    }
}

#[test]
fn chart_rejects_missing_snapshots_and_incomplete_or_failed_rollout() {
    let fixture = chart_fixture();
    let error = run("chart", fixture.as_bytes(), &mut Vec::new()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "missing or out-of-order console report: \"chart-before \""
    );
    let args = ["verdict", "chart", "before.json", "after.json"].map(std::ffi::OsString::from);
    let mut output = Vec::new();
    assert!(super::super::dispatch(&args, fixture.as_bytes(), &mut output).is_err());
    assert!(output.is_empty());
    for line in [ROLLOUT, "FORGE_VM_EXIT=0", CHART_PASS] {
        let bad = fixture.replacen(line, "", 1);
        assert!(chart_console(&mut Console { lines: bad.lines() }).is_err());
    }
}

#[test]
fn chart_requires_changed_pod_and_same_live_reciprocal_binding() {
    let before = chart_snapshot("pod-a", false);
    let after = chart_snapshot("pod-b", true);
    chart_identity(&before, &after).unwrap();
    for (path, wrong) in [
        ("/items/0/metadata/uid", json!("pod-a")),
        (
            "/items/0/metadata/ownerReferences/0/uid",
            json!("other-controller"),
        ),
        ("/items/0/status/conditions/0/status", json!("False")),
        ("/items/0/spec/containers/0/env/0/value", Value::Null),
        (
            "/items/0/spec/initContainers/0/volumeMounts/0/readOnly",
            json!(false),
        ),
        ("/items/0/status/initContainerStatuses", json!([])),
        (
            "/items/0/status/initContainerStatuses/0/state/terminated/exitCode",
            json!(1),
        ),
        (
            "/items/0/spec/volumes/0/persistentVolumeClaim/claimName",
            json!("other"),
        ),
        ("/items/1/status/phase", json!("Pending")),
        ("/items/1/metadata/uid", json!("claim-b")),
        ("/items/2/metadata/uid", json!("volume-b")),
        ("/items/2/spec/claimRef/uid", json!("claim-b")),
    ] {
        let mut changed = after.clone();
        *changed.pointer_mut(path).unwrap() = wrong;
        assert!(chart_identity(&before, &changed).is_err(), "{path}");
    }
    let mut deleting = after.clone();
    deleting["items"][0]["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    assert!(chart_identity(&before, &deleting).is_err());

    let mut rebound = after.clone();
    rebound["items"][1]["metadata"]["uid"] = json!("replacement-claim");
    rebound["items"][2]["spec"]["claimRef"]["uid"] = json!("replacement-claim");
    assert!(chart_identity(&before, &rebound).is_err());
}

#[test]
fn chart_console_witnesses_accept_fresh_uid_and_refuse_partial_or_wrong_volume_evidence() {
    let before = chart_snapshot("pod-a", false);
    let after = chart_snapshot("pod-b", true);
    let log = chart_raw_log(Some(&before), Some(&after));
    let mut output = Vec::new();
    run("chart", log.as_bytes(), &mut output).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&output).unwrap(),
        json!({"verdict":"pass","scenario":"chart","verifiedBlobs":32,
            "verifiedBytes":4194304,"replacements":1}),
    );

    let mut no_uid = after.clone();
    no_uid["items"][0]["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("uid");
    let mut no_pv = after.clone();
    no_pv["items"].as_array_mut().unwrap().pop();
    let mut different_pv = after.clone();
    different_pv["items"][1]["spec"]["volumeName"] = json!("pv-b");
    different_pv["items"][2]["metadata"]["name"] = json!("pv-b");
    different_pv["items"][2]["metadata"]["uid"] = json!("volume-b");
    let unchanged_uid = chart_snapshot("pod-a", true);
    for bad in [
        chart_raw_log(None, Some(&after)),
        chart_raw_log(Some(&before), None),
        chart_raw_log(Some(&before), Some(&no_uid)),
        chart_raw_log(Some(&before), Some(&no_pv)),
        chart_raw_log(Some(&before), Some(&different_pv)),
        chart_raw_log(Some(&before), Some(&unchanged_uid)),
        log.replacen(CHART_BEFORE, CHART_AFTER, 1),
        log.replace(CHART_PASS, &format!("{CHART_AFTER}{after}\r\n{CHART_PASS}")),
    ] {
        let mut output = Vec::new();
        assert!(run("chart", bad.as_bytes(), &mut output).is_err());
        assert!(output.is_empty());
    }
}

#[test]
fn rejects_oversized_or_non_utf8_console_before_parsing() {
    for bad in [vec![b'a'; MAX_JSON + 1], vec![0xff]] {
        let mut output = Vec::new();
        assert!(run("distributed", bad.as_slice(), &mut output).is_err());
        assert!(output.is_empty());
    }
}

#[test]
fn rejects_foreign_lifecycle_records_and_omitted_seeds() {
    let chart = chart_raw_log(
        Some(&chart_snapshot("pod-a", false)),
        Some(&chart_snapshot("pod-b", true)),
    );
    let distributed = distributed_fixture();
    for (mode, good, seeds, foreign) in [
        (
            "chart",
            chart,
            vec![workload("seed", 9092, 0, 32)],
            "statefulset.apps/forge-owner1 created",
        ),
        (
            "distributed-routed",
            distributed,
            vec![
                workload("seed", 19000, 0, 32),
                workload("seed", 19000, 32, 16),
            ],
            "statefulset.apps/forge-guest created",
        ),
    ] {
        for seed in seeds {
            assert!(good.contains(&seed));
            for bad in [
                good.replacen(&seed, "", 1),
                good.replacen(&seed, &format!("{foreign}\r\n{seed}"), 1),
                format!("{good}\r\n{foreign}"),
            ] {
                let mut output = Vec::new();
                assert!(run(mode, bad.as_bytes(), &mut output).is_err(), "{mode}");
                assert!(output.is_empty());
            }
        }
    }
}

#[test]
fn chart_compares_the_declared_pv_source_and_mounts_the_volume_root() {
    let before = chart_snapshot("pod-a", false);
    let after = chart_snapshot("pod-b", true);
    let mut before_local = before.clone();
    let mut after_local = after.clone();
    for snapshot in [&mut before_local, &mut after_local] {
        let spec = snapshot["items"][2]["spec"].as_object_mut().unwrap();
        spec.insert("local".into(), json!({"path":"/var/lib/lab/retained"}));
        spec.remove("hostPath");
    }
    chart_identity(&before_local, &after_local).unwrap();
    assert!(chart_identity(&before, &after_local).is_err());

    for (path, wrong) in [
        ("/items/2/spec/hostPath/path", json!("/var/lib/lab/swapped")),
        ("/items/2/spec/hostPath/path", json!("")),
        ("/items/2/spec/hostPath", Value::Null),
    ] {
        let mut bad = after.clone();
        *bad.pointer_mut(path).unwrap() = wrong;
        assert!(chart_identity(&before, &bad).is_err(), "{path}");
    }
    let mut bad = after.clone();
    bad["items"][0]["spec"]["containers"][0]["volumeMounts"][0]["subPath"] = json!("other");
    assert!(chart_identity(&before, &bad).is_err());
    let mut bad = after.clone();
    bad["items"][0]["spec"]["initContainers"][0]["volumeMounts"][0]["subPathExpr"] =
        json!("$(OTHER)");
    assert!(chart_identity(&before, &bad).is_err());
    let mut bad = after.clone();
    bad["items"][2]["spec"]["nodeAffinity"] = json!({"required":{"nodeSelectorTerms":[{
        "matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In","values":["other"]}]
    }]}});
    assert!(chart_identity(&before, &bad).is_err());
}

#[test]
fn chart_rejects_an_init_bypass_or_serving_a_different_store() {
    let before = chart_snapshot("pod-a", false);
    let after = chart_snapshot("pod-b", true);
    for (path, wrong) in [
        (
            "/items/0/spec/initContainers/0/command",
            json!(["/bin/true"]),
        ),
        ("/items/0/spec/initContainers/0/args/0", json!("exit 0")),
        ("/items/0/spec/initContainers/0/args/2", json!("/other")),
        ("/items/0/spec/containers/0/command", json!(["/bin/true"])),
        ("/items/0/spec/containers/0/args/0", json!("/other")),
    ] {
        let mut bad = after.clone();
        *bad.pointer_mut(path).unwrap() = wrong;
        assert!(chart_identity(&before, &bad).is_err(), "{path}");
    }
}

#[path = "../../../../tests/support/cas_dir.rs"]
mod cas_dir;

#[test]
fn live_chart_command_rejects_noop_init_or_ambiguous_witness_before_pass() {
    let dir = cas_dir::Dir::new();
    let before = dir.0.join("before.json");
    let after = dir.0.join("after.json");
    let argv = [
        "chart-reopen".into(),
        before.clone().into_os_string(),
        after.clone().into_os_string(),
    ];
    std::fs::write(&before, chart_snapshot("pod-a", false).to_string()).unwrap();
    let strict = chart_snapshot("pod-b", true);
    let read = |snapshot: &str| {
        std::fs::write(&after, snapshot).unwrap();
        let mut stdout = Vec::new();
        let result = crate::dispatch(&argv, &b""[..], &mut stdout);
        assert!(stdout.is_empty());
        result
    };
    read(&strict.to_string()).unwrap();
    let mut noop = strict.clone();
    noop["items"][0]["spec"]["initContainers"][0]["args"][0] = json!("exit 0");
    assert!(read(&noop.to_string()).is_err());
    let mut loose = strict.clone();
    loose["items"][0]["spec"]["containers"][0]["env"] = json!([]);
    assert!(read(&loose.to_string()).is_err());
    let duplicate = strict.to_string().replacen(
        "\"uid\":\"pod-b\"",
        "\"uid\":\"bogus\",\"uid\":\"pod-b\"",
        1,
    );
    assert_ne!(duplicate, strict.to_string());
    assert!(read(&duplicate).is_err());
}

#[test]
fn ordered_chart_verdict_refuses_ambiguous_workload_receipt() {
    let chart = chart_raw_log(
        Some(&chart_snapshot("pod-a", false)),
        Some(&chart_snapshot("pod-b", true)),
    );
    // An otherwise valid last occurrence cannot mask a conflicting first one.
    let bad = chart.replacen(r#""port":9092"#, r#""port":19000,"port":9092"#, 1);
    assert_ne!(chart, bad);
    let mut stdout = Vec::new();
    assert!(run("chart", bad.as_bytes(), &mut stdout).is_err());
    assert!(stdout.is_empty());
}
