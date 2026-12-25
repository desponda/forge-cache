use super::{
    quantity::Quantity,
    resources::{Targets, plan},
};
use serde_json::{Value, json};
use std::cmp::Ordering;

const MIB: u128 = 1 << 20;
const GIB: u128 = 1 << 30;

fn owner(claim: Option<&str>, quota: u128, objects: u128, parts: u128) -> Value {
    // Keep YAML scalars as strings, as in the original BaseLoader input.
    let mut owner = json!({
        "kind": "StatefulSet",
        "metadata": {
            "name": "forge-fixture",
            "labels": { "app.kubernetes.io/name": "forge-cache" }
        },
        "spec": {
            "replicas": "1",
            "template": { "spec": { "containers": [{
                "name": "cache",
                "command": ["forge-service"],
                "args": ["/data", "9092"],
                "env": [
                    { "name": "FORGE_MAX_BYTES", "value": quota.to_string() },
                    { "name": "FORGE_MAX_OBJECTS", "value": objects.to_string() },
                    { "name": "FORGE_MAX_PARTS", "value": parts.to_string() }
                ],
                "resources": {
                    "requests": { "cpu": "250m", "memory": "512Mi" },
                    "limits": { "memory": "2Gi" }
                },
                "volumeMounts": [{ "name": "data", "mountPath": "/data" }]
            }] } }
        }
    });
    if let Some(name) = claim {
        owner["spec"]["template"]["spec"]["volumes"] = json!([{
            "name": "data", "persistentVolumeClaim": { "claimName": name }
        }]);
    } else {
        owner["spec"]["volumeClaimTemplates"] = json!([{
            "metadata": { "name": "data" },
            "spec": { "resources": { "requests": { "storage": "8Gi" } } }
        }]);
    }
    owner
}

fn generated_owner() -> Value {
    owner(None, GIB, 65536, 262144)
}

fn cache(owner: &mut Value) -> &mut Value {
    &mut owner["spec"]["template"]["spec"]["containers"][0]
}

fn append_env(owner: &mut Value, name: &str, value: &str) {
    cache(owner)["env"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "name": name, "value": value }));
}

fn quantity(raw: &str) -> Quantity {
    Quantity::parse(raw).unwrap_or_else(|error| panic!("{raw:?}: {error}"))
}

fn report(owner: Value, targets: &Targets) -> Value {
    plan(&[owner], targets).expect("expected a sizing report")
}

fn messages_contain(report: &Value, field: &str, text: &str) {
    let messages = report[field].as_array().expect("report messages");
    assert!(
        messages.iter().any(|message| message
            .as_str()
            .is_some_and(|message| message.contains(text))),
        "expected {text:?} among {field}: {messages:?}"
    );
}

fn reject(owner: Value, text: &str) {
    let error = plan(&[owner], &Targets::default()).expect_err("invalid manifest accepted");
    assert!(error.contains(text), "expected {text:?}, got {error:?}");
}

#[test]
fn exact_resource_quantities() {
    for (literal, equivalent, bytes, millicores) in [
        ("0.250", "250m", 1, 250),
        ("250m", ".25", 1, 250),
        ("0.25m", "250u", 1, 1),
        ("1.5Gi", "1610612736", 1_610_612_736, 1_610_612_736_000),
        ("128e6", "128000000", 128_000_000, 128_000_000_000),
        (
            "1.5E",
            "1500000000000000000",
            1_500_000_000_000_000_000,
            1_500_000_000_000_000_000_000,
        ),
        ("2e-3", "2m", 1, 2),
    ] {
        let parsed = quantity(literal);
        assert_eq!(
            parsed.cmp(&quantity(equivalent)),
            Ordering::Equal,
            "{literal}"
        );
        assert_eq!(parsed.ceil(1), bytes, "{literal}");
        assert_eq!(parsed.ceil(1000), millicores, "{literal}");
    }
    for literal in ["-250m", "NaN", "2GB", "1e999999999", "9Ei", "250 m", "true"] {
        assert!(Quantity::parse(literal).is_err(), "accepted {literal:?}");
    }
    assert_eq!(
        quantity("0.250").cmp(&quantity("250.0001m")),
        Ordering::Less
    );
    assert_eq!(
        quantity("0.25m").cmp(&quantity("249.999u")),
        Ordering::Greater
    );
    assert_eq!(quantity("0.25m").cmp(&quantity("250.001u")), Ordering::Less);
    assert_eq!(quantity("2e-3").cmp(&quantity("2000.001u")), Ordering::Less);
    assert_eq!(
        quantity("1.5Gi").cmp(&Quantity::integer(1_610_612_735).plus(1)),
        Ordering::Equal
    );
}

#[test]
fn default_capacity_and_payload_terms() {
    let result = report(generated_owner(), &Targets::default());
    assert_eq!(
        result["resources"],
        json!({
            "cpu_millicores": { "request": "250", "limit": null },
            "memory_bytes": { "request": (512 * MIB).to_string(), "limit": (2 * GIB).to_string() }
        })
    );
    let memory = &result["memory_estimate_bytes"];
    for (name, mib) in [
        ("bytestream_payloads", 64),
        ("batch_payloads", 24),
        ("unary_decode_messages", 32),
        ("connection_receive_windows", 16),
        ("redb_configured_cache", 16),
        ("total_selected", 152),
    ] {
        assert_eq!(memory[name], (mib * MIB).to_string(), "{name}");
    }
    let limits = &result["limits"];
    assert_eq!(limits["object_bytes"], (16 * MIB).to_string());
    assert_eq!(limits["batch_bytes"], (3 * MIB).to_string());
    assert_eq!(limits["action_result_bytes"], MIB.to_string());
    assert_eq!(limits["minimum_free_bytes"], "0");
    assert_eq!(result["pvc"]["claim"], "data-forge-fixture-0");
    assert_eq!(result["pvc"]["headroom_bytes"], (7 * GIB).to_string());
    assert_eq!(result["pvc"]["live_index_fields_bytes"], "24641536");
    assert_eq!(result["errors"], json!([]));
}

#[test]
fn tracked_and_retaining_estimates_use_effective_slots() {
    let mut tracked = owner(None, GIB, 12, 20);
    append_env(&mut tracked, "FORGE_INVENTORY_PORT", "9093");
    append_env(&mut tracked, "FORGE_TRACK_OWNERS", "1");
    let tracked = report(tracked, &Targets::default());
    let memory = &tracked["memory_estimate_bytes"];
    assert_eq!(memory["tracked_extent_fields"], "960");
    // Twelve combined action and object slots give at most six by six links.
    assert_eq!(
        memory["tracked_dependency_fields"],
        (36 * 72 + 12 * 36).to_string()
    );
    assert_eq!(memory["retention_fields"], "0");

    let mut retaining = owner(None, GIB, 12, 20);
    append_env(&mut retaining, "FORGE_RETENTION", "second-chance");
    let retaining = report(retaining, &Targets::default());
    let memory = &retaining["memory_estimate_bytes"];
    assert_eq!(memory["retention_fields"], "780");
    assert_eq!(memory["tracked_extent_fields"], "960");
    assert_eq!(retaining["errors"], json!([]));

    let mut invalid = owner(None, GIB, 65536, 262145);
    append_env(&mut invalid, "FORGE_RETENTION", "fifo");
    messages_contain(&report(invalid, &Targets::default()), "errors", "262144");
}

#[test]
fn compare_exact_requests_and_limits_before_rounding() {
    let mut manifest = generated_owner();
    cache(&mut manifest)["resources"] = json!({
        "requests": { "cpu": "250.5m", "memory": "1.0001Gi" },
        "limits": { "cpu": "0.2504", "memory": "1Gi" }
    });
    let result = report(manifest, &Targets::default());
    messages_contain(&result, "errors", "CPU request exceeds");
    messages_contain(&result, "errors", "memory request exceeds");
    assert_eq!(
        result["resources"]["cpu_millicores"],
        json!({ "request": "251", "limit": "251" })
    );
}

#[test]
fn estimates_and_operator_targets_warn_without_refusal() {
    let mut manifest = generated_owner();
    cache(&mut manifest)["resources"] = json!({
        "requests": { "cpu": "100m", "memory": "32Mi" },
        "limits": { "cpu": "200m", "memory": "96Mi" }
    });
    let result = report(
        manifest,
        &Targets {
            cpu_target: Some(quantity("300m")),
            memory_target: Some(quantity("256Mi")),
            disk_overhead: Some(quantity("8Gi")),
            ..Targets::default()
        },
    );
    assert_eq!(result["errors"], json!([]));
    for warning in [
        "CPU limit is below the supplied target",
        "memory limit is below the selected allocation estimate",
        "memory limit is below the supplied target",
        "PVC headroom is below the supplied overhead allowance",
    ] {
        messages_contain(&result, "warnings", warning);
    }
}

#[test]
fn existing_claim_measurement_and_generated_refusal() {
    let existing = owner(Some("bound-cache"), GIB, 65536, 262144);
    let unknown = report(existing.clone(), &Targets::default());
    assert_eq!(unknown["pvc"]["claim"], "bound-cache");
    assert_eq!(unknown["pvc"]["headroom_bytes"], Value::Null);
    assert_eq!(unknown["pvc"]["requested_bytes"], Value::Null);
    let verified = report(
        existing.clone(),
        &Targets {
            pvc_capacity: Some(quantity("2Gi")),
            ..Targets::default()
        },
    );
    assert_eq!(verified["pvc"]["headroom_bytes"], GIB.to_string());
    let equal = report(
        existing,
        &Targets {
            pvc_capacity: Some(quantity("1Gi")),
            ..Targets::default()
        },
    );
    assert_eq!(equal["pvc"]["headroom_bytes"], "0");
    messages_contain(&equal, "errors", "supplied PVC capacity must exceed");

    let generated = owner(None, 8 * GIB, 65536, 262144);
    let larger_measured = report(
        generated,
        &Targets {
            pvc_capacity: Some(quantity("16Gi")),
            ..Targets::default()
        },
    );
    messages_contain(
        &larger_measured,
        "errors",
        "generated PVC request must exceed",
    );

    let undersized = owner(None, 8 * GIB - MIB, 65536, 262144);
    let estimate = report(undersized, &Targets::default());
    assert_eq!(estimate["pvc"]["headroom_bytes"], MIB.to_string());
    messages_contain(
        &estimate,
        "warnings",
        "PVC headroom is below the live index field estimate",
    );
}

#[test]
fn fractional_headroom_is_compared_before_rounding() {
    let existing = owner(Some("bound-cache"), GIB, 12, 20);
    let result = report(
        existing,
        &Targets {
            // Independently compute 1,073,741,824 quota bytes plus 1,000.5.
            pvc_capacity: Some(quantity("1073742824.5")),
            disk_overhead: Some(quantity("1001")),
            ..Targets::default()
        },
    );
    assert_eq!(result["pvc"]["headroom_bytes"], "1001");
    assert_eq!(result["pvc"]["overhead_allowance_bytes"], "1001");
    messages_contain(
        &result,
        "warnings",
        "PVC headroom is below the supplied overhead allowance",
    );
    assert_eq!(result["errors"], json!([]));
}

#[test]
fn malformed_or_out_of_scope_manifest_is_refused() {
    let mut manifest = generated_owner();
    cache(&mut manifest)["resources"]["requests"]["memory"] = json!("512MB");
    reject(manifest, "invalid quantity");

    let mut manifest = generated_owner();
    append_env(&mut manifest, "FORGE_MAX_BYTES", "1073741824");
    reject(manifest, "duplicate");

    let mut manifest = generated_owner();
    manifest["spec"]["replicas"] = json!("2");
    reject(manifest, "single");

    let mut manifest = generated_owner();
    manifest["spec"]["ordinals"] = json!({ "start": "1" });
    reject(manifest, "ordinal zero");

    let mut manifest = generated_owner();
    append_env(&mut manifest, "FORGE_PREFILL_SOURCE", "1");
    reject(manifest, "prefill");
}

#[test]
fn runtime_brake_is_independent_of_nominal_headroom() {
    let mut manifest = generated_owner();
    append_env(
        &mut manifest,
        "FORGE_MIN_FREE_BYTES",
        &(7680 * MIB).to_string(),
    );
    let result = report(manifest, &Targets::default());
    assert_eq!(
        result["limits"]["minimum_free_bytes"],
        (7680 * MIB).to_string()
    );
    assert_eq!(result["pvc"]["headroom_bytes"], (7 * GIB).to_string());
    messages_contain(
        &result,
        "warnings",
        "runtime free-space brake can stop writes before the logical quota",
    );

    let mut manifest = generated_owner();
    append_env(
        &mut manifest,
        "FORGE_MIN_FREE_BYTES",
        &(8 * GIB).to_string(),
    );
    let result = report(
        manifest,
        &Targets {
            pvc_capacity: Some(quantity("16Gi")),
            ..Targets::default()
        },
    );
    messages_contain(
        &result,
        "errors",
        "runtime free-space brake must be below the generated PVC request",
    );

    let mut manifest = generated_owner();
    append_env(
        &mut manifest,
        "FORGE_MIN_FREE_BYTES",
        &(MIB + 1).to_string(),
    );
    reject(manifest, "whole MiB");
}

#[test]
fn supplied_claim_brake_refusal_uses_verified_capacity() {
    let mut manifest = owner(Some("bound-cache"), GIB, 65536, 262144);
    append_env(
        &mut manifest,
        "FORGE_MIN_FREE_BYTES",
        &(2 * GIB).to_string(),
    );
    let unknown = report(manifest.clone(), &Targets::default());
    assert_eq!(unknown["pvc"]["headroom_bytes"], Value::Null);
    messages_contain(
        &unknown,
        "warnings",
        "cannot check the runtime free-space brake",
    );
    let too_small = report(
        manifest.clone(),
        &Targets {
            pvc_capacity: Some(quantity("2Gi")),
            ..Targets::default()
        },
    );
    messages_contain(
        &too_small,
        "errors",
        "runtime free-space brake must be below the supplied PVC capacity",
    );
    let ample = report(
        manifest,
        &Targets {
            pvc_capacity: Some(quantity("4Gi")),
            ..Targets::default()
        },
    );
    assert_eq!(ample["warnings"], json!([]));
    assert_eq!(ample["errors"], json!([]));
}
