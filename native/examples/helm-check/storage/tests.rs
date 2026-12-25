use super::*;
use serde_json::json;

fn fixture(claim: Option<&str>) -> Vec<Value> {
    let mut owner = json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": "forge-ci", "labels": {"app.kubernetes.io/name": "forge-cache"}},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app.kubernetes.io/name": "forge-cache"}},
            "template": {"spec": {"containers": [{
                "name": "cache", "image": "forge-cache:baseline",
                "volumeMounts": [{"name": "data", "mountPath": "/data"}]
            }]}},
        }
    });
    let spec = &mut owner["spec"];
    if let Some(name) = claim {
        spec["template"]["spec"]["volumes"] = json!([
            {"name": "data", "persistentVolumeClaim": {"claimName": name}}
        ]);
    } else {
        spec["volumeClaimTemplates"] = json!([{
            "metadata": {"name": "data"},
            "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "8Gi"}}}
        }]);
        spec["persistentVolumeClaimRetentionPolicy"] =
            json!({"whenDeleted": "Retain", "whenScaled": "Retain"});
    }
    vec![Value::Null, json!({"kind": "ConfigMap"}), owner]
}

fn changed(base: &[Value], change: impl FnOnce(&mut Value)) -> Vec<Value> {
    let mut result = base.to_vec();
    change(result.last_mut().unwrap());
    result
}

fn reject(current: &[Value], target: &[Value], message: &str) {
    assert_eq!(compare(current, target).unwrap_err(), message);
}

#[test]
fn rendered_upgrade_and_rollback_matrix() {
    let serving = fixture(None);
    let maintenance = changed(&serving, |owner| {
        let spec = &mut owner["spec"];
        spec["replicas"] = json!(0);
        spec["template"]["spec"]["initContainers"] = json!([{"name": "require-existing-store"}]);
    });
    let resumed = changed(&maintenance, |owner| {
        owner["spec"]["replicas"] = json!(1);
        owner["spec"]["template"]["spec"]["containers"][0]["image"] =
            json!("forge-cache:candidate");
    });
    let legacy = changed(&serving, |owner| {
        owner["spec"]
            .as_object_mut()
            .unwrap()
            .remove("persistentVolumeClaimRetentionPolicy");
    });
    let supplied = fixture(Some("private-cache"));
    let supplied_maintenance = changed(&supplied, |owner| owner["spec"]["replicas"] = json!(0));
    let supplied_different = fixture(Some("other-cache"));
    for (current, target) in [
        (&serving, &maintenance),
        (&maintenance, &resumed),
        (&resumed, &serving),
        (&resumed, &legacy),
        (&supplied, &supplied_maintenance),
    ] {
        compare(current, target).unwrap();
    }
    for changed_template in [
        changed(&serving, |owner| {
            owner["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"] =
                json!("16Gi")
        }),
        changed(&serving, |owner| {
            owner["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"] =
                json!("another-class")
        }),
        changed(&serving, |owner| {
            owner["spec"]["volumeClaimTemplates"][0]["spec"]["accessModes"] =
                json!(["ReadWriteOncePod"])
        }),
    ] {
        reject(&serving, &changed_template, STORAGE_CHANGED);
    }
    reject(&serving, &supplied, STORAGE_CHANGED);
    reject(&supplied, &serving, STORAGE_CHANGED);
    reject(&supplied, &supplied_different, STORAGE_CHANGED);

    let ordinal_message =
        "target manifest must select a single owner at ordinal zero or suspend it";
    let ordinal = changed(&serving, |owner| {
        owner["spec"]["ordinals"] = json!({"start": 1})
    });
    let multiple = changed(&serving, |owner| owner["spec"]["replicas"] = json!(2));
    reject(&serving, &ordinal, ordinal_message);
    reject(&serving, &multiple, ordinal_message);
    for event in ["whenDeleted", "whenScaled"] {
        let deleting = changed(&serving, |owner| {
            owner["spec"]["persistentVolumeClaimRetentionPolicy"][event] = json!("Delete")
        });
        reject(
            &serving,
            &deleting,
            "target manifest must retain the generated claim on deletion and scale-down",
        );
    }
    let different_owner = changed(&serving, |owner| {
        owner["metadata"]["name"] = json!("forge-other")
    });
    reject(&serving, &different_owner, OWNER_CHANGED);
    let subpath = changed(&legacy, |owner| {
        owner["spec"]["template"]["spec"]["containers"][0]["volumeMounts"][0]["subPath"] =
            json!("other-store")
    });
    reject(
        &serving,
        &subpath,
        "target manifest must mount the writable data volume directly at /data",
    );
}

#[test]
fn workload_identity_and_storage_selectors_are_checked() {
    let serving = fixture(None);
    let supplied = fixture(Some("private-cache"));
    let mut mixed = serving.clone();
    mixed.push(supplied[2].clone());
    reject(
        &serving,
        &mixed,
        "target manifest must contain exactly one StatefulSet",
    );
    reject(
        &[],
        &serving,
        "current manifest must contain exactly one StatefulSet",
    );
    let non_owner = changed(&serving, |owner| {
        owner["metadata"]["labels"]["app.kubernetes.io/name"] = json!("other")
    });
    reject(
        &serving,
        &non_owner,
        "target manifest does not describe a Forge Cache StatefulSet",
    );
    let a = changed(&serving, |owner| {
        owner["metadata"]["namespace"] = json!("a")
    });
    let b = changed(&serving, |owner| {
        owner["metadata"]["namespace"] = json!("b")
    });
    compare(&serving, &a).unwrap();
    reject(&a, &b, OWNER_CHANGED);

    let missing_cache = changed(&serving, |owner| {
        owner["spec"]["template"]["spec"]["containers"][0]["name"] = json!("other")
    });
    let duplicate_cache = changed(&serving, |owner| {
        let containers = owner["spec"]["template"]["spec"]["containers"]
            .as_array_mut()
            .unwrap();
        containers.push(containers[0].clone());
    });
    for invalid in [&missing_cache, &duplicate_cache] {
        reject(
            &serving,
            invalid,
            "target manifest must contain exactly one cache container",
        );
    }

    for (field, value) in [
        ("name", json!("other")),
        ("readOnly", json!(true)),
        ("subPathExpr", json!("$(OTHER)")),
    ] {
        let mount = changed(&serving, |owner| {
            owner["spec"]["template"]["spec"]["containers"][0]["volumeMounts"][0][field] = value
        });
        reject(
            &serving,
            &mount,
            "target manifest must mount the writable data volume directly at /data",
        );
    }
    let duplicate_mount = changed(&serving, |owner| {
        let mounts = owner["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
            .as_array_mut()
            .unwrap();
        mounts.push(mounts[0].clone());
    });
    reject(
        &serving,
        &duplicate_mount,
        "target manifest must mount the writable data volume directly at /data",
    );
    let mixed_selection = changed(&serving, |owner| {
        owner["spec"]["template"]["spec"]["volumes"] =
            supplied[2]["spec"]["template"]["spec"]["volumes"].clone()
    });
    let wrong_template_name = changed(&serving, |owner| {
        owner["spec"]["volumeClaimTemplates"][0]["metadata"]["name"] = json!("different")
    });
    let duplicate_template = changed(&serving, |owner| {
        let templates = owner["spec"]["volumeClaimTemplates"]
            .as_array_mut()
            .unwrap();
        templates.push(templates[0].clone());
    });
    for invalid in [&mixed_selection, &wrong_template_name, &duplicate_template] {
        reject(
            &serving,
            invalid,
            "target manifest must select only the generated data claim",
        );
    }

    let missing_volume = changed(&supplied, |owner| {
        owner["spec"]["template"]["spec"]["volumes"] = json!([])
    });
    let duplicate_volume = changed(&supplied, |owner| {
        let volumes = owner["spec"]["template"]["spec"]["volumes"]
            .as_array_mut()
            .unwrap();
        volumes.push(volumes[0].clone());
    });
    for invalid in [&missing_volume, &duplicate_volume] {
        reject(
            &supplied,
            invalid,
            "target manifest must select exactly one existing data volume",
        );
    }
    for claim in [
        json!({}),
        json!({"claimName":""}),
        json!({"claimName":"private-cache","readOnly":true}),
        json!({"claimName":"private-cache","readOnly":"false"}),
    ] {
        let unwritable = changed(&supplied, |owner| {
            owner["spec"]["template"]["spec"]["volumes"][0]["persistentVolumeClaim"] = claim
        });
        reject(
            &supplied,
            &unwritable,
            "target manifest must select a writable existing claim",
        );
    }
    let explicit_defaults = changed(&supplied, |owner| {
        owner["spec"]["volumeClaimTemplates"] = json!([]);
        owner["spec"]["template"]["spec"]["volumes"][0]["persistentVolumeClaim"]["readOnly"] =
            json!(false);
    });
    compare(&supplied, &explicit_defaults).unwrap();
}

#[test]
fn comparison_keeps_exact_claim_fields_and_legacy_scalar_semantics() {
    let serving = fixture(None);
    let default_ordinal_and_count = changed(&serving, |owner| {
        owner["spec"]["ordinals"] = json!({"start": 0});
        owner["spec"].as_object_mut().unwrap().remove("replicas");
        // The preflight compares storage, not the pod selector or image.
        owner["spec"]["selector"]["matchLabels"]["release"] = json!("other");
    });
    compare(&serving, &default_ordinal_and_count).unwrap();
    let claim_selector = changed(&serving, |owner| {
        owner["spec"]["volumeClaimTemplates"][0]["spec"]["selector"] =
            json!({"matchLabels": {"disk": "one"}});
    });
    reject(&serving, &claim_selector, STORAGE_CHANGED);
    let sized = changed(&serving, |owner| {
        owner["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"] =
            json!(8589934592_u64)
    });
    let floating = changed(&sized, |owner| {
        owner["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]["requests"]["storage"] =
            json!(8589934592.0)
    });
    compare(&sized, &floating).unwrap();
    reject(&serving, &sized, STORAGE_CHANGED);
    assert!(!same_value(
        &json!(9007199254740993_u64),
        &json!(9007199254740992.0)
    ));
    assert!(same_value(&json!(true), &json!(1)));
}
