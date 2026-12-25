use super::{rejection, render, storage};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) fn verify() -> Result<(), String> {
    // A custom release name goes through the launcher, outside this suite
    // of cases that use the standard release name.
    storage_scenarios()?;
    refusal_scenarios()
}

fn storage_scenarios() -> Result<(), String> {
    let mut inputs = BTreeMap::new();
    for (name, settings) in [
        ("serving", None),
        (
            "maintenance",
            Some("lifecycle.maintenance=true,storage.requireExistingStore=true"),
        ),
        (
            "resumed",
            Some("storage.requireExistingStore=true,image.ref=forge-cache:candidate"),
        ),
        ("generated-size", Some("storage.size=16Gi")),
        ("generated-class", Some("storage.className=another-class")),
        (
            "generated-mode",
            Some("storage.accessMode=ReadWriteOncePod"),
        ),
        ("supplied", Some("storage.existingClaim=private-cache")),
        (
            "supplied-maintenance",
            Some("storage.existingClaim=private-cache,lifecycle.maintenance=true"),
        ),
        (
            "supplied-different",
            Some("storage.existingClaim=other-cache"),
        ),
    ] {
        let mut args = vec!["--kube-version", "1.29.0", "--is-upgrade"];
        if let Some(settings) = settings {
            args.extend(["--set", settings]);
        }
        let documents = render(&args).map_err(|error| format!("{name}: {error}"))?;
        inputs.insert(name, documents);
    }

    for (name, parent, field, replacement) in [
        ("ordinal", "/spec", "ordinals", Some(json!({"start": 1}))),
        ("multiple", "/spec", "replicas", Some(json!(2))),
        (
            "deleting",
            "/spec/persistentVolumeClaimRetentionPolicy",
            "whenScaled",
            Some(json!("Delete")),
        ),
        (
            "legacy",
            "/spec",
            "persistentVolumeClaimRetentionPolicy",
            None,
        ),
        (
            "different-owner",
            "/metadata",
            "name",
            Some(json!("forge-other")),
        ),
        (
            "subpath",
            "/spec/template/spec/containers/0/volumeMounts/0",
            "subPath",
            Some(json!("other-store")),
        ),
    ] {
        let documents = mutate(&inputs["serving"], parent, field, replacement)
            .map_err(|error| format!("{name}: {error}"))?;
        inputs.insert(name, documents);
    }

    // A saved rollback and a rendered upgrade go through the same preflight.
    for (current, target, refusal) in [
        ("serving", "maintenance", None),
        ("maintenance", "resumed", None),
        ("resumed", "serving", None),
        ("resumed", "legacy", None),
        ("supplied", "supplied-maintenance", None),
        (
            "serving",
            "generated-size",
            Some("storage selection changed"),
        ),
        (
            "serving",
            "generated-class",
            Some("storage selection changed"),
        ),
        (
            "serving",
            "generated-mode",
            Some("storage selection changed"),
        ),
        ("serving", "supplied", Some("storage selection changed")),
        ("supplied", "serving", Some("storage selection changed")),
        (
            "supplied",
            "supplied-different",
            Some("storage selection changed"),
        ),
        ("serving", "ordinal", Some("single owner at ordinal zero")),
        ("serving", "multiple", Some("single owner at ordinal zero")),
        (
            "serving",
            "deleting",
            Some("must retain the generated claim"),
        ),
        (
            "serving",
            "different-owner",
            Some("same StatefulSet and namespace"),
        ),
        ("serving", "subpath", Some("data volume directly at /data")),
    ] {
        let outcome = storage::compare(&inputs[current], &inputs[target]);
        match (refusal, outcome) {
            (None, Ok(())) => {}
            (None, Err(error)) => return Err(format!("{current} -> {target}: {error}")),
            (Some(expected), Ok(())) => {
                return Err(format!(
                    "{current} -> {target}: accepted, expected {expected:?}"
                ));
            }
            (Some(expected), Err(actual)) => {
                require_message(&format!("{current} -> {target}"), expected, &actual)?;
            }
        }
    }
    Ok(())
}

fn mutate(
    original: &[Value],
    parent: &str,
    field: &str,
    replacement: Option<Value>,
) -> Result<Vec<Value>, String> {
    let mut documents = original.to_vec();
    let mut owners = documents
        .iter_mut()
        .filter(|doc| doc.get("kind").and_then(Value::as_str) == Some("StatefulSet"));
    let owner = owners
        .next()
        .ok_or("serving render omitted the StatefulSet")?;
    if owners.next().is_some() {
        return Err("serving render returned multiple StatefulSets".into());
    }
    let fields = owner
        .pointer_mut(parent)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| format!("missing object at {parent} in serving render"))?;
    if fields.get(field) == replacement.as_ref() {
        return Err(format!("mutation at {parent}/{field} would change nothing"));
    }
    if let Some(value) = replacement {
        fields.insert(field.into(), value);
    } else {
        fields.remove(field);
    }
    Ok(documents)
}

fn refusal_scenarios() -> Result<(), String> {
    for setting in [
        "hostNetwork=true",
        "grpc.bind=0.0.0.0",
        "replicaCount=2",
        "cache.maxMiB=-1",
        "cache.maxMiB=0.5",
        "cache.maxParts=9007199254740992",
        "cache.maxMib=10",
        "storage.size=0Gi",
        "resources.requests.cup=2",
        r"nodeSelector.kubernetes\.io/os=windows",
        "service.type=LoadBalancer",
        "cache.retention=true",
        "cache.retention=FIFO",
        "inventory.enabled=1",
        "inventory.port=9092",
        "inventory.port=1023",
        "inventory.port=65536",
        "inventory.metrics.enabled=true",
        "storage.requireExistingStore=1",
        "storage.existingClaim=Invalid_Claim",
        "storage.accessMode=ReadWriteMany",
        "storage.reserveMiB=0",
        "storage.minFreeMiB=-1",
        "storage.minFreeMiB=0.5",
        "storage.minFreeMiB=1Mi",
        "storage.minFreeMiB=8796093022208",
        "probes.startupFailureThreshold=-1",
        "probes.startupFailureThreshold=721",
        "probes.liveness=true",
        "lifecycle.maintenance=1",
        "lifecycle.terminationGracePeriodSeconds=34",
        "lifecycle.terminationGracePeriodSeconds=301",
        "lifecycle.terminationGracePeriodSeconds=35.5",
        "tolerations[0].operator=In",
        "tolerations[0].effects=NoSchedule",
    ] {
        require_refusal(&["--set", setting], "values")?;
    }

    for (setting, expected) in [
        ("inventory.trackOwners=true", "requires inventory.enabled"),
        (
            "inventory.enabled=true,inventory.trackOwners=true,cache.retention=fifo",
            "requires cache.retention=off",
        ),
        (
            "inventory.enabled=true,inventory.trackOwners=true,cache.maxParts=262145",
            "at most 262144",
        ),
        (
            "cache.retention=second-chance,cache.maxParts=262145",
            "at most 262144",
        ),
        (
            "storage.size=1024Mi",
            "cache.maxMiB plus storage.reserveMiB",
        ),
        ("cache.maxMiB=9000", "cache.maxMiB plus storage.reserveMiB"),
        (
            "storage.size=2Gi,storage.reserveMiB=1025",
            "cache.maxMiB plus storage.reserveMiB",
        ),
        (
            "storage.minFreeMiB=8192",
            "storage.minFreeMiB must be smaller than storage.size",
        ),
        (
            "storage.minFreeMiB=8193",
            "storage.minFreeMiB must be smaller than storage.size",
        ),
        (
            "storage.size=9999999999Ti",
            "maximum representable capacity",
        ),
        (
            "storage.existingClaim=private-cache,storage.reserveMiB=1024",
            "only be changed for generated claims",
        ),
        (
            "storage.existingClaim=private-cache,storage.accessMode=ReadWriteOncePod",
            "only be changed for generated claims",
        ),
        (
            "tolerations[0].operator=Exists,tolerations[0].value=nvme",
            "an empty value for Exists",
        ),
        (
            "tolerations[0].key=disk,tolerations[0].tolerationSeconds=0",
            "requires the NoExecute effect",
        ),
    ] {
        require_refusal(&["--kube-version", "1.29.0", "--set", setting], expected)?;
    }
    require_refusal(
        &[
            "--kube-version",
            "1.28.9",
            "--set",
            "storage.accessMode=ReadWriteOncePod",
        ],
        "requires Kubernetes 1.29",
    )
}

fn require_refusal(args: &[&str], expected: &str) -> Result<(), String> {
    let case = format!("helm template {args:?}");
    let stderr = rejection(args).map_err(|error| format!("{case}: {error}"))?;
    require_message(&case, expected, &stderr)
}

fn require_message(case: &str, expected: &str, actual: &str) -> Result<(), String> {
    if !actual.contains(expected) {
        return Err(format!(
            "{case}: expected diagnostic containing {expected:?}, got {actual:?}"
        ));
    }
    Ok(())
}
