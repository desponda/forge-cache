//! Read-only comparison of the storage selected by two rendered manifests.
use serde_json::Value;

const OWNER_CHANGED: &str = "compare manifests for the same StatefulSet and namespace";
const STORAGE_CHANGED: &str =
    "storage selection changed. Keep the claim name and template for an in-place rollout.";

enum Claim<'a> {
    Generated(&'a Value),
    Existing(&'a Value),
}

struct Owner<'a> {
    name: &'a Value,
    namespace: Option<&'a Value>,
    claim: Claim<'a>,
}

pub(super) fn compare(current: &[Value], target: &[Value]) -> Result<(), String> {
    let current = owner(current, "current manifest")?;
    let target = owner(target, "target manifest")?;
    if !same_value(current.name, target.name)
        || matches!((current.namespace, target.namespace), (Some(a), Some(b))
            if truthy(a) && truthy(b) && !same_value(a, b))
    {
        return Err(OWNER_CHANGED.into());
    }
    match (current.claim, target.claim) {
        (Claim::Generated(a), Claim::Generated(b)) | (Claim::Existing(a), Claim::Existing(b))
            if same_value(a, b) =>
        {
            Ok(())
        }
        _ => Err(STORAGE_CHANGED.into()),
    }
}

fn owner<'a>(documents: &'a [Value], label: &str) -> Result<Owner<'a>, String> {
    let mut workload = None;
    for doc in documents.iter().filter(|doc| truthy(doc)) {
        if field(doc, "kind")?.and_then(Value::as_str) == Some("StatefulSet")
            && workload.replace(doc).is_some()
        {
            return Err(format!("{label} must contain exactly one StatefulSet"));
        }
    }
    let owner = workload.ok_or_else(|| format!("{label} must contain exactly one StatefulSet"))?;
    let metadata = required(owner, "metadata")?;
    let name_label = match field(metadata, "labels")? {
        Some(labels) => field(labels, "app.kubernetes.io/name")?,
        None => None,
    };
    if name_label.and_then(Value::as_str) != Some("forge-cache") {
        return Err(format!(
            "{label} does not describe a Forge Cache StatefulSet"
        ));
    }

    let spec = required(owner, "spec")?;
    let ordinal = match field(spec, "ordinals")? {
        Some(ordinals) => field(ordinals, "start")?,
        None => None,
    };
    if ordinal.is_some_and(|start| !same_value(start, &Value::from(0)))
        || field(spec, "replicas")?.is_some_and(|replicas| {
            !same_value(replicas, &Value::from(0)) && !same_value(replicas, &Value::from(1))
        })
    {
        return Err(format!(
            "{label} must select a single owner at ordinal zero or suspend it"
        ));
    }

    let pod = required(required(spec, "template")?, "spec")?;
    let containers = named(
        sequence(required(pod, "containers")?, "containers")?,
        "name",
        "cache",
    )?;
    let [cache] = containers.as_slice() else {
        return Err(format!("{label} must contain exactly one cache container"));
    };
    let mounts = named(
        sequence(required(cache, "volumeMounts")?, "volumeMounts")?,
        "mountPath",
        "/data",
    )?;
    if !matches!(mounts.as_slice(), [mount] if mount.as_object().is_some_and(|fields|
        fields.len() == 2 && fields.get("name").and_then(Value::as_str) == Some("data")))
    {
        return Err(format!(
            "{label} must mount the writable data volume directly at /data"
        ));
    }

    let volumes: &[Value] = match field(pod, "volumes")? {
        Some(volumes) => sequence(volumes, "volumes")?,
        None => &[],
    };
    let volumes = named(volumes, "name", "data")?;
    let claim = if let Some(templates) = field(spec, "volumeClaimTemplates")?.filter(|v| truthy(v))
    {
        let templates = sequence(templates, "volumeClaimTemplates")?;
        if !volumes.is_empty()
            || templates.len() != 1
            || required(required(&templates[0], "metadata")?, "name")?.as_str() != Some("data")
        {
            return Err(format!("{label} must select only the generated data claim"));
        }
        if let Some(retention) = field(spec, "persistentVolumeClaimRetentionPolicy")? {
            for event in ["whenDeleted", "whenScaled"] {
                if field(retention, event)?.is_some_and(|value| value.as_str() != Some("Retain")) {
                    return Err(format!(
                        "{label} must retain the generated claim on deletion and scale-down"
                    ));
                }
            }
        }
        Claim::Generated(&templates[0])
    } else {
        let [volume] = volumes.as_slice() else {
            return Err(format!(
                "{label} must select exactly one existing data volume"
            ));
        };
        let writable = || format!("{label} must select a writable existing claim");
        let claim = field(volume, "persistentVolumeClaim")?.ok_or_else(writable)?;
        let name = field(claim, "claimName")?
            .filter(|value| truthy(value))
            .ok_or_else(writable)?;
        if field(claim, "readOnly")?.is_some_and(truthy) {
            return Err(writable());
        }
        Claim::Existing(name)
    };

    Ok(Owner {
        name: required(metadata, "name")?,
        namespace: field(metadata, "namespace")?,
        claim,
    })
}

fn field<'a>(value: &'a Value, key: &str) -> Result<Option<&'a Value>, String> {
    value
        .as_object()
        .map(|fields| fields.get(key))
        .ok_or_else(|| format!("expected a mapping when reading {key}"))
}

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a Value, String> {
    field(value, key)?.ok_or_else(|| format!("missing field {key}"))
}

fn sequence<'a>(value: &'a Value, key: &str) -> Result<&'a [Value], String> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| format!("{key} must be a sequence"))
}

fn named<'a>(items: &'a [Value], field_name: &str, name: &str) -> Result<Vec<&'a Value>, String> {
    let mut selected = Vec::new();
    for item in items {
        if required(item, field_name)?.as_str() == Some(name) {
            selected.push(item);
        }
    }
    Ok(selected)
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(v) => *v,
        Value::Number(v) => v.as_f64() != Some(0.0),
        Value::String(v) => !v.is_empty(),
        Value::Array(v) => !v.is_empty(),
        Value::Object(v) => !v.is_empty(),
    }
}

fn integer(value: &Value) -> Option<i128> {
    value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
        .or_else(|| value.as_bool().map(i128::from))
}

// PyYAML's parsed containers use Python equality. Preserve numeric scalar
// equality without rounding integral claim fields to f64 first.
fn same_value(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_value(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|right| same_value(v, right)))
        }
        _ => match (integer(left), integer(right)) {
            (Some(a), Some(b)) => a == b,
            (Some(a), None) => right
                .as_f64()
                .is_some_and(|b| b.fract() == 0.0 && a == b as i128),
            (None, Some(b)) => left
                .as_f64()
                .is_some_and(|a| a.fract() == 0.0 && a as i128 == b),
            (None, None) => left == right,
        },
    }
}

#[cfg(test)]
#[path = "storage/tests.rs"]
mod tests;
