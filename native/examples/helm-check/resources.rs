use super::quantity::Quantity;
use serde_json::{Value, json};
use std::collections::BTreeMap;

const MIB: u128 = 1 << 20;
const MAX_QUANTITY: u128 = i64::MAX as u128;
const OBJECT_BYTES: u128 = 16 * MIB;
const BATCH_BYTES: u128 = 3 * MIB;
const UNARY_CAS_DECODE_BYTES: u128 = 4 * MIB;
const CONNECTION_WINDOW_BYTES: u128 = MIB;
const ACTIVE_TRANSFERS: u128 = 4;
const UNARY_CALLS: u128 = 8;
const CONNECTIONS: u128 = 16;
const OWNERSHIP_PARTS: u128 = 262_144;
const ACTION_OUTPUTS: u128 = 4_098;
const OUTPUT_FANOUT: u128 = 4_096;
const DEPENDENCY_EDGES: u128 = 262_144;

#[derive(Default)]
pub(super) struct Targets {
    pub cpu_target: Option<Quantity>,
    pub memory_target: Option<Quantity>,
    pub pvc_capacity: Option<Quantity>,
    pub disk_overhead: Option<Quantity>,
}

type Environment<'a> = BTreeMap<&'a str, Option<&'a Value>>;

struct Owner<'a> {
    name: &'a str,
    spec: &'a Value,
    pod: &'a Value,
    resources: Option<&'a Value>,
    env: Environment<'a>,
}

fn present(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
        _ => true,
    }
}

fn string<'a>(value: &'a Value, name: &str) -> Result<&'a str, String> {
    value
        .as_str()
        .ok_or_else(|| format!("expected a scalar {name}"))
}

fn list<'a>(value: Option<&'a Value>, name: &str) -> Result<&'a [Value], String> {
    match value.filter(|value| present(value)) {
        None => Ok(&[]),
        Some(value) => value
            .as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| format!("expected a list for {name}")),
    }
}

fn env_value<'a>(env: &Environment<'a>, name: &str, default: &'a str) -> Option<&'a str> {
    match env.get(name) {
        None => Some(default),
        Some(None) => Some(""),
        Some(Some(value)) => value.as_str(),
    }
}

fn number_in_env(env: &Environment<'_>, name: &str, default: Option<&str>) -> Result<u128, String> {
    let raw = env_value(env, name, default.unwrap_or("")).unwrap_or("");
    let number = (!raw.is_empty()
        && raw.len() <= 20
        && (raw == "0" || !raw.starts_with('0'))
        && raw.bytes().all(|byte| byte.is_ascii_digit()))
    .then(|| raw.parse::<u128>().ok())
    .flatten()
    .filter(|&number| number <= MAX_QUANTITY)
    .ok_or_else(|| {
        format!("{name} must be a nonnegative decimal integer in signed 64-bit range")
    })?;
    if number == 0 && default.is_none() {
        return Err(format!("{name} must be positive"));
    }
    Ok(number)
}

fn owner_inputs(documents: &[Value]) -> Result<Owner<'_>, String> {
    let missing_owner = "expected one rendered Forge Cache StatefulSet";
    let mut owner = None;
    for document in documents.iter().filter(|document| present(document)) {
        if !document.is_object() {
            return Err("expected a document mapping".into());
        }
        if document["kind"] != "StatefulSet" {
            continue;
        }
        let metadata = &document["metadata"];
        if !metadata.is_object() {
            return Err("expected StatefulSet metadata".into());
        }
        let labels = metadata.get("labels");
        if labels.is_some_and(|labels| !labels.is_object()) {
            return Err("expected StatefulSet labels to be a mapping".into());
        }
        if labels
            .and_then(|labels| labels.get("app.kubernetes.io/name"))
            .and_then(Value::as_str)
            == Some("forge-cache")
            && owner.replace(document).is_some()
        {
            return Err(missing_owner.into());
        }
    }
    let owner = owner.ok_or(missing_owner)?;
    let spec = &owner["spec"];
    let pod = &spec["template"]["spec"];
    let single = "expected a single Forge owner at ordinal zero or its maintenance state";
    let Some([cache]) = pod["containers"].as_array().map(Vec::as_slice) else {
        return Err(single.into());
    };
    if !matches!(
        spec.get("replicas").map(Value::as_str).unwrap_or(Some("1")),
        Some("0" | "1")
    ) || spec.get("ordinals").is_some_and(|ordinals| {
        !ordinals.is_object() || ordinals.get("start").is_some_and(|start| start != "0")
    }) || present(&pod["resources"])
    {
        return Err(single.into());
    }
    if cache["name"] != "cache"
        || cache["command"] != json!(["forge-service"])
        || cache["args"] != json!(["/data", "9092"])
        || present(&cache["envFrom"])
    {
        return Err("expected the chart's direct owner entrypoint and explicit environment".into());
    }
    if cache["volumeMounts"] != json!([{"name": "data", "mountPath": "/data"}]) {
        return Err("expected the chart's data volume mounted at /data".into());
    }

    let resources = cache.get("resources");
    let guard_error =
        "expected the chart's optional store guard with the owner's resource settings";
    let init =
        list(pod.get("initContainers"), "initContainers").map_err(|_| guard_error.to_owned())?;
    match init {
        [] => (),
        [guard] if guard["name"] == "require-existing-store" => {
            let default = json!({});
            if guard.get("resources").unwrap_or(&default) != resources.unwrap_or(&default) {
                return Err(guard_error.into());
            }
        }
        _ => return Err(guard_error.into()),
    }

    let mut env = BTreeMap::new();
    for item in list(cache.get("env"), "env")? {
        let name = string(&item["name"], "environment name")?;
        if env.contains_key(name) {
            return Err(format!("duplicate environment variable {name}"));
        }
        if item.get("valueFrom").is_some() {
            return Err(format!("expected a literal environment value for {name}"));
        }
        env.insert(name, item.get("value"));
    }
    if env_value(&env, "FORGE_PREFILL_SOURCE", "0") != Some("0") {
        return Err("expected a standard serving owner with prefill enumeration disabled".into());
    }
    Ok(Owner {
        name: string(&owner["metadata"]["name"], "owner name")?,
        spec,
        pod,
        resources,
        env,
    })
}

fn claim_storage(owner: &Owner<'_>) -> Result<(String, Option<Quantity>), String> {
    let templates = list(
        owner.spec.get("volumeClaimTemplates"),
        "volumeClaimTemplates",
    )?;
    let mut data = None;
    let mut extra_data = false;
    for volume in list(owner.pod.get("volumes"), "volumes")? {
        let name = volume.get("name").ok_or("expected a volume name")?;
        if name == "data" {
            extra_data |= data.replace(volume).is_some();
        }
    }
    if !templates.is_empty() {
        let generated = "expected one generated data claim";
        let [template] = templates else {
            return Err(generated.into());
        };
        if data.is_some() || template["metadata"]["name"] != "data" {
            return Err(generated.into());
        }
        let request = &template["spec"]["resources"]["requests"]["storage"];
        let amount = Quantity::parse(string(request, "generated PVC storage request")?)?;
        return Ok((format!("data-{}-0", owner.name), Some(amount)));
    }
    if !extra_data && let Some(volume) = data {
        let claim = &volume["persistentVolumeClaim"];
        if let Some(name) = claim["claimName"].as_str().filter(|name| !name.is_empty())
            && claim
                .get("readOnly")
                .is_none_or(|read_only| read_only == "false")
        {
            return Ok((name.to_owned(), None));
        }
    }
    Err("expected one writable supplied data claim".into())
}

fn memory_terms(
    slots: u128,
    parts: u128,
    tracking: bool,
    retaining: bool,
) -> [(&'static str, u128); 8] {
    // The pair count is largest when available slots are split evenly
    // between actions and nonempty outputs. The input cap keeps the square
    // below u128::MAX even for invalid, oversized tracking configurations.
    let edges = DEPENDENCY_EDGES
        .min(slots * ACTION_OUTPUTS)
        .min(slots * OUTPUT_FANOUT)
        .min(slots * slots / 4);
    [
        ("bytestream_payloads", ACTIVE_TRANSFERS * OBJECT_BYTES),
        ("batch_payloads", UNARY_CALLS * BATCH_BYTES),
        (
            "unary_decode_messages",
            UNARY_CALLS * UNARY_CAS_DECODE_BYTES,
        ),
        (
            "connection_receive_windows",
            CONNECTIONS * CONNECTION_WINDOW_BYTES,
        ),
        ("redb_configured_cache", 16 * MIB),
        (
            "tracked_extent_fields",
            if tracking { parts * 48 } else { 0 },
        ),
        (
            "tracked_dependency_fields",
            if tracking {
                edges * 72 + edges.min(slots) * 36
            } else {
                0
            },
        ),
        ("retention_fields", if retaining { slots * 65 } else { 0 }),
    ]
}

fn rounded_amount(value: Option<&Quantity>, scale: u32) -> Option<String> {
    value.map(|value| value.ceil(scale).to_string())
}

fn resource_limit(
    resources: Option<&Value>,
    scope: &str,
    name: &str,
) -> Result<Option<Quantity>, String> {
    let Some(resources) = resources else {
        return Ok(None);
    };
    let resources = resources
        .as_object()
        .ok_or("expected resources to be a mapping")?;
    let Some(scope) = resources.get(scope) else {
        return Ok(None);
    };
    let scope = scope
        .as_object()
        .ok_or("expected resource requests and limits to be mappings")?;
    scope
        .get(name)
        .map(|value| Quantity::parse(string(value, name)?))
        .transpose()
}

fn resource_plan(
    resources: Option<&Value>,
    estimate: &Quantity,
    targets: &Targets,
    errors: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> Result<Value, String> {
    let zero = Quantity::integer(0);
    let mut report = serde_json::Map::new();
    for (name, label, unit, scale, target) in [
        ("cpu", "CPU", "cpu_millicores", 1000, &targets.cpu_target),
        (
            "memory",
            "memory",
            "memory_bytes",
            1,
            &targets.memory_target,
        ),
    ] {
        let request = resource_limit(resources, "requests", name)?;
        let limit = resource_limit(resources, "limits", name)?;
        if request
            .as_ref()
            .zip(limit.as_ref())
            .is_some_and(|(request, limit)| request > limit)
        {
            errors.push(format!("{label} request exceeds its limit"));
        }
        if request.as_ref().is_none_or(|request| *request == zero) {
            warnings.push(format!("{label} request is unset or zero in the manifest"));
        }
        if name == "memory" && limit.as_ref().is_none_or(|limit| *limit == zero) {
            warnings.push("memory limit is unset or zero in the manifest".into());
        }
        for (field, configured) in [("request", request.as_ref()), ("limit", limit.as_ref())] {
            let Some(configured) = configured else {
                continue;
            };
            if name == "memory" && configured > &zero && configured < estimate {
                warnings.push(format!(
                    "memory {field} is below the selected allocation estimate"
                ));
            }
            if target.as_ref().is_some_and(|target| configured < target) {
                warnings.push(format!("{label} {field} is below the supplied target"));
            }
        }
        report.insert(
            unit.into(),
            json!({
                "request": rounded_amount(request.as_ref(), scale),
                "limit": rounded_amount(limit.as_ref(), scale),
            }),
        );
    }
    Ok(Value::Object(report))
}

pub(super) fn plan(documents: &[Value], targets: &Targets) -> Result<Value, String> {
    let owner = owner_inputs(documents)?;
    let quota = number_in_env(&owner.env, "FORGE_MAX_BYTES", None)?;
    let min_free = number_in_env(&owner.env, "FORGE_MIN_FREE_BYTES", Some("0"))?;
    if !min_free.is_multiple_of(MIB) {
        return Err(
            "FORGE_MIN_FREE_BYTES must be expressed in whole MiB for a rendered Helm owner".into(),
        );
    }
    let objects = number_in_env(&owner.env, "FORGE_MAX_OBJECTS", None)?;
    let parts = number_in_env(&owner.env, "FORGE_MAX_PARTS", None)?;
    let retention = env_value(&owner.env, "FORGE_RETENTION", "off").unwrap_or("");
    let track = env_value(&owner.env, "FORGE_TRACK_OWNERS", "0").unwrap_or("");
    if !matches!(retention, "off" | "fifo" | "second-chance") || !matches!(track, "0" | "1") {
        return Err("invalid retention policy or ownership tracking flag".into());
    }
    let retaining = retention != "off";
    let tracking = retaining || track == "1";
    let (mut errors, mut warnings) = (Vec::new(), Vec::new());
    if track == "1" && !owner.env.contains_key("FORGE_INVENTORY_PORT") {
        errors.push("ownership inspection requires an inventory listener".into());
    }
    if tracking && parts > OWNERSHIP_PARTS {
        errors.push(format!(
            "ownership tracking and retention require a part quota of at most {OWNERSHIP_PARTS}"
        ));
    }

    let slots = objects.min(parts);
    let terms = memory_terms(slots, parts, tracking, retaining);
    let estimate = terms.iter().map(|(_, bytes)| bytes).sum::<u128>();
    let memory_estimate = terms
        .into_iter()
        .chain([("total_selected", estimate)])
        .map(|(name, value)| (name.to_owned(), Value::String(value.to_string())))
        .collect::<serde_json::Map<_, _>>();
    let resources = resource_plan(
        owner.resources,
        &Quantity::integer(estimate),
        targets,
        &mut errors,
        &mut warnings,
    )?;

    let (claim, requested) = claim_storage(&owner)?;
    let capacity = targets.pvc_capacity.as_ref();
    let quota_amount = Quantity::integer(quota);
    let min_free_amount = Quantity::integer(min_free);
    for (kind, candidate) in [
        ("generated PVC request", requested.as_ref()),
        ("supplied PVC capacity", capacity),
    ] {
        if candidate.is_some_and(|value| value <= &quota_amount) {
            errors.push(format!(
                "{kind} must exceed the configured cache byte quota"
            ));
        }
    }
    for (kind, candidate) in [
        ("generated PVC request", requested.as_ref()),
        ("supplied PVC capacity", capacity),
    ] {
        if min_free > 0 && candidate.is_some_and(|value| value <= &min_free_amount) {
            errors.push(format!("runtime free-space brake must be below the {kind}"));
        }
    }

    // Live action payloads already count against quota. Estimate only fixed
    // index fields and use exact comparisons before rounding the report.
    let index_fields = 72 * slots + (32 + 44) * parts;
    let selected = capacity.or(requested.as_ref());
    match selected {
        None => {
            warnings.push("supplied claim capacity is unknown. Supply its verified capacity for a headroom check".into());
            if min_free > 0 {
                warnings.push("cannot check the runtime free-space brake against an unverified claim capacity".into());
            }
        }
        Some(value) if value > &quota_amount => {
            if value < &Quantity::integer(quota + index_fields) {
                warnings.push("PVC headroom is below the live index field estimate".into());
            }
            if targets
                .disk_overhead
                .as_ref()
                .is_some_and(|overhead| value < &overhead.plus(quota))
            {
                warnings.push("PVC headroom is below the supplied overhead allowance".into());
            }
            if value <= &Quantity::integer(quota + min_free) && &min_free_amount < value {
                warnings.push(
                    "runtime free-space brake can stop writes before the logical quota".into(),
                );
            }
        }
        Some(_) => (),
    }
    // Subtracting an integer commutes with ceiling, including below quota.
    let headroom = selected.map(|value| (value.ceil(1) as i128 - quota as i128).to_string());

    Ok(json!({
        "owner": owner.name,
        "resources": resources,
        "limits": {
            "cache_bytes": quota.to_string(),
            "minimum_free_bytes": min_free.to_string(),
            "objects": objects.to_string(),
            "parts": parts.to_string(),
            "retention": retention,
            "tracks_owners": tracking,
            "ownership_part_limit": tracking.then_some(OWNERSHIP_PARTS as u64),
            "active_bytestream_transfers": ACTIVE_TRANSFERS as u64,
            "queued_bytestream_transfers": 16,
            "admitted_unary_calls": UNARY_CALLS as u64,
            "admitted_bytestream_reads": 8,
            "storage_calls": 8,
            "grpc_connections": CONNECTIONS as u64,
            "grpc_streams_per_connection": 8,
            "tokio_worker_threads": 2,
            "batch_items": 4096,
            "object_bytes": OBJECT_BYTES.to_string(),
            "batch_bytes": BATCH_BYTES.to_string(),
            "action_result_bytes": MIB.to_string(),
            "grpc_connection_receive_window_bytes": CONNECTION_WINDOW_BYTES.to_string(),
            "grpc_stream_receive_window_bytes": (128_u128 << 10).to_string(),
        },
        "memory_estimate_bytes": memory_estimate,
        "pvc": {
            "claim": claim,
            "requested_bytes": rounded_amount(requested.as_ref(), 1),
            "capacity_bytes": rounded_amount(capacity, 1),
            "headroom_bytes": headroom,
            "live_index_fields_bytes": index_fields.to_string(),
            "overhead_allowance_bytes": rounded_amount(targets.disk_overhead.as_ref(), 1),
        },
        "targets": {
            "cpu_millicores": rounded_amount(targets.cpu_target.as_ref(), 1000),
            "memory_bytes": rounded_amount(targets.memory_target.as_ref(), 1),
        },
        "errors": errors,
        "warnings": warnings,
    }))
}
