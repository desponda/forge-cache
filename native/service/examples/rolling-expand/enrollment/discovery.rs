//! Project bounded, already authenticated Kubernetes response bodies into the
//! private enrollment executor. API collection and route proof stay outside.
#[path = "strict_json.rs"]
mod strict_json;

use super::core::{Digest, Error, Id, MAX, Mapping, Owner, Pod, Snapshot};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

type Result<T> = std::result::Result<T, Error>;
const BODY_LIMIT: usize = 8 << 20;
const DEPLOYMENT_LIMIT: usize = 512 << 10;
const EXCLUSIONS_LIMIT: usize = 4096;
type Labels = BTreeMap<String, String>;

/// One group of responses from the provider's serialized acquisition window.
/// The provider verifies exact request scope and complete unpaginated lists.
#[derive(Clone, Copy)]
pub struct Capture<'a> {
    pub deployment: &'a [u8],
    pub replica_sets: &'a [u8],
    pub pods: &'a [u8],
}

#[derive(Clone, Copy)]
pub struct Binding<'a> {
    pub pod_name: &'a str,
    pub owner: Owner,
    pub disk: Id,
    pub volume: &'a str,
    pub store_path: &'a str,
    /// The guard verifies the source, freshness and live route scope of each
    /// proof before supplying its Owner. Equality here is only a cross-check.
    pub witnesses: [Owner; 3],
}

/// Supplied by the authenticated provider, never inferred from a response.
pub struct ScaleIntent<'a> {
    pub namespace: &'a str,
    pub deployment: &'a str,
    pub deployment_uid: Id,
    pub selector: &'a Labels,
    pub generation: u64,
    pub desired: usize,
}

/// Paths are canonical absolute paths in the selected container.
pub struct StoreMount<'a> {
    pub container: &'a str,
    pub volume: &'a str,
    pub mount_path: &'a str,
    pub store_path: &'a str,
}

pub struct Trust<'a> {
    pub mapping: &'a Mapping,
    pub intent: ScaleIntent<'a>,
    pub store: StoreMount<'a>,
    /// Existing provider's durable sequence and its already consumed floor.
    pub sequence: u64,
    pub observation_floor: u64,
    pub bindings: &'a [Binding<'a>],
    pub actions: &'a [(u16, Digest)],
    pub reserved_aliases: &'a [u16],
    pub retired_pins: &'a [Digest],
}

fn check(condition: bool, error: Error) -> Result<()> {
    if condition { Ok(()) } else { Err(error) }
}

fn object(value: &Value) -> Result<&Map<String, Value>> {
    value.as_object().ok_or(Error::Invalid)
}

fn array(value: &Value) -> Result<&[Value]> {
    value.as_array().map(Vec::as_slice).ok_or(Error::Invalid)
}

fn valid_token(text: &str, max: usize, special: &[u8]) -> bool {
    (1..=max).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || special.contains(&b))
}

fn valid_name(text: &str) -> bool {
    valid_token(text, 253, b".-")
        && !text.bytes().any(|b| b.is_ascii_uppercase())
        && text
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && text
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
}

fn name(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|s| valid_name(s))
        .ok_or(Error::Invalid)
}

fn version(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|s| valid_token(s, 128, b"_.:-"))
        .ok_or(Error::Invalid)
}

fn uid(value: &Value) -> Result<Id> {
    let text = value.as_str().ok_or(Error::Invalid)?;
    check(text.len() == 36, Error::Invalid)?;
    let mut result = [0; 16];
    let mut n = 0;
    for (i, b) in text.bytes().enumerate() {
        if matches!(i, 8 | 13 | 18 | 23) {
            check(b == b'-', Error::Invalid)?;
        } else {
            let digit = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                _ => return Err(Error::Invalid),
            };
            result[n / 2] = result[n / 2] * 16 + digit;
            n += 1;
        }
    }
    check(result != [0; 16], Error::Invalid)?;
    Ok(result)
}

fn count(value: &Value) -> Result<usize> {
    value
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n <= 2 * MAX)
        .ok_or(Error::Invalid)
}

fn optional_count(parent: &Value, key: &str) -> Result<usize> {
    parent.get(key).map_or(Ok(0), count)
}

fn read(bytes: &[u8], limit: usize) -> Result<Value> {
    check(!bytes.is_empty() && bytes.len() <= limit, Error::Capacity)?;
    strict_json::parse(bytes).map_err(|_| Error::Invalid)
}

fn meta<'a>(
    row: &'a Value,
    api: &str,
    kind: &str,
    namespace: &str,
    typed_item: bool,
) -> Result<&'a Value> {
    let m = &row["metadata"];
    for (key, expected) in [("apiVersion", api), ("kind", kind)] {
        // Typed list items may inherit either field. Explicit null or a
        // contradictory value never inherits the list type.
        check(
            row.get(key)
                .map_or(typed_item, |v| v.as_str() == Some(expected)),
            Error::Invalid,
        )?;
    }
    check(m["namespace"] == namespace, Error::Unsafe)?;
    check(
        m["deletionTimestamp"].is_null() && m["deletionGracePeriodSeconds"].is_null(),
        Error::Terminating,
    )?;
    name(&m["name"])?;
    uid(&m["uid"])?;
    version(&m["resourceVersion"])?;
    Ok(m)
}

fn list<'a>(row: &'a Value, api: &str, kind: &str) -> Result<&'a [Value]> {
    check(
        row["kind"] == kind && row["apiVersion"] == api,
        Error::Invalid,
    )?;
    let m = &row["metadata"];
    version(&m["resourceVersion"])?;
    check(
        m.get("continue").is_none_or(|v| v.as_str() == Some(""))
            && optional_count(m, "remainingItemCount")? == 0,
        Error::Stale,
    )?;
    let rows = array(&row["items"])?;
    check(rows.len() <= MAX, Error::Capacity)?;
    Ok(rows)
}

fn owns(m: &Value, kind: &str, parent: &str, parent_uid: Id) -> Result<()> {
    let refs = array(&m["ownerReferences"])?;
    check(refs.len() <= 16, Error::Capacity)?;
    let mut controllers = refs.iter().filter(|r| r["controller"] == true);
    let r = controllers.next().ok_or(Error::Unsafe)?;
    check(
        controllers.next().is_none()
            && r["kind"] == kind
            && r["apiVersion"] == "apps/v1"
            && name(&r["name"])? == parent
            && uid(&r["uid"])? == parent_uid,
        Error::Unsafe,
    )
}

fn has_labels<'a>(value: &'a Value, expected: &Labels) -> Result<&'a Map<String, Value>> {
    let labels = object(value)?;
    check(
        expected
            .iter()
            .all(|(k, v)| labels.get(k).and_then(Value::as_str) == Some(v.as_str())),
        Error::Unsafe,
    )?;
    Ok(labels)
}

fn selector(spec: &Value, labels: &Labels, hash: Option<&str>) -> Result<()> {
    let sel = &spec["selector"];
    let actual = has_labels(&sel["matchLabels"], labels)?;
    check(
        object(sel)?
            .keys()
            .all(|k| matches!(k.as_str(), "matchLabels" | "matchExpressions"))
            && actual.len() == labels.len() + usize::from(hash.is_some())
            && hash
                .is_none_or(|h| actual.get("pod-template-hash").and_then(Value::as_str) == Some(h))
            && sel
                .get("matchExpressions")
                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty)),
        Error::Unsafe,
    )
}

fn normalized_path(path: &str) -> bool {
    path == "/"
        || (path.len() <= 4096
            && path.strip_prefix('/').is_some_and(|tail| {
                tail.split('/')
                    .all(|part| !matches!(part, "." | "..") && valid_token(part, 255, b"_.-"))
            }))
}

fn covers(parent: &str, child: &str) -> bool {
    parent == child
        || parent == "/"
        || child
            .strip_prefix(parent)
            .is_some_and(|tail| tail.starts_with('/'))
}

fn emptydisk<'a>(spec: &'a Value, store: &StoreMount<'_>) -> Result<Option<&'a str>> {
    let volumes = array(&spec["volumes"])?;
    check(volumes.len() <= 64, Error::Capacity)?;
    let mut names = BTreeSet::new();
    let mut disk = None;
    for v in volumes {
        let fields = object(v)?;
        let n = name(&v["name"])?;
        check(names.insert(n), Error::Duplicate)?;
        check(
            ["persistentVolumeClaim", "ephemeral", "hostPath"]
                .iter()
                .all(|k| !fields.contains_key(*k)),
            Error::Unsafe,
        )?;
        if n == store.volume {
            check(fields.len() == 2, Error::Unsafe)?;
            let local = object(&v["emptyDir"])?;
            check(
                local
                    .keys()
                    .all(|k| matches!(k.as_str(), "medium" | "sizeLimit"))
                    && local.get("medium").is_none_or(|v| v.as_str() == Some(""))
                    && local
                        .get("sizeLimit")
                        .is_none_or(|v| v.as_str().is_some_and(|s| valid_token(s, 64, b".+-"))),
                Error::Unsafe,
            )?;
            disk = Some(local.get("sizeLimit").and_then(Value::as_str));
        }
    }
    let disk = disk.ok_or(Error::Unsafe)?;
    let containers = array(&spec["containers"])?;
    check(containers.len() <= 64, Error::Capacity)?;
    let mut names = BTreeSet::new();
    let mut selected = None;
    for container in containers {
        let n = name(&container["name"])?;
        check(names.insert(n), Error::Duplicate)?;
        if n == store.container {
            selected = Some(container);
        }
    }
    let container = selected.ok_or(Error::Unsafe)?;
    check(
        container
            .get("volumeDevices")
            .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty)),
        Error::Unsafe,
    )?;
    let mounts = array(&container["volumeMounts"])?;
    check(mounts.len() <= 64, Error::Capacity)?;
    let mut mount_paths = BTreeSet::new();
    let mut found = false;
    for m in mounts {
        let n = name(&m["name"])?;
        let path = m["mountPath"]
            .as_str()
            .filter(|path| normalized_path(path))
            .ok_or(Error::Unsafe)?;
        check(mount_paths.insert(path), Error::Duplicate)?;
        if path == store.mount_path {
            check(
                n == store.volume
                    && m.get("readOnly").is_none_or(|v| v == false)
                    && [
                        "subPath",
                        "subPathExpr",
                        "mountPropagation",
                        "recursiveReadOnly",
                    ]
                    .iter()
                    .all(|k| m.get(*k).is_none()),
                Error::Unsafe,
            )?;
            found = true;
        } else {
            check(
                n != store.volume
                    && !covers(path, store.store_path)
                    && !covers(store.store_path, path),
                Error::Unsafe,
            )?;
        }
    }
    check(found, Error::Unsafe)?;
    Ok(disk)
}

fn equal_template(rs: &Value, dep: &Value, hash: &str) -> Result<()> {
    let r = object(rs)?;
    let d = object(dep)?;
    let rm = object(&rs["metadata"])?;
    let dm = object(&dep["metadata"])?;
    let rl = object(&rs["metadata"]["labels"])?;
    let dl = object(&dep["metadata"]["labels"])?;
    check(
        r.len() == d.len()
            && d.iter()
                .all(|(k, v)| k == "metadata" || r.get(k) == Some(v))
            && rm.len() == dm.len()
            && dm
                .iter()
                .all(|(k, v)| k == "labels" || rm.get(k) == Some(v))
            && rl.len() == dl.len() + 1
            && rl.get("pod-template-hash").and_then(Value::as_str) == Some(hash)
            && dl.iter().all(|(k, v)| rl.get(k) == Some(v)),
        Error::Unsafe,
    )
}

#[derive(Debug, PartialEq, Eq)]
struct PodView {
    name: String,
    node: Option<String>,
    running: bool,
    ready: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct View {
    sets: BTreeMap<Id, String>,
    replica_generation: u64,
    template: Value,
    pods: BTreeMap<Id, PodView>,
}

fn check_termination(status: &Value) -> Result<()> {
    check(
        optional_count(status, "terminatingReplicas")? == 0,
        Error::Terminating,
    )
}

fn project(c: Capture<'_>, t: &Trust<'_>) -> Result<View> {
    let intent = &t.intent;
    let dep = read(c.deployment, DEPLOYMENT_LIMIT)?;
    let dm = meta(&dep, "apps/v1", "Deployment", intent.namespace, false)?;
    let scope = t.mapping.scope;
    check(
        name(&dm["name"])? == intent.deployment && uid(&dm["uid"])? == scope.deployment,
        Error::Stale,
    )?;
    let spec = &dep["spec"];
    let status = &dep["status"];
    check(
        dm["generation"].as_u64() == Some(intent.generation)
            && status["observedGeneration"].as_u64() == Some(intent.generation)
            && count(&spec["replicas"])? == intent.desired
            && spec.get("paused").is_none_or(|v| v == false),
        Error::Stale,
    )?;
    check_termination(status)?;
    let seen = optional_count(status, "replicas")?;
    let ready = optional_count(status, "readyReplicas")?;
    check(seen <= intent.desired, Error::Surge)?;
    check(
        ready <= seen && optional_count(status, "availableReplicas")? <= ready,
        Error::Stale,
    )?;
    selector(spec, intent.selector, None)?;
    let template = &spec["template"];
    let labels = has_labels(&template["metadata"]["labels"], intent.selector)?;
    check(!labels.contains_key("pod-template-hash"), Error::Unsafe)?;
    let disk = emptydisk(&template["spec"], &t.store)?;
    let sets = read(c.replica_sets, BODY_LIMIT)?;
    let rs_list = list(&sets, "apps/v1", "ReplicaSetList")?;
    let mut rs_names = BTreeSet::new();
    let mut rs_rows = BTreeMap::new();
    let mut live = None;
    for rs in rs_list {
        let m = meta(rs, "apps/v1", "ReplicaSet", intent.namespace, true)?;
        let id = uid(&m["uid"])?;
        let n = name(&m["name"])?;
        check(id != scope.deployment, Error::Unsafe)?;
        check(
            rs_names.insert(n) && rs_rows.insert(id, n.to_owned()).is_none(),
            Error::Duplicate,
        )?;
        owns(m, "Deployment", intent.deployment, scope.deployment)?;
        let labels = has_labels(&m["labels"], intent.selector)?;
        check_termination(&rs["status"])?;
        let wanted = count(&rs["spec"]["replicas"])?;
        let observed = optional_count(&rs["status"], "replicas")?;
        if wanted == 0 {
            check(
                observed == 0
                    && optional_count(&rs["status"], "readyReplicas")? == 0
                    && id != scope.replica_set,
                Error::Surge,
            )?;
            continue;
        }
        check(id == scope.replica_set && live.is_none(), Error::Surge)?;
        check(wanted <= intent.desired, Error::Surge)?;
        check(wanted == intent.desired, Error::Stale)?;
        let generation = m["generation"]
            .as_u64()
            .filter(|g| *g > 0 && *g <= i64::MAX as u64)
            .ok_or(Error::Invalid)?;
        check(observed <= intent.desired, Error::Surge)?;
        check(
            rs["status"]["observedGeneration"].as_u64() == Some(generation)
                && observed == seen
                && optional_count(&rs["status"], "readyReplicas")? == ready,
            Error::Stale,
        )?;
        let hash = labels
            .get("pod-template-hash")
            .and_then(Value::as_str)
            .filter(|h| valid_token(h, 63, b"-"))
            .ok_or(Error::Invalid)?;
        selector(&rs["spec"], intent.selector, Some(hash))?;
        equal_template(&rs["spec"]["template"], template, hash)?;
        live = Some((n.to_owned(), hash.to_owned(), generation));
    }
    let (rs_name, hash, replica_generation) = live.ok_or(Error::Stale)?;
    drop(sets);

    let pods = read(c.pods, BODY_LIMIT)?;
    let pod_list = list(&pods, "v1", "PodList")?;
    check(pod_list.len() <= intent.desired, Error::Surge)?;
    let mut pod_rows = BTreeMap::new();
    let mut pod_names = BTreeSet::new();
    let mut ready_count = 0;
    for pod in pod_list {
        let m = meta(pod, "v1", "Pod", intent.namespace, true)?;
        let id = uid(&m["uid"])?;
        let n = name(&m["name"])?;
        check(
            id != scope.deployment && !rs_rows.contains_key(&id),
            Error::Unsafe,
        )?;
        let labels = has_labels(&m["labels"], intent.selector)?;
        check(
            labels.get("pod-template-hash").and_then(Value::as_str) == Some(hash.as_str()),
            Error::Unsafe,
        )?;
        owns(m, "ReplicaSet", &rs_name, scope.replica_set)?;
        check(emptydisk(&pod["spec"], &t.store)? == disk, Error::Unsafe)?;
        let status = &pod["status"];
        let conditions = status.get("conditions").map_or(Ok(&[][..]), array)?;
        check(conditions.len() <= 64, Error::Capacity)?;
        let mut conditions = conditions.iter().filter(|c| c["type"] == "Ready");
        let is_ready = conditions.next().map(|c| c["status"].as_str());
        check(conditions.next().is_none(), Error::Duplicate)?;
        check(
            is_ready.is_none_or(|v| matches!(v, Some("True" | "False" | "Unknown"))),
            Error::Invalid,
        )?;
        let running = match status["phase"].as_str() {
            Some("Running") => true,
            None if status.get("phase").is_none() => false,
            Some("Pending") => false,
            _ => return Err(Error::Unsafe),
        };
        let ready = running && is_ready == Some(Some("True"));
        let node = pod["spec"].get("nodeName").map(name).transpose()?;
        if ready {
            check(node.is_some(), Error::Unsafe)?;
            ready_count += 1;
        }
        check(
            pod_names.insert(n)
                && pod_rows
                    .insert(
                        id,
                        PodView {
                            name: n.into(),
                            node: node.map(str::to_owned),
                            running,
                            ready,
                        },
                    )
                    .is_none(),
            Error::Duplicate,
        )?;
    }
    check(pod_list.len() == seen && ready == ready_count, Error::Stale)?;
    Ok(View {
        sets: rs_rows,
        replica_generation,
        template: template.clone(),
        pods: pod_rows,
    })
}

fn candidate(snapshot: &mut Snapshot, view: View, t: &Trust<'_>) -> Result<()> {
    let mut by_uid = BTreeMap::new();
    let mut disks = BTreeSet::new();
    let mut aliases = BTreeSet::new();
    let mut pins = BTreeSet::new();
    for &alias in t.reserved_aliases {
        check(alias != 0 && aliases.insert(alias), Error::Duplicate)?;
    }
    for &pin in t.retired_pins {
        check(pin != [0; 32] && pins.insert(pin), Error::Duplicate)?;
    }
    for &(alias, pin) in t.actions {
        check(
            alias != 0 && pin != [0; 32] && aliases.insert(alias) && pins.insert(pin),
            Error::Duplicate,
        )?;
    }
    for b in t.bindings {
        let o = b.owner;
        check(
            o.uid != [0; 16]
                && o.pin != [0; 32]
                && o.alias != 0
                && b.disk != [0; 16]
                && valid_name(b.pod_name)
                && b.volume == t.store.volume
                && b.store_path == t.store.store_path,
            Error::Unsafe,
        )?;
        check(
            o.uid != t.mapping.scope.deployment && o.uid != t.mapping.scope.replica_set,
            Error::Unsafe,
        )?;
        check(b.witnesses == [o; 3], Error::RouteMismatch)?;
        check(
            by_uid.insert(o.uid, b).is_none()
                && disks.insert(b.disk)
                && aliases.insert(o.alias)
                && pins.insert(o.pin),
            Error::Duplicate,
        )?;
        check(
            view.pods
                .get(&o.uid)
                .is_some_and(|pod| pod.name == b.pod_name),
            Error::Unsafe,
        )?;
    }
    let mut prefix = BTreeSet::new();
    let mut ordered = Vec::with_capacity(view.pods.len());
    for o in &t.mapping.enrolled {
        check(prefix.insert(o.uid), Error::Unsafe)?;
        let b = by_uid.get(&o.uid).ok_or(Error::Unsafe)?;
        check(
            b.owner == *o && view.pods.get(&o.uid).is_some_and(|pod| pod.ready),
            Error::Unsafe,
        )?;
        ordered.push(Pod::Verified {
            owner: *o,
            witnesses: b.witnesses,
        });
    }
    for (id, pod) in view.pods {
        if prefix.contains(&id) {
            continue;
        }
        ordered.push(match by_uid.get(&id).filter(|_| pod.ready) {
            Some(b) => Pod::Verified {
                owner: b.owner,
                witnesses: b.witnesses,
            },
            None => Pod::Pending(id),
        });
    }
    snapshot.pods = ordered;
    Ok(())
}

/// Project observations supplied under fixture custody. This establishes
/// eligibility from the API shape and cross-checks separately supplied bindings.
/// The executor retains active-root authority and exact journal recovery checks.
pub(crate) fn project_observation(
    first: Capture<'_>,
    second: Capture<'_>,
    t: &Trust<'_>,
) -> Result<Snapshot> {
    let intent = &t.intent;
    let store = &t.store;
    let enrolled = t.mapping.enrolled.len();
    check(
        (1..=MAX).contains(&enrolled)
            && intent.desired <= MAX
            && t.bindings.len() <= intent.desired
            && (2..=8).contains(&t.actions.len())
            && t.reserved_aliases.len() <= EXCLUSIONS_LIMIT
            && t.retired_pins.len() <= EXCLUSIONS_LIMIT,
        Error::Capacity,
    )?;
    check(
        intent.deployment_uid == t.mapping.scope.deployment && intent.desired >= enrolled,
        Error::Unsafe,
    )?;
    check(
        t.sequence > t.observation_floor.max(t.mapping.observation)
            && (1..=i64::MAX as u64).contains(&intent.generation),
        Error::Stale,
    )?;
    check(
        [
            intent.namespace,
            intent.deployment,
            store.container,
            store.volume,
        ]
        .into_iter()
        .all(valid_name)
            && store.mount_path != "/"
            && normalized_path(store.mount_path)
            && normalized_path(store.store_path)
            && covers(store.mount_path, store.store_path)
            && (1..=8).contains(&intent.selector.len())
            && !intent.selector.contains_key("pod-template-hash")
            && intent
                .selector
                .iter()
                .all(|(k, v)| valid_token(k, 128, b"/_.-") && valid_token(v, 63, b"_.-")),
        Error::Invalid,
    )?;

    let first = project(first, t)?;
    let second = project(second, t)?;
    check(first == second, Error::Stale)?;
    let mut snapshot = Snapshot {
        scope: t.mapping.scope,
        sequence: t.sequence,
        desired: intent.desired,
        pods: Vec::new(),
        actions: t.actions.to_vec(),
    };
    candidate(&mut snapshot, second, t)?;
    Ok(snapshot)
}

#[cfg(test)]
#[path = "discovery_tests.rs"]
mod tests;
