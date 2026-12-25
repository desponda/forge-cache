//! Offline evidence validator for the K3s lab on one physical host.
//! See `guest-k3s --help` for the JSON inputs and stable text outputs.

use serde_json::Value;
use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs::File,
    io::{self, Read, Write},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

mod json;
mod traffic;
mod verdict;

const MAX_JSON: usize = 1 << 20;
const BLOB_BYTES: u64 = 128 << 10;
const REPAIR_CAPACITY: u64 = 65_536;
const PORTS: [u64; 3] = [19101, 19102, 19103];
const ASSIGNMENTS: [(&str, &str); 4] = [
    ("forge-router-0", "forge-node1"),
    ("forge-owner1-0", "forge-node2"),
    ("forge-owner2-0", "forge-node3"),
    ("forge-owner3-0", "forge-node4"),
];

const HELP: &str = "guest-k3s nodes                         Read the JSON from get nodes on stdin.
guest-k3s placement                     Read the four Forge pods as a JSON list on stdin.
guest-k3s mount POD                     Read one pod JSON on stdin. Print POD_UID CLAIM.
guest-k3s volume CLAIM PVC_JSON PV_JSON Read two JSON files. Print CLAIM PVC_UID PV_NAME PV_UID.
guest-k3s health full|one_unavailable [GENERATION]
                                        Read guest-health JSON on stdin. Print its generation.
guest-k3s debt GENERATION COUNT         Read repair-status JSON on stdin.
guest-k3s load MODE PORT FIRST COUNT    Check a seed, verify or verify-owner receipt on stdin.
guest-k3s traffic MODE FIRST FENCE      Check pod traffic JSONL on stdin. Print the witness
                                        index or final CSV for mode witness or final.
guest-k3s chart-reopen BEFORE AFTER     Check the two retained chart object snapshots.
guest-k3s verdict distributed           Require the direct rejoined-owner workload witness.
guest-k3s verdict distributed-routed    Check an older four-guest console for routed evidence.
guest-k3s verdict chart                 Read the chart console log with inline snapshots.

Checks use the default namespace and the four pinned lab guests. A successful
nodes, placement, debt, load or chart-reopen check is silent. Each JSON input
is limited to 1 MiB and rejects duplicate fields.
";

fn check(condition: bool, message: impl std::fmt::Display) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_string().into())
    }
}

fn text<'a>(value: &'a Value, path: &str) -> Result<&'a str> {
    value
        .pointer(path)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("expected string at {path}").into())
}

fn number(value: &Value, path: &str) -> Result<u64> {
    value
        .pointer(path)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("expected unsigned integer at {path}").into())
}

fn array<'a>(value: &'a Value, path: &str) -> Result<&'a [Value]> {
    value
        .pointer(path)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| format!("expected array at {path}").into())
}

fn api_kind(value: &Value, kinds: &[&str]) -> Result<()> {
    check(
        text(value, "/apiVersion")? == "v1",
        "expected Kubernetes API v1",
    )?;
    let actual = text(value, "/kind")?;
    check(
        kinds.contains(&actual),
        format_args!("unexpected Kubernetes kind {actual}"),
    )
}

fn item_kind(value: &Value, kind: &str) -> Result<()> {
    // Typed Kubernetes lists can omit TypeMeta on their individual objects.
    if value.get("kind").is_some() {
        check(
            text(value, "/kind")? == kind,
            format_args!("expected {kind} item"),
        )?;
    }
    if value.get("apiVersion").is_some() {
        check(
            text(value, "/apiVersion")? == "v1",
            "expected Kubernetes API v1 item",
        )?;
    }
    Ok(())
}

fn live(value: &Value, kind: &str) -> Result<()> {
    check(
        value
            .pointer("/metadata/deletionTimestamp")
            .is_none_or(Value::is_null),
        format_args!("{kind} has a deletion timestamp"),
    )
}

fn token<'a>(value: &'a str, name: &str) -> Result<&'a str> {
    // Identity fields are printed for a shell to split on whitespace.
    check(
        !value.is_empty()
            && value.len() <= 253
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b".-_".contains(&byte)),
        format_args!("invalid {name}"),
    )?;
    Ok(value)
}

fn default_namespace(value: &Value) -> Result<()> {
    check(
        text(value, "/metadata/namespace")? == "default",
        "expected namespace default",
    )
}

fn nodes(report: &Value) -> Result<()> {
    api_kind(report, &["List", "NodeList"])?;
    let items = array(report, "/items")?;
    check(
        items.len() == ASSIGNMENTS.len(),
        "expected exactly four nodes",
    )?;
    let mut seen = BTreeSet::new();
    for node in items {
        item_kind(node, "Node")?;
        live(node, "node")?;
        let name = text(node, "/metadata/name")?;
        check(
            ASSIGNMENTS.iter().any(|&(_, expected)| expected == name) && seen.insert(name),
            format_args!("unexpected or duplicate node {name}"),
        )?;
        check(
            text(node, "/status/nodeInfo/operatingSystem")? == "linux",
            format_args!("node {name} is not Linux"),
        )?;
        if let Some(label) = node.pointer("/metadata/labels/kubernetes.io~1os") {
            check(
                label.as_str() == Some("linux"),
                format_args!("node {name} has a non-Linux OS label"),
            )?;
        }
        let mut ready = array(node, "/status/conditions")?
            .iter()
            .filter(|condition| condition["type"] == "Ready");
        check(
            ready
                .next()
                .is_some_and(|condition| condition["status"] == "True")
                && ready.next().is_none(),
            format_args!("node {name} requires one Ready=True condition"),
        )?;
    }
    Ok(())
}

fn placement(report: &Value) -> Result<()> {
    api_kind(report, &["List", "PodList"])?;
    let pods = array(report, "/items")?;
    check(
        pods.len() == ASSIGNMENTS.len(),
        "expected exactly four Forge pods",
    )?;
    let mut seen = BTreeSet::new();
    let mut identities = BTreeSet::new();
    for pod in pods {
        item_kind(pod, "Pod")?;
        live(pod, "pod")?;
        default_namespace(pod)?;
        let name = text(pod, "/metadata/name")?;
        check(seen.insert(name), format_args!("duplicate pod {name}"))?;
        let &(_, node) = ASSIGNMENTS
            .iter()
            .find(|&&(expected, _)| name == expected)
            .ok_or_else(|| format!("unexpected pod {name}"))?;
        let uid = token(text(pod, "/metadata/uid")?, "pod UID")?;
        check(identities.insert(uid), "duplicate pod UID")?;
        check(
            text(pod, "/spec/nodeName")? == node
                && text(pod, "/spec/nodeSelector/kubernetes.io~1hostname")? == node,
            format_args!("{name} is not assigned and pinned to {node}"),
        )?;
        check(
            text(pod, "/status/phase")? == "Running",
            format_args!("{name} is not Running"),
        )?;
    }
    Ok(())
}

fn writable(value: &Value) -> bool {
    value
        .get("readOnly")
        .is_none_or(|flag| flag.as_bool() == Some(false))
}

fn mount<'a>(pod: &'a Value, name: &str) -> Result<(&'a str, &'a str)> {
    check(
        ASSIGNMENTS.iter().any(|&(expected, _)| name == expected),
        "unexpected mounted pod",
    )?;
    mounted_claim(pod, name)
}

fn mounted_claim<'a>(pod: &'a Value, name: &str) -> Result<(&'a str, &'a str)> {
    api_kind(pod, &["Pod"])?;
    live(pod, "pod")?;
    default_namespace(pod)?;
    check(
        text(pod, "/metadata/name")? == name,
        "unexpected mounted pod",
    )?;
    let uid = token(text(pod, "/metadata/uid")?, "pod UID")?;
    let [container] = array(pod, "/spec/containers")? else {
        return Err("expected one container for the Forge pod".into());
    };
    let mut mounts = array(container, "/volumeMounts")?
        .iter()
        .filter(|mount| mount["mountPath"] == "/data");
    let data = mounts.next().ok_or("missing /data mount")?;
    check(
        mounts.next().is_none() && writable(data),
        "expected one writable /data mount",
    )?;
    let mounted = token(text(data, "/name")?, "volume name")?;
    let mut volumes = array(pod, "/spec/volumes")?
        .iter()
        .filter(|volume| volume["name"] == mounted);
    let volume = volumes.next().ok_or("missing /data volume")?;
    check(
        volumes.next().is_none() && writable(&volume["persistentVolumeClaim"]),
        "expected one writable /data PVC volume",
    )?;
    let claim = token(
        text(volume, "/persistentVolumeClaim/claimName")?,
        "claim name",
    )?;
    Ok((uid, claim))
}

fn volume<'a>(claim: &'a str, pvc: &'a Value, pv: &'a Value) -> Result<[&'a str; 4]> {
    api_kind(pvc, &["PersistentVolumeClaim"])?;
    api_kind(pv, &["PersistentVolume"])?;
    live(pvc, "PVC")?;
    live(pv, "PV")?;
    default_namespace(pvc)?;
    token(claim, "claim name")?;
    check(text(pvc, "/metadata/name")? == claim, "unexpected PVC name")?;
    check(
        text(pvc, "/status/phase")? == "Bound" && text(pv, "/status/phase")? == "Bound",
        "expected Bound PVC and PV",
    )?;
    let pvc_uid = token(text(pvc, "/metadata/uid")?, "PVC UID")?;
    let pv_name = token(text(pv, "/metadata/name")?, "PV name")?;
    let pv_uid = token(text(pv, "/metadata/uid")?, "PV UID")?;
    check(
        text(pvc, "/spec/volumeName")? == pv_name,
        "PVC points to a different PV",
    )?;
    let claim_ref = pv.pointer("/spec/claimRef").ok_or("missing PV claimRef")?;
    item_kind(claim_ref, "PersistentVolumeClaim")?;
    check(
        text(claim_ref, "/namespace")? == "default"
            && text(claim_ref, "/name")? == claim
            && text(claim_ref, "/uid")? == pvc_uid,
        "PV points to a different PVC identity",
    )?;
    Ok([claim, pvc_uid, pv_name, pv_uid])
}

fn group(report: &Value) -> Result<&Value> {
    let [group] = array(report, "/groups")? else {
        return Err("expected exactly one Forge group".into());
    };
    check(number(group, "/group")? == 0, "expected Forge group zero")?;
    Ok(group)
}

fn health(report: &Value, expected: &str, generation: Option<u64>) -> Result<u64> {
    let wanted = match expected {
        "full" => 3,
        "one_unavailable" => 2,
        _ => return Err("expected full or one_unavailable".into()),
    };
    let actual = number(report, "/generation")?;
    check(
        actual != 0 && generation.is_none_or(|want| want == actual),
        "unexpected health membership generation",
    )?;
    let group = group(report)?;
    check(
        number(group, "/responding_members")? == wanted && text(group, "/status")? == expected,
        "unexpected health group status or member count",
    )?;
    let ports = array(group, "/ports")?;
    check(
        ports.iter().map(Value::as_u64).eq(PORTS.map(Some)),
        "unexpected group ports",
    )?;
    let owners = array(group, "/owners")?;
    check(
        owners.len() == PORTS.len(),
        "expected exactly three owner reports",
    )?;
    let mut seen = BTreeSet::new();
    for owner in owners {
        let port = number(owner, "/port")?;
        check(
            PORTS.contains(&port) && seen.insert(port),
            "unexpected or duplicate owner port",
        )?;
        let status = text(owner, "/status")?;
        let healthy = wanted == 3 || port != PORTS[2];
        check(
            if healthy {
                status == "ok"
            } else {
                matches!(status, "transport_error" | "timeout")
            },
            format_args!("owner port {port} has unexpected status {status}"),
        )?;
    }
    Ok(actual)
}

fn debt(report: &Value, generation: u64, count: u64) -> Result<()> {
    check(
        generation != 0 && text(report, "/generation")? == generation.to_string(),
        "unexpected repair membership generation",
    )?;
    check(
        number(report, "/version")? == 1
            && number(report, "/capacity")? == REPAIR_CAPACITY
            && count <= REPAIR_CAPACITY,
        "unexpected repair status version or capacity",
    )?;
    let bytes = count * BLOB_BYTES;
    let group = group(report)?;
    for part in [report, group] {
        check(
            number(part, "/entries")? == count && number(part, "/logical_bytes")? == bytes,
            format_args!("expected {count} repair entries and {bytes} logical bytes"),
        )?;
    }
    Ok(())
}

fn argument(arg: &OsString) -> Result<&str> {
    arg.to_str()
        .ok_or_else(|| "expected a UTF-8 argument".into())
}

fn decimal(arg: &OsString) -> Result<u64> {
    let arg = argument(arg)?;
    check(
        !arg.is_empty() && arg.bytes().all(|byte| byte.is_ascii_digit()),
        "expected an unsigned decimal argument",
    )?;
    Ok(arg.parse()?)
}

fn dispatch(args: &[OsString], input: impl Read, mut output: impl Write) -> Result<()> {
    match args {
        [cmd] if cmd == "--help" || cmd == "-h" => writeln!(output, "{HELP}")?,
        [cmd] if cmd == "nodes" => nodes(&json::read(input)?)?,
        [cmd] if cmd == "placement" => placement(&json::read(input)?)?,
        [cmd, pod] if cmd == "mount" => {
            let report = json::read(input)?;
            let (uid, claim) = mount(&report, argument(pod)?)?;
            writeln!(output, "{uid} {claim}")?;
        }
        [cmd, claim, pvc, pv] if cmd == "volume" => {
            let pvc = json::read(File::open(pvc)?)?;
            let pv = json::read(File::open(pv)?)?;
            let fields = volume(argument(claim)?, &pvc, &pv)?;
            writeln!(output, "{}", fields.join(" "))?;
        }
        [cmd, status] | [cmd, status, _] if cmd == "health" => {
            let generation = args.get(2).map(decimal).transpose()?;
            let observed = health(&json::read(input)?, argument(status)?, generation)?;
            writeln!(output, "{observed}")?;
        }
        [cmd, generation, count] if cmd == "debt" => {
            debt(&json::read(input)?, decimal(generation)?, decimal(count)?)?;
        }
        [cmd, mode, first, fence] if cmd == "traffic" => {
            traffic::ledger(
                argument(mode)?,
                decimal(first)?,
                decimal(fence)?,
                input,
                &mut output,
            )?;
        }
        [cmd, mode, port, first, count] if cmd == "load" => {
            verdict::workload_report(
                &json::read(input)?,
                argument(mode)?,
                decimal(port)?,
                decimal(first)?,
                decimal(count)?,
            )?;
        }
        [cmd, before, after] if cmd == "chart-reopen" => {
            verdict::chart_identity(
                &json::read(File::open(before)?)?,
                &json::read(File::open(after)?)?,
            )?;
        }
        [cmd, mode] if cmd == "verdict" => {
            verdict::run(argument(mode)?, input, &mut output)?;
        }
        _ => return Err(HELP.into()),
    }
    output.flush()?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).take(6).collect();
    dispatch(&args, io::stdin().lock(), io::stdout().lock())
}

#[cfg(test)]
mod tests;
