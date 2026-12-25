use super::{
    BLOB_BYTES, MAX_JSON, Read, Result, Value, Write, api_kind, array, check, debt, health, json,
    mounted_claim, number, text, token, volume,
};
use std::{collections::BTreeSet, str::Lines};

const OWNERS: [&str; 3] = ["forge-owner1", "forge-owner2", "forge-owner3"];
const ROUTER: &str = "forge-router";
const AUDIT_STOPPED: &str = "owner-audit-stopped forge-owner3-0 ";
const AUDIT_MOUNT: &str = "owner-audit-mount forge-owner3-audit ";
const AUDIT_WORKLOAD: &str = "owner-audit-workload ";
const AUDIT_RESTORED: &str = "owner-audit-restored forge-owner3-0 ";
const CHART_POD: &str = "forge-guest-0";
const CHART_CLAIM: &str = "data-forge-guest-0";
const CHART_BEFORE: &str = "chart-before ";
const CHART_AFTER: &str = "chart-after ";
const ROLLOUT: &str = "partitioned roll out complete: 1 new pods have been updated...";
const CHART_PASS: &str = "PASS: pod replaced, claim retained, 32 blobs verified after reopen.";
const DISTRIBUTED_PASS: &str = "PASS: Verified 48 blobs, retained volume identities and 16 repairs across router restart. Repair debt cleared after owner rejoin.";
// Pin the tested Helm init command. An exit code alone can attest to a no-op.
const STORE_CHECK_SCRIPT: &str = r#"for name in payload.v1.seg index.v1.redb; do
  file="$1/$name"
  if [ -L "$file" ] || [ ! -f "$file" ] || [ ! -r "$file" ]; then
    printf 'Expected readable regular store file at %s. Verify the bound volume before retrying.\n' "$file" >&2
    exit 1
  fi
done
if [ ! -s "$1/index.v1.redb" ]; then
  printf 'Expected a nonempty index.v1.redb. Verify the store was restored as a pair.\n' >&2
  exit 1
fi"#;

struct Console<'a> {
    lines: Lines<'a>,
}

impl<'a> Console<'a> {
    fn next(&mut self) -> Option<&'a str> {
        self.lines.find(|line| {
            let line = line.trim_start();
            line.starts_with('{')
                || [
                    "guest-health ",
                    "repair-status ",
                    "PASS:",
                    "FAIL:",
                    "FAILED rc=",
                    "diagnostic ",
                    "owner-audit-",
                    "FORGE_VM_EXIT=",
                    "partitioned roll out complete:",
                    "statefulset.apps/forge-guest ",
                    "persistentvolumeclaim/data-forge-guest-0 ",
                    CHART_BEFORE,
                    CHART_AFTER,
                ]
                .iter()
                .any(|prefix| line.starts_with(prefix))
                || OWNERS.into_iter().chain([ROUTER]).any(|role| {
                    line.strip_prefix(role).is_some_and(|tail| {
                        tail.starts_with(" initial pod ") || tail.starts_with(" replacement pod ")
                    }) || line
                        .strip_prefix("statefulset.apps/")
                        .and_then(|tail| tail.strip_prefix(role))
                        .is_some_and(|tail| tail.starts_with(' '))
                })
        })
    }

    fn expect(&mut self, expected: &str) -> Result<()> {
        check(
            self.next() == Some(expected),
            format_args!("expected console event: {expected}"),
        )
    }

    fn report(&mut self, prefix: &str) -> Result<Value> {
        let body = self
            .next()
            .and_then(|line| line.strip_prefix(prefix))
            .ok_or_else(|| format!("missing or out-of-order console report: {prefix:?}"))?;
        json::parse(body)
    }

    fn workload(&mut self, mode: &str, port: u64, first: u64, count: u64) -> Result<()> {
        let report = self.report("")?;
        workload_report(&report, mode, port, first, count)
    }

    fn finish(&mut self, marker: &str) -> Result<()> {
        self.expect(marker)?;
        self.expect("FORGE_VM_EXIT=0")?;
        check(self.next().is_none(), "unexpected evidence after VM exit")
    }
}

pub(super) fn workload_report(
    report: &Value,
    mode: &str,
    port: u64,
    first: u64,
    count: u64,
) -> Result<()> {
    check(
        matches!(mode, "seed" | "verify" | "verify-owner")
            && (1..=u16::MAX as u64).contains(&port)
            && (1..=1 << 20).contains(&count)
            && first.checked_add(count - 1).is_some(),
        "expected seed, verify or verify-owner with a valid port and blob range",
    )?;
    let (workload, field_count) = if mode == "verify-owner" {
        let (source, destination) = match port {
            19101 => ("192.0.2.1", "192.0.2.2"),
            19102 => ("192.0.2.5", "192.0.2.6"),
            19103 => ("192.0.2.9", "192.0.2.10"),
            _ => return Err("verify-owner requires port 19101, 19102 or 19103".into()),
        };
        check(
            text(report, "/sourceIp")? == source && text(report, "/destinationIp")? == destination,
            "verify-owner endpoints do not match the requested private owner link",
        )?;
        ("guest-load-verify-owner-v1", 13)
    } else {
        ("guest-load-v1", 11)
    };
    check(
        report
            .as_object()
            .is_some_and(|fields| fields.len() == field_count)
            && text(report, "/workload")? == workload
            && text(report, "/mode")? == mode,
        format_args!("expected a complete {workload} receipt for {mode}"),
    )?;
    let batches = count.div_ceil(16);
    for (key, expected) in [
        ("/port", port),
        ("/first", first),
        ("/count", count),
        ("/batchItems", 16),
        ("/blobBytes", BLOB_BYTES),
        ("/rpcCalls", batches),
        ("/totalBytes", count * BLOB_BYTES),
    ] {
        check(
            number(report, key)? == expected,
            format_args!("expected {mode} {key}={expected}"),
        )?;
    }
    let time = |path: &str| -> Result<f64> {
        report
            .pointer(path)
            .and_then(Value::as_f64)
            .filter(|&ms| ms.is_finite() && ms > 0.0)
            .ok_or_else(|| format!("expected positive finite timing at {path}").into())
    };
    let elapsed = time("/elapsedMs")?;
    let p50 = time("/rpcMs/p50")?;
    let p95 = time("/rpcMs/p95")?;
    let p99 = time("/rpcMs/p99")?;
    let rank = |percentile: u64| (batches * percentile).div_ceil(100);
    check(
        report["rpcMs"]
            .as_object()
            .is_some_and(|fields| fields.len() == 3)
            && p50 <= p95
            && p95 <= p99
            && p99 <= elapsed
            && (rank(50) != rank(95) || p50 == p95)
            && (rank(95) != rank(99) || p95 == p99),
        "RPC timings disagree with elapsed time or sample ranks",
    )
}

#[derive(Debug, PartialEq, Eq)]
struct Identity<'a> {
    pod: &'a str,
    binding: [&'a str; 4],
}

impl Identity<'_> {
    fn replacement_of(&self, previous: &Self) -> Result<()> {
        check(self.pod != previous.pod, "replacement reused pod UID")?;
        check(
            self.binding == previous.binding,
            "replacement changed claim or volume identity",
        )
    }
}

fn identity<'a>(log: &mut Console<'a>, role: &str, replaced: bool) -> Result<Identity<'a>> {
    let label = if replaced {
        " replacement pod and retained volume "
    } else {
        " initial pod UID, claim, PVC UID, PV name, PV UID "
    };
    let fields = log
        .next()
        .and_then(|line| line.strip_prefix(role))
        .and_then(|line| line.strip_prefix(label))
        .ok_or_else(|| format!("missing or out-of-order {role} identity"))?;
    identity_fields(fields, &format!("data-{role}-0"))
}

fn identity_fields<'a>(fields: &'a str, claim: &str) -> Result<Identity<'a>> {
    let mut fields = fields.split_ascii_whitespace();
    let pod = token(fields.next().ok_or("missing pod UID")?, "pod UID")?;
    let mut binding = [""; 4];
    for field in &mut binding {
        *field = token(
            fields.next().ok_or("missing volume identity field")?,
            "volume identity field",
        )?;
    }
    check(
        fields.next().is_none() && binding[0] == claim,
        "malformed identity or unexpected claim",
    )?;
    Ok(Identity { pod, binding })
}

fn audit_identity<'a>(log: &mut Console<'a>, prefix: &str) -> Result<Identity<'a>> {
    let fields = log
        .next()
        .and_then(|line| line.strip_prefix(prefix))
        .ok_or_else(|| format!("missing or out-of-order witness: {prefix}"))?;
    identity_fields(fields, "data-forge-owner3-0")
}

fn direct_owner<'a>(
    log: &mut Console<'a>,
    rejoined: &Identity<'a>,
    pods: &mut BTreeSet<&'a str>,
) -> Result<()> {
    let stopped = audit_identity(log, AUDIT_STOPPED)?;
    check(
        &stopped == rejoined,
        "audit stopped a different owner identity",
    )?;
    let mounted = audit_identity(log, AUDIT_MOUNT)?;
    mounted.replacement_of(rejoined)?;
    check(pods.insert(mounted.pod), "audit reused a previous pod UID")?;
    workload_report(&log.report(AUDIT_WORKLOAD)?, "verify", 9092, 0, 48)?;
    let restored = audit_identity(log, AUDIT_RESTORED)?;
    restored.replacement_of(rejoined)?;
    check(
        pods.insert(restored.pod),
        "restoration reused a previous pod UID",
    )
}

fn distributed(log: &mut Console<'_>, direct: bool) -> Result<()> {
    for owner in OWNERS {
        log.expect(&format!("statefulset.apps/{owner} created"))?;
    }
    for _ in OWNERS {
        log.expect(ROLLOUT)?;
    }
    log.expect("statefulset.apps/forge-router created")?;
    log.expect(ROLLOUT)?;
    let initial = [
        identity(log, OWNERS[0], false)?,
        identity(log, OWNERS[1], false)?,
        identity(log, OWNERS[2], false)?,
        identity(log, ROUTER, false)?,
    ];
    let mut pods = BTreeSet::new();
    let mut claims = BTreeSet::new();
    let mut volumes = BTreeSet::new();
    let mut volume_names = BTreeSet::new();
    for id in &initial {
        check(
            pods.insert(id.pod)
                && claims.insert(id.binding[1])
                && volume_names.insert(id.binding[2])
                && volumes.insert(id.binding[3]),
            "duplicate initial pod, claim or volume identity",
        )?;
    }

    let port = 19000;
    health(&log.report("guest-health ")?, "full", Some(1))?;
    debt(&log.report("repair-status ")?, 1, 0)?;
    log.workload("seed", port, 0, 32)?;
    log.workload("verify", port, 0, 32)?;

    let owner_scale = "statefulset.apps/forge-owner3 scaled";
    let router_scale = "statefulset.apps/forge-router scaled";
    log.expect(owner_scale)?;
    health(&log.report("guest-health ")?, "one_unavailable", Some(1))?;
    log.workload("verify", port, 0, 32)?;
    log.workload("seed", port, 32, 16)?;
    log.workload("verify", port, 32, 16)?;
    debt(&log.report("repair-status ")?, 1, 16)?;

    log.expect(router_scale)?;
    log.expect(router_scale)?;
    log.expect(ROLLOUT)?;
    let router = identity(log, ROUTER, true)?;
    router.replacement_of(&initial[3])?;
    check(pods.insert(router.pod), "router reused an existing pod UID")?;
    health(&log.report("guest-health ")?, "one_unavailable", Some(1))?;
    debt(&log.report("repair-status ")?, 1, 16)?;
    log.workload("verify", port, 0, 48)?;

    log.expect(owner_scale)?;
    log.expect(ROLLOUT)?;
    let owner = identity(log, OWNERS[2], true)?;
    owner.replacement_of(&initial[2])?;
    check(pods.insert(owner.pod), "owner reused an existing pod UID")?;
    health(&log.report("guest-health ")?, "full", Some(1))?;
    debt(&log.report("repair-status ")?, 1, 0)?;
    log.workload("verify", port, 0, 48)?;
    if direct {
        direct_owner(log, &owner, &mut pods)?;
    }
    log.finish(DISTRIBUTED_PASS)
}

fn chart_console(log: &mut Console<'_>) -> Result<()> {
    log.expect("statefulset.apps/forge-guest created")?;
    log.expect(ROLLOUT)?;
    log.expect("persistentvolumeclaim/data-forge-guest-0 condition met")?;
    log.workload("seed", 9092, 0, 32)?;
    log.workload("verify", 9092, 0, 32)?;
    let before = log.report(CHART_BEFORE)?;
    log.expect("statefulset.apps/forge-guest configured")?;
    log.expect(ROLLOUT)?;
    log.workload("verify", 9092, 0, 32)?;
    let after = log.report(CHART_AFTER)?;
    log.finish(CHART_PASS)?;
    chart_identity(&before, &after)
}

fn unique<'a>(items: &'a [Value], key: &str, value: &str) -> Result<Option<&'a Value>> {
    let mut matches = items.iter().filter(|item| item[key] == value);
    let first = matches.next();
    check(
        matches.next().is_none(),
        format_args!("duplicate {key}={value}"),
    )?;
    Ok(first)
}

struct ChartSnapshot<'a> {
    controller: &'a str,
    identity: Identity<'a>,
    source: (&'static str, &'a Value),
    node_affinity: Option<&'a Value>,
}

fn chart_mount(container: &Value) -> Result<&Value> {
    let mount = unique(array(container, "/volumeMounts")?, "mountPath", "/data")?
        .ok_or("missing chart data mount")?;
    check(
        mount.get("subPath").is_none() && mount.get("subPathExpr").is_none(),
        "chart must mount the volume root",
    )?;
    Ok(mount)
}

fn snapshot(report: &Value, reopened: bool) -> Result<ChartSnapshot<'_>> {
    api_kind(report, &["List"])?;
    let items = array(report, "/items")?;
    check(
        items.len() == 3,
        "expected one Pod, PVC and PV in chart snapshot",
    )?;
    let pod = unique(items, "kind", "Pod")?.ok_or("missing chart Pod")?;
    let pvc = unique(items, "kind", "PersistentVolumeClaim")?.ok_or("missing chart PVC")?;
    let pv = unique(items, "kind", "PersistentVolume")?.ok_or("missing chart PV")?;
    let (uid, claim) = mounted_claim(pod, CHART_POD)?;
    check(claim == CHART_CLAIM, "unexpected chart claim")?;
    let binding = volume(claim, pvc, pv)?;
    for object in [pvc, pv] {
        check(
            text(object, "/spec/storageClassName")? == "local-path",
            "expected local-path storage",
        )?;
    }
    let source = match (pv.pointer("/spec/hostPath"), pv.pointer("/spec/local")) {
        (Some(source), None) => ("hostPath", source),
        (None, Some(source)) => ("local", source),
        _ => return Err("expected one local-path PV source".into()),
    };
    let path = text(source.1, "/path")?;
    check(
        path.starts_with('/') && path.len() > 1,
        "expected a dedicated absolute PV path",
    )?;
    let owner = unique(
        array(pod, "/metadata/ownerReferences")?,
        "kind",
        "StatefulSet",
    )?
    .ok_or("missing chart StatefulSet owner")?;
    check(
        owner["name"] == "forge-guest"
            && owner["apiVersion"] == "apps/v1"
            && owner["controller"] == true,
        "unexpected chart controller",
    )?;
    let controller = token(text(owner, "/uid")?, "controller UID")?;
    let ready = unique(array(pod, "/status/conditions")?, "type", "Ready")?;
    check(
        pod["spec"]["nodeName"] == "forge-node1"
            && pod["status"]["phase"] == "Running"
            && ready.is_some_and(|condition| condition["status"] == "True"),
        "expected a running and ready chart Pod on the lab node",
    )?;
    // mounted_claim has already required exactly one container.
    let cache = &pod["spec"]["containers"][0];
    check(
        cache["name"] == "cache"
            && array(cache, "/command")? == ["forge-service"]
            && array(cache, "/args")? == ["/data", "9092"],
        "unexpected chart cache command",
    )?;
    let cache_data = chart_mount(cache)?;
    let env = cache
        .get("env")
        .map(|_| array(cache, "/env"))
        .transpose()?
        .unwrap_or_default();
    let strict = unique(env, "name", "FORGE_REQUIRE_EXISTING_STORE")?;
    if reopened {
        check(
            strict.is_some_and(|entry| entry["value"] == "1" && entry.get("valueFrom").is_none()),
            "replacement lacks strict store reopen configuration",
        )?;
        let init = unique(
            array(pod, "/spec/initContainers")?,
            "name",
            "require-existing-store",
        )?
        .ok_or("missing required-store init container")?;
        let args = array(init, "/args")?;
        check(
            array(init, "/command")? == ["/bin/sh", "-ec"]
                && args.len() == 3
                && args[0]
                    .as_str()
                    .is_some_and(|script| script.trim_end_matches('\n') == STORE_CHECK_SCRIPT)
                && args[1] == "forge-store-check"
                && args[2] == "/data",
            "unexpected required-store init command",
        )?;
        let init_data = chart_mount(init)?;
        check(
            init_data["readOnly"] == true && init_data["name"] == cache_data["name"],
            "required-store init must use the retained mount read-only",
        )?;
        let init = unique(
            array(pod, "/status/initContainerStatuses")?,
            "name",
            "require-existing-store",
        )?
        .ok_or("missing required-store init status")?;
        check(
            number(init, "/state/terminated/exitCode")? == 0,
            "required-store init failed",
        )?;
    } else {
        check(
            strict.is_none(),
            "initial chart Pod already sets strict store reopen",
        )?;
    }
    Ok(ChartSnapshot {
        controller,
        identity: Identity { pod: uid, binding },
        source,
        node_affinity: pv.pointer("/spec/nodeAffinity"),
    })
}

pub(super) fn chart_identity(before: &Value, after: &Value) -> Result<()> {
    let previous = snapshot(before, false)?;
    let reopened = snapshot(after, true)?;
    check(
        previous.controller == reopened.controller,
        "chart StatefulSet UID changed",
    )?;
    check(
        previous.source == reopened.source && previous.node_affinity == reopened.node_affinity,
        "chart PV source or node affinity changed",
    )?;
    reopened.identity.replacement_of(&previous.identity)
}

pub(super) fn run(mode: &str, input: impl Read, output: &mut impl Write) -> Result<()> {
    let mut bytes = Vec::new();
    input.take((MAX_JSON + 1) as u64).read_to_end(&mut bytes)?;
    check(bytes.len() <= MAX_JSON, "console input exceeds 1 MiB")?;
    let text = std::str::from_utf8(&bytes)?;
    let mut log = Console {
        lines: text.lines(),
    };
    match mode {
        "distributed" | "distributed-routed" => {
            let direct = mode == "distributed";
            distributed(&mut log, direct)?;
            let evidence = if direct { "direct-owner" } else { "routed" };
            let mut summary = serde_json::json!({
                "verdict": "pass",
                "scenario": "distributed",
                "evidence": evidence,
                "generation": 1,
                "verifiedBlobs": 48,
                "verifiedBytes": 6291456,
                "replacements": if direct { 3 } else { 2 },
                "retainedRepairEntries": 16,
                "finalRepairEntries": 0,
            });
            if direct {
                summary["directOwnerVerifiedBlobs"] = 48.into();
                summary["directOwnerVerifiedBytes"] = 6291456.into();
            }
            writeln!(output, "{summary}")?;
        }
        "chart" => {
            chart_console(&mut log)?;
            writeln!(
                output,
                r#"{{"verdict":"pass","scenario":"chart","verifiedBlobs":32,"verifiedBytes":4194304,"replacements":1}}"#
            )?;
        }
        _ => return Err(super::HELP.into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod direct_owner_tests {
    use super::workload_report;
    use serde_json::{Value, json};

    fn ordinary(mode: &str, port: u64) -> Value {
        json!({
            "workload": "guest-load-v1", "mode": mode, "port": port,
            "first": 1024, "count": 17, "batchItems": 16, "blobBytes": 131072,
            "rpcCalls": 2, "totalBytes": 2228224, "elapsedMs": 5.0,
            "rpcMs": {"p50": 1.0, "p95": 2.0, "p99": 2.0},
        })
    }

    fn direct(port: u64, source: &str, destination: &str) -> Value {
        let mut report = ordinary("verify-owner", port);
        report["workload"] = json!("guest-load-verify-owner-v1");
        report["sourceIp"] = json!(source);
        report["destinationIp"] = json!(destination);
        report
    }

    #[test]
    fn verify_owner_binds_the_exact_link_pair_to_the_requested_port() {
        for (port, source, destination) in [
            (19101, "192.0.2.1", "192.0.2.2"),
            (19102, "192.0.2.5", "192.0.2.6"),
            (19103, "192.0.2.9", "192.0.2.10"),
        ] {
            workload_report(
                &direct(port, source, destination),
                "verify-owner",
                port,
                1024,
                17,
            )
            .unwrap();
        }

        let check = |report: &Value| workload_report(report, "verify-owner", 19102, 1024, 17);
        for report in [
            direct(19101, "192.0.2.5", "192.0.2.6"),
            direct(19102, "192.0.2.1", "192.0.2.6"),
            direct(19102, "192.0.2.5", "192.0.2.10"),
            direct(19102, "192.0.2.1", "192.0.2.2"),
            direct(19102, "192.0.2.6", "192.0.2.5"),
        ] {
            assert!(check(&report).is_err());
        }
        let valid = direct(19102, "192.0.2.5", "192.0.2.6");
        for field in ["sourceIp", "destinationIp", "port"] {
            let mut incomplete = valid.clone();
            incomplete.as_object_mut().unwrap().remove(field);
            assert!(check(&incomplete).is_err(), "accepted missing {field}");
        }
        assert!(workload_report(&valid, "verify-owner", 19104, 1024, 17).is_err());
        assert!(workload_report(&valid, "verify-owner", 19102, 1024, 16).is_err());
        let mut malformed = valid;
        malformed["rpcMs"]["p99"] = json!(3.0);
        assert!(check(&malformed).is_err());
    }

    #[test]
    fn ordinary_and_direct_receipts_are_not_interchangeable() {
        let direct = direct(19101, "192.0.2.1", "192.0.2.2");
        for mode in ["seed", "verify"] {
            let legacy = ordinary(mode, 19101);
            workload_report(&legacy, mode, 19101, 1024, 17).unwrap();
            assert!(workload_report(&legacy, "verify-owner", 19101, 1024, 17).is_err());
            assert!(workload_report(&direct, mode, 19101, 1024, 17).is_err());

            let mut relabeled = direct.clone();
            relabeled["workload"] = json!("guest-load-v1");
            relabeled["mode"] = json!(mode);
            assert!(workload_report(&relabeled, mode, 19101, 1024, 17).is_err());
        }
    }
}
