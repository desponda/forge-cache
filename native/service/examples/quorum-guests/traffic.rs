//! Validate one quartet of independent fresh boots. Counters measure
//! everything on the control guest links, including protocol overhead.
use super::{
    Phase, Result, boot_id, evidence, lower_hex, outage, outage_role, read_log, require,
    traffic_clock, traffic_copy, traffic_nic,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, path::Path};

const FILES: [&str; 10] = [
    "forge-service",
    "quorum-growth-probe",
    "etcd",
    "etcdctl",
    "run.sh",
    "growth.sh",
    "owner.sh",
    "voter.sh",
    "traffic.sh",
    "traffic-trial.sh",
];
const WORKER: &str =
    "state=active generation=2 covered=160 scanned=160 moving=84 logical_bytes=11010048";
const LOGICAL: u64 = 84 * (128 << 10);

fn digest(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(lower_hex) && text.bytes().any(|byte| byte != b'0')
}

fn fingerprint<'a>(row: &'a str, path: &str) -> Result<&'a str> {
    row.strip_suffix(&format!("  {path}"))
        .filter(|s| digest(s))
        .ok_or_else(|| format!("expected fingerprint for {path}"))
}

fn manifest(rows: &[&str], suite: &str) -> Result<Value> {
    let mut hasher = Sha256::new();
    let mut files = json!({});
    require(rows.len() == FILES.len(), "incomplete file list")?;
    for (row, name) in rows.iter().zip(FILES) {
        files[name] = json!(fingerprint(row, name)?);
        hasher.update(row.as_bytes());
        hasher.update(b"\n");
    }
    require(
        format!("{:x}", hasher.finalize()) == suite,
        "workload hash disagrees with file list",
    )?;
    Ok(files)
}

fn revision(row: &str, phase: &str) -> Result<u64> {
    row.strip_prefix(&format!("TRAFFIC_ROUTE phase={phase} revision="))
        .filter(|s| !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse().ok())
        .filter(|&r| (1..=i64::MAX as u64).contains(&r))
        .ok_or_else(|| format!("bad {phase} route revision"))
}

fn routed(row: &str, mode: &str) -> Result<()> {
    require(row.len() <= 4096, "oversize probe summary")?;
    let data = evidence::parse(row).map_err(|e| e.to_string())?;
    let duration = data["elapsed_us"]
        .as_u64()
        .filter(|n| (1..=120_000_000).contains(n))
        .ok_or("invalid probe duration")?;
    require(
        data == json!({
            "schema":"forge-quorum-growth-probe-v1","event":"summary","passed":true,
            "mode":mode,"ports":[19000,19001],"first":0,"count":160,"verified_items":160,
            "verified_routes":320,"verified_bytes":41943040,"elapsed_us":duration
        }),
        "wrong routed verification result",
    )
}

fn preflight(rows: &[&str], cohort: &str, source: &str, dest: &str) -> Result<()> {
    match (cohort, rows) {
        ("initial", [row]) => require(
            (19104..=19106).any(|p| {
                *row == format!(
                    "direct ID 105 group 1: owner {p} BatchReadBlobs item status 5: missing blob"
                )
            }),
            "expected an initial miss from a pinned destination",
        ),
        ("present", [stage, audit]) => {
            routed(stage, "restage")?;
            traffic_copy::check(audit, source, dest)
        }
        _ => Err("wrong starting state for the selected plan".into()),
    }
}

// The fixed data requires these uncompressed bytes to cross the wire.
// Do not impose an upper bound on measured traffic or require an improvement.
fn wire_bytes(links: &Value, cohort: &str, local: bool) -> Result<u64> {
    let mut total = 0;
    for i in 0..3 {
        let rx = links[i]["rx_bytes"].as_u64().ok_or("missing RX bytes")?;
        let tx = links[i]["tx_bytes"].as_u64().ok_or("missing TX bytes")?;
        let rp = links[i]["rx_packets"]
            .as_u64()
            .ok_or("missing RX packets")?;
        let tp = links[i]["tx_packets"]
            .as_u64()
            .ok_or("missing TX packets")?;
        require(
            (rx == 0) == (rp == 0) && (tx == 0) == (tp == 0) && rx >= rp && tx >= tp,
            "inconsistent packet and byte deltas",
        )?;
        if i > 0 {
            require(rx > 0 && tx > 0, "silent destination or catalog link")?;
        }
        if cohort == "initial" {
            require(
                (i != 0 || rx >= LOGICAL) && (i != 1 || tx >= 3 * LOGICAL),
                "missing source or destination payload",
            )?;
        }
        if i == 1 && !local {
            require(rx >= 3 * LOGICAL, "streamed verification bytes missing")?;
        }
        // Each individual counter is restricted to 15 decimal digits.
        total += rx + tx;
    }
    Ok(total)
}

#[derive(Default)]
struct Quartet {
    kernel: String,
    boots: BTreeSet<String>,
    owners: BTreeSet<String>,
    suite: Option<String>,
    files: Value,
}

impl Quartet {
    fn control(
        &mut self,
        events: &[&str],
        cohort: &str,
        local: bool,
        suite: &str,
    ) -> Result<(String, Value)> {
        let (manifest_rows, events) = events
            .split_at_checked(FILES.len())
            .ok_or("missing traffic manifest")?;
        self.files = manifest(manifest_rows, suite)?;
        let [ready, events @ .., complete] = events else {
            return Err("missing control guest".into());
        };
        let boot = ready
            .strip_prefix("CONTROL_READY phase=fresh boot=")
            .filter(|x| boot_id(x))
            .ok_or("bad control boot")?;
        require(
            *complete == format!("CONTROL_COMPLETE phase=fresh boot={boot}"),
            "unmatched control boot",
        )?;
        // Deltas follow the two router stops. No extra, unordered or
        // unrecognised lines are accepted between the timeline and samples.
        let prefix = 15 + usize::from(cohort == "present");
        let (timeline, tail) = events
            .split_at_checked(prefix)
            .ok_or("missing worker timeline")?;
        let [d0, d1, d2, done, config, worker, tail @ ..] = tail else {
            return Err("missing worker results".into());
        };
        require(*worker == WORKER, "incomplete expansion")?;
        let config = fingerprint(config, "/data/catalog.conf")?;
        let (raw, tail) = tail.split_at_checked(6).ok_or("missing link samples")?;
        let mut lines = vec![*d0, *d1, *d2];
        lines.extend_from_slice(raw);
        let nic = traffic_nic::check(&lines, boot, cohort, local)?;
        let mut timeline = timeline.to_vec();
        timeline.push(done);
        let timing = traffic_clock::check(&timeline, cohort, local, &nic)?;
        let total = wire_bytes(&nic.deltas, cohort, local)?;
        let [p, old, new, c, first, second, pre @ .., postflight, copies] = tail else {
            return Err("incomplete route receipts".into());
        };
        let pending = revision(p, "pending")?;
        let committed = revision(c, "committed")?;
        require(
            committed > pending && old == first && new == second,
            "route or revision mismatch",
        )?;
        preflight(pre, cohort, old, new)?;
        routed(postflight, "verify")?;
        traffic_copy::check(copies, old, new)?;
        for id in old.split(',').chain(new.split(',')) {
            require(
                self.owners.insert(id.to_owned()),
                "owner identity reused across fresh plans",
            )?;
        }
        Ok((
            boot.into(),
            json!({
                "timing_centiseconds":timing,"cohort":cohort,"local_verify":local,"control_boot":boot,
                "config_sha256":config,"pending_revision":pending,"committed_revision":committed,
                "logical_bytes":LOGICAL,"direct_copies":480,"network_bytes":total,"links":nic.deltas
            }),
        ))
    }

    fn plan(&mut self, dir: &Path, cohort: &str, local: bool) -> Result<Value> {
        let mut cluster = None;
        let mut voters = BTreeSet::new();
        let mut receipt = None;
        let mode = u8::from(local);
        for id in 1..=10 {
            let log = read_log(&dir.join(format!("node{id}.log")))
                .map_err(|e| format!("node{id}: {e}"))?;
            let events = outage::events(&log, &mut self.kernel)?;
            let (row, events) = events.split_first().ok_or("missing traffic identity")?;
            let suite = row
                .strip_prefix(&format!(
                    "TRAFFIC_GUEST id={id} cohort={cohort} local_verify={mode} suite="
                ))
                .filter(|x| digest(x))
                .ok_or("wrong guest slot, plan or workload hash")?;
            require(
                self.suite.get_or_insert_with(|| suite.to_owned()) == suite,
                "workload differs across guests or plans",
            )?;
            let boot = if id == 1 {
                let (boot, mut summary) = self.control(events, cohort, local, suite)?;
                let lan = outage::networks(&read_log(&dir.join("host.log"))?, Phase::Fresh, &boot)?;
                summary["launcher"] = json!(lan);
                receipt = Some(summary);
                boot
            } else {
                let (boot, member) = outage_role::traffic(events, id)?;
                if let Some((c, m)) = member {
                    require(
                        *cluster.get_or_insert(c) == c && voters.insert(m),
                        "inconsistent voter identities",
                    )?;
                }
                boot
            };
            require(self.boots.insert(boot), "guest boot reused")?;
        }
        require(voters.len() == 3, "missing voter identity")?;
        receipt.ok_or_else(|| "missing control receipt".into())
    }
}

pub(super) fn check(root: &Path) -> Result<Value> {
    let mut quartet = Quartet::default();
    let mut runs = Vec::with_capacity(4);
    for cohort in ["initial", "present"] {
        for local in [false, true] {
            let name = format!("{cohort}{}", u8::from(local));
            let plan = quartet
                .plan(&root.join(&name), cohort, local)
                .map_err(|e| format!("{name}: {e}"))?;
            runs.push(plan);
        }
    }
    Ok(
        json!({"schema":"forge-quorum-traffic-guests-v1","kernel":quartet.kernel,
        "unique_boots":quartet.boots.len(),"unique_owners":quartet.owners.len(),
        "workload_sha256":quartet.suite,"files":quartet.files,"plans":runs}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_exact_miss_from_a_target_counts_as_an_empty_witness() {
        let miss = |port| {
            format!(
                "direct ID 105 group 1: owner {port} BatchReadBlobs item status 5: missing blob"
            )
        };
        for port in 19104..=19106 {
            let row = miss(port);
            preflight(&[&row], "initial", "", "").unwrap();
            assert!(preflight(&[&row], "present", "", "").is_err());
            for bad in [
                row.replace("ID 105", "ID 104"),
                row.replace("status 5", "status 14"),
                row.replace("group 1", "group 0"),
                miss(19103),
            ] {
                assert!(preflight(&[&bad], "initial", "", "").is_err());
            }
        }
    }

    #[test]
    fn the_manifest_binds_names_order_and_contents_to_all_guest_labels() {
        let names = FILES.map(|file| format!("{}  {file}", "a".repeat(64)));
        let expected = format!("{:x}", Sha256::digest(names.join("\n") + "\n"));
        let mut rows = names.each_ref().map(String::as_str);
        manifest(&rows, &expected).unwrap();
        assert!(manifest(&rows[..9], &expected).is_err());
        assert!(manifest(&rows, &"b".repeat(64)).is_err());
        rows.swap(0, 1);
        assert!(manifest(&rows, &expected).is_err());
    }

    #[test]
    fn a_truncated_baseline_cannot_create_an_apparent_saving() {
        let link =
            |rx: u64, tx: u64| json!({"rx_bytes":rx,"tx_bytes":tx,"rx_packets":7,"tx_packets":9});
        let mut links = json!([
            link(LOGICAL, 25),
            link(3 * LOGICAL, 3 * LOGICAL),
            link(125, 87)
        ]);
        assert_eq!(
            wire_bytes(&links, "initial", false).unwrap(),
            7 * LOGICAL + 237
        );
        links[1]["rx_bytes"] = json!(3 * LOGICAL - 1);
        assert!(wire_bytes(&links, "initial", false).is_err());
        wire_bytes(&links, "initial", true).unwrap();
        links[1]["tx_bytes"] = json!(3 * LOGICAL - 1);
        assert!(wire_bytes(&links, "initial", true).is_err());
        wire_bytes(&links, "present", true).unwrap();
        links[1]["rx_bytes"] = json!(5 * LOGICAL);
        wire_bytes(&links, "present", true).unwrap();
        links[2]["tx_packets"] = json!(0);
        assert!(wire_bytes(&links, "present", true).is_err());
    }

    #[test]
    fn routed_summary_requires_exact_coverage_and_no_duplicate_keys() {
        let row = r#"{"count":160,"elapsed_us":796502,"event":"summary","first":0,"mode":"verify","passed":true,"ports":[19000,19001],"schema":"forge-quorum-growth-probe-v1","verified_bytes":41943040,"verified_items":160,"verified_routes":320}"#;
        routed(row, "verify").unwrap();
        assert!(routed(row, "restage").is_err());
        for changed in [
            row.replace("320", "319"),
            row.replace("19001", "19000"),
            row.replace("41943040", "41943039"),
            row.replace("796502", "0"),
            row.replace("true", r#"false,"passed":true"#),
        ] {
            assert!(routed(&changed, "verify").is_err());
        }
    }
}
