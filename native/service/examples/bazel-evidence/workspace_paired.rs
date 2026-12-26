//! Independent intersection oracle for the captured team workspace.
use crate::{
    evidence::{Result, read_file},
    evidence_json,
    process::Process,
    runner::{self, Scratch},
    workspace_weighted::{self, PHASES, Rows},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};

#[path = "workspace_paired/html.rs"]
mod html;

pub(super) fn run(service: &Path, evidence: &Path) -> Result<()> {
    let service = runner::executable(service)?;
    let scratch = Scratch::new(&std::env::temp_dir())?;
    let report = check(&service, evidence, scratch.path())?;
    scratch.remove()?;
    println!("{report}");
    Ok(())
}

fn check(service: &Path, evidence: &Path, root: &Path) -> Result<Value> {
    let mut phases: BTreeMap<_, _> = PHASES
        .into_iter()
        .zip(workspace_weighted::capture(evidence, root)?)
        .collect();
    let control = add_controls(&mut phases, root)?;
    let cases = [
        ("cold-to-edit", "cold", "cold", "edit"),
        ("edit-to-cold", "cold", "edit", "cold"),
        ("warm-to-edit", "cold", "warm", "edit"),
        ("edit-to-repeat", "cold", "edit", "repeat"),
        ("no-local-reference", "warm", "edit", "repeat"),
        ("zero-duration-reference", "cold-zero", "warm", "edit"),
        ("lost-hit", "cold", "warm", "warm-loss"),
        ("unknown-hit", "cold", "warm", "warm-unknown"),
        ("omitted-action", "cold", "warm", "warm-omitted"),
    ];
    let mut comparisons = BTreeMap::new();
    for (name, reference, baseline, candidate) in cases {
        let expected = expected(
            &phases[reference],
            &phases[baseline],
            &phases[candidate],
            reference != "warm",
        )?;
        let phases = [reference, baseline, candidate];
        let text = capture_report(service, root, name, phases, false)?;
        let report =
            evidence_json::parse(&text).map_err(|_| format!("{name}: invalid JSON report"))?;
        if report != expected {
            return Err(format!(
                "{name}: paired report disagrees with the captured log oracle"
            ));
        }
        let page = capture_report(service, root, name, phases, true)?;
        html::verify(&page, &expected).map_err(|error| format!("{name} HTML: {error}"))?;
        comparisons.insert(name, report);
    }
    Ok(json!({
        "schema": "forge-workspace-paired-acceptance-v1",
        "controlled_reference_execution_ns": control.to_string(),
        "comparisons": comparisons,
    }))
}

fn capture_report(
    service: &Path,
    root: &Path,
    case: &str,
    phases: [&str; 3],
    html: bool,
) -> Result<String> {
    let mut command = runner::command(service, root);
    command.args(["explain", "--weighted-compare"]);
    for phase in phases {
        command.arg(root.join(format!("{phase}.json")));
    }
    let format = if html {
        command.arg("--html");
        "html"
    } else {
        "json"
    };
    let name = format!("{case}.{format}");
    let stdout = root.join(&name);
    let stderr = root.join(format!("{name}.stderr"));
    Process::start(command, &name, &stdout, Some(&stderr))?
        .finish(Duration::from_secs(10), || Ok(()))?;
    String::from_utf8(read_file(&stdout, 8192)?).map_err(|_| format!("{name}: non-UTF-8 report"))
}

fn add_controls(phases: &mut BTreeMap<&str, Rows>, root: &Path) -> Result<u128> {
    let cold = &phases["cold"];
    let edit = &phases["edit"];
    let weights = workspace_weighted::reference_weights(cold)?;
    if !weights
        .keys()
        .any(|name| cold[name]["digest"] != edit[name]["digest"])
    {
        return Err("need a timed changed action in the capture".into());
    }
    let (name, &ns) = weights
        .iter()
        .find(|(name, _)| cold[*name]["digest"] == edit[*name]["digest"])
        .ok_or("need a timed unchanged action in the capture")?;

    let mut zero = cold.clone();
    for row in zero.values_mut() {
        row["metrics"] = json!({"executionWallTime": "0s"});
    }
    let mut loss = phases["warm"].clone();
    let row = loss
        .get_mut(name)
        .ok_or("warm capture lacks the control action")?;
    row["runner"] = json!("local");
    row["cacheHit"] = json!(false);
    let mut unknown = phases["warm"].clone();
    if unknown
        .get_mut(name)
        .and_then(Value::as_object_mut)
        .and_then(|row| row.remove("cacheHit"))
        != Some(Value::Bool(true))
    {
        return Err("warm capture lacks the control hit marker".into());
    }
    let mut omitted = phases["warm"].clone();
    omitted.remove(name);
    for (phase, rows) in [
        ("cold-zero", zero),
        ("warm-loss", loss),
        ("warm-unknown", unknown),
        ("warm-omitted", omitted),
    ] {
        workspace_weighted::write_rows(&root.join(format!("{phase}.json")), &rows)?;
        phases.insert(phase, rows);
    }
    Ok(ns)
}

#[derive(Default)]
struct Timed {
    actions: usize,
    ns: u128,
    hits: usize,
    hit_ns: u128,
}

impl Timed {
    fn count(&mut self, ns: u128, hit: bool) {
        self.actions += 1;
        self.ns += ns;
        if hit {
            self.hits += 1;
            self.hit_ns += ns;
        }
    }

    fn paired(&self) -> Value {
        json!({
            "remote_hits": self.hits,
            "remote_hit_reference_execution_ns": self.hit_ns.to_string(),
            "non_remote_hit_reference_execution_ns": (self.ns - self.hit_ns).to_string(),
            "weighted_remote_hit_rate_ppm": ppm(self.hit_ns, self.ns),
        })
    }
}

#[derive(Default)]
struct Observations {
    matched: Timed,
    missing: usize,
    changed: usize,
    unknown: usize,
}

impl Observations {
    fn count(&mut self, reference: &Value, row: Option<&Value>, ns: u128) -> Option<bool> {
        let Some(row) = row else {
            self.missing += 1;
            return None;
        };
        if row["digest"] != reference["digest"] {
            self.changed += 1;
            return None;
        }
        let Some(hit) = row["cacheHit"].as_bool() else {
            self.unknown += 1;
            return None;
        };
        self.matched.count(ns, hit);
        Some(hit)
    }

    fn report(&self, rows: &Rows, eligible_ns: u128) -> Value {
        let matched = &self.matched;
        json!({
            "observations": {
                "records": rows.len(),
                "observed_remote_hit_records": rows.values().filter(|row| row["cacheHit"] == true).count(),
            },
            "matched": {
                "actions": matched.actions,
                "remote_hits": matched.hits,
                "reference_execution_ns": matched.ns.to_string(),
                "remote_hit_reference_execution_ns": matched.hit_ns.to_string(),
            },
            "matched_reference_time_coverage_ppm": ppm(matched.ns, eligible_ns),
            "matched_weighted_remote_hit_rate_ppm": ppm(matched.hit_ns, matched.ns),
            "verified_remote_hit_reference_time_share_ppm": ppm(matched.hit_ns, eligible_ns),
            "unmatched_eligible_reference_actions": {
                "no_candidate_key": self.missing,
                "ambiguous_candidate": 0,
                "invalid_candidate_evidence": 0,
                "changed_action": self.changed,
                "unknown_candidate_outcome": self.unknown,
            }
        })
    }
}

fn ppm(numerator: u128, denominator: u128) -> Option<u64> {
    (denominator != 0).then(|| (numerator * 1_000_000 / denominator) as u64)
}

fn expected(reference: &Rows, baseline: &Rows, candidate: &Rows, local: bool) -> Result<Value> {
    // A validated nonlocal phase supplies no reference weight, irrespective of
    // the timing fields the execution log happened to capture for its hits.
    let weights = if local {
        workspace_weighted::reference_weights(reference)?
    } else {
        BTreeMap::new()
    };
    let eligible_ns = weights.values().sum();
    let mut before = Observations::default();
    let mut after = Observations::default();
    let mut paired_before = Timed::default();
    let mut paired_after = Timed::default();
    for (name, &ns) in &weights {
        let baseline_hit = before.count(&reference[name], baseline.get(name), ns);
        let candidate_hit = after.count(&reference[name], candidate.get(name), ns);
        if let (Some(baseline_hit), Some(candidate_hit)) = (baseline_hit, candidate_hit) {
            paired_before.count(ns, baseline_hit);
            paired_after.count(ns, candidate_hit);
        }
    }
    // Thirteen u64-second durations fit in a signed i128 nanosecond total.
    let delta = (paired_before.actions != 0)
        .then(|| (paired_after.hit_ns as i128 - paired_before.hit_ns as i128).to_string());
    Ok(json!({
        "schema": "forge-explain-weighted-comparison-v1",
        "reference": workspace_weighted::reference_report(&weights, local),
        "baseline": before.report(baseline, eligible_ns),
        "candidate": after.report(candidate, eligible_ns),
        "paired": {
            "actions": paired_before.actions,
            "reference_execution_ns": paired_before.ns.to_string(),
            "reference_time_coverage_ppm": ppm(paired_before.ns, eligible_ns),
            "baseline": paired_before.paired(),
            "candidate": paired_after.paired(),
            "candidate_minus_baseline_remote_hit_reference_execution_ns": delta,
        }
    }))
}
