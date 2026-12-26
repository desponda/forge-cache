//! Independent timing oracle for the four Bazel 7.6.1 team workspace logs.
use crate::{
    evidence::{Result, read_file},
    evidence_json,
    process::Process,
    runner::{self, Scratch},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path, time::Duration};

const OUTPUTS: [&str; 13] = [
    "capacity.bin",
    "capacity.tests.bin",
    "capacity.tests.ok",
    "capacity.report",
    "cutover.bin",
    "cutover.tests.bin",
    "cutover.tests.ok",
    "cutover.report",
    "disk.bin",
    "disk.tests.bin",
    "disk.tests.ok",
    "disk.report",
    "release.report",
];
const EDITED: [&str; 2] = ["disk.report", "release.report"];
pub(super) const PHASES: [&str; 4] = ["cold", "warm", "edit", "repeat"];
const LOG_LIMIT: usize = 1 << 20;
pub(super) type Rows = BTreeMap<String, Value>;
pub(super) type Weights = BTreeMap<String, u128>;

pub(super) fn run(service: &Path, evidence: &Path) -> Result<()> {
    let service = runner::executable(service)?;
    let scratch = Scratch::new(&std::env::temp_dir())?;
    let report = check(&service, evidence, scratch.path())?;
    scratch.remove()?;
    println!("{report}");
    Ok(())
}

fn check(service: &Path, evidence: &Path, root: &Path) -> Result<Value> {
    let [cold, mut warm, _, _] = capture(evidence, root)?;
    let weights = reference_weights(&cold)?;
    if !EDITED.iter().any(|name| weights.contains_key(*name)) {
        return Err("the edit must exclude at least one timed reference action".into());
    }
    let unknown = weights
        .keys()
        .find(|name| !EDITED.contains(&name.as_str()))
        .ok_or("need a timed, unchanged reference action")?;
    let hit = warm
        .get_mut(unknown)
        .and_then(Value::as_object_mut)
        .and_then(|row| row.remove("cacheHit"));
    if hit != Some(Value::Bool(true)) {
        return Err("expected a recorded warm hit to remove".into());
    }
    write_rows(&root.join("warm-unknown.json"), &warm)?;

    let empty = Weights::new();
    let cases = [
        ("cold", "cold", &weights, 0, Exclude::None),
        ("cold", "warm", &weights, 13, Exclude::None),
        ("cold", "edit", &weights, 11, Exclude::Edited),
        ("cold", "repeat", &weights, 13, Exclude::Edited),
        ("warm", "repeat", &empty, 13, Exclude::None),
        (
            "cold",
            "warm-unknown",
            &weights,
            12,
            Exclude::Unknown(unknown),
        ),
    ];
    let mut reports = BTreeMap::new();
    for (before, after, weights, remote_hits, exclude) in cases {
        let name = format!("{before}-{after}");
        let mut command = runner::command(service, root);
        command
            .args(["explain", "--weighted"])
            .arg(root.join(format!("{before}.json")))
            .arg(root.join(format!("{after}.json")));
        let output = root.join(format!("{name}.report.json"));
        let stderr = root.join(format!("{name}.stderr"));
        Process::start(command, &name, &output, Some(&stderr))?
            .finish(Duration::from_secs(10), || Ok(()))?;
        let bytes = read_file(&output, 8192)?;
        let text = std::str::from_utf8(&bytes).map_err(|error| error.to_string())?;
        let report = evidence_json::parse(text).map_err(|error| format!("{name}: {error}"))?;
        expect_exact(
            &name,
            &report,
            &expected(weights, before == "cold", remote_hits, exclude),
        )?;
        reports.insert(name, report);
    }
    Ok(json!({"schema":"forge-workspace-weighted-acceptance-v1", "comparisons": reports}))
}

pub(super) fn capture(evidence: &Path, root: &Path) -> Result<[Rows; 4]> {
    let [cold, warm, edit, repeat] = PHASES.map(|phase| load(evidence, root, phase));
    let (cold, warm, edit, repeat) = (cold?, warm?, edit?, repeat?);
    verify_edit(&cold, &warm, &edit, &repeat)?;
    Ok([cold, warm, edit, repeat])
}

pub(super) fn write_rows(path: &Path, rows: &Rows) -> Result<()> {
    let mut bytes = Vec::new();
    for row in rows.values() {
        serde_json::to_writer(&mut bytes, row).map_err(|error| error.to_string())?;
        bytes.push(b'\n');
    }
    if bytes.len() > LOG_LIMIT {
        return Err("mutated log exceeds the receipt limit".into());
    }
    fs::write(path, bytes).map_err(|error| error.to_string())
}

pub(super) fn reference_weights(rows: &Rows) -> Result<Weights> {
    let mut weights = Weights::new();
    for (name, row) in rows {
        if let Some(ns) = reference_ns(row)? {
            weights.insert(name.clone(), ns);
        }
    }
    Ok(weights)
}

fn load(evidence: &Path, scratch: &Path, phase: &str) -> Result<Rows> {
    let file = format!("{phase}.json");
    let bytes = read_file(&evidence.join(&file), LOG_LIMIT)?;
    let text = std::str::from_utf8(&bytes).map_err(|error| format!("{phase}: {error}"))?;
    let rows = rows(text, phase)?;
    fs::write(scratch.join(file), bytes).map_err(|error| format!("{phase}: {error}"))?;
    Ok(rows)
}

fn rows(text: &str, phase: &str) -> Result<Rows> {
    let mut records = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    let mut rows = Rows::new();
    loop {
        let start = records.byte_offset();
        let Some(record) = records.next() else { break };
        if rows.len() == OUTPUTS.len() {
            return Err(format!("{phase}: unexpected extra spawn"));
        }
        record.map_err(|error| format!("{phase}: {error}"))?;
        let row = evidence_json::parse(&text[start..records.byte_offset()])
            .map_err(|error| format!("{phase}: {error}"))?;
        let Some([output]) = row["listedOutputs"].as_array().map(Vec::as_slice) else {
            return Err(format!("{phase}: expected one output per spawn"));
        };
        let name = output
            .as_str()
            .filter(|path| path.starts_with("bazel-out/"))
            .and_then(|path| path.rsplit_once('/'))
            .map(|(_, name)| name)
            .filter(|name| OUTPUTS.contains(name))
            .ok_or_else(|| format!("{phase}: unexpected output path"))?;
        let hit = phase != "cold" && (phase != "edit" || !EDITED.contains(&name));
        let runner = row["runner"].as_str();
        let runner_ok = if hit {
            runner == Some("remote cache hit")
        } else {
            matches!(
                runner,
                Some("processwrapper-sandbox" | "linux-sandbox" | "local")
            )
        };
        if !runner_ok || row["cacheHit"] != hit || row["status"] != "" || row["exitCode"] != 0 {
            return Err(format!("{phase}/{name}: unexpected spawn outcome"));
        }
        if !row["digest"].is_object() || rows.contains_key(name) {
            return Err(format!(
                "{phase}/{name}: missing digest or duplicate output"
            ));
        }
        rows.insert(name.to_owned(), row);
    }
    if rows.len() != OUTPUTS.len() {
        return Err(format!("{phase}: incomplete workspace log"));
    }
    Ok(rows)
}

fn verify_edit(cold: &Rows, warm: &Rows, edit: &Rows, repeat: &Rows) -> Result<()> {
    for name in OUTPUTS {
        let before = &cold[name];
        let after = &edit[name];
        for field in ["targetLabel", "mnemonic", "listedOutputs"] {
            if [&warm[name], after, &repeat[name]]
                .iter()
                .any(|row| row[field] != before[field])
            {
                return Err(format!("{name}: spawn key differs across phases"));
            }
        }
        if before["digest"] != warm[name]["digest"]
            || after["digest"] != repeat[name]["digest"]
            || (before["digest"] != after["digest"]) != EDITED.contains(&name)
        {
            return Err(format!("{name}: unexpected action digest change"));
        }
    }
    Ok(())
}

fn reference_ns(row: &Value) -> Result<Option<u128>> {
    let Some(duration) = row["metrics"].get("executionWallTime") else {
        return Ok(None);
    };
    let error = "invalid reference executionWallTime";
    let value = duration
        .as_str()
        .and_then(|s| s.strip_suffix('s'))
        .ok_or(error)?;
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    if seconds.is_empty()
        || fraction.len() > 9
        || !seconds
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return Err(error.into());
    }
    let seconds = seconds.parse::<u64>().map_err(|_| error)?;
    let nanos = format!("{fraction:0<9}")
        .parse::<u32>()
        .map_err(|_| error)?;
    let ns = u128::from(seconds) * 1_000_000_000 + u128::from(nanos);
    Ok((ns > 0).then_some(ns))
}

enum Exclude<'a> {
    None,
    Edited,
    Unknown(&'a str),
}

fn expected(weights: &Weights, local: bool, remote_hits: usize, exclude: Exclude<'_>) -> Value {
    let included = |name: &str| match exclude {
        Exclude::None => true,
        Exclude::Edited => !EDITED.contains(&name),
        Exclude::Unknown(unknown) => name != unknown,
    };
    let mut matches = 0;
    let mut matched_ns = 0;
    for (_, ns) in weights.iter().filter(|(name, _)| included(name)) {
        matches += 1;
        matched_ns += ns;
    }
    let records = OUTPUTS.len();
    let omitted = weights.len() - matches;
    let total_ns = weights.values().sum::<u128>();
    // Every matched action in these known pairs is a remote hit except in
    // the cold receipt replay, where every candidate action ran locally.
    let (hits, hit_ns) = if remote_hits == 0 {
        (0, 0)
    } else {
        (matches, matched_ns)
    };
    json!({
        "schema": "forge-explain-weighted-v1",
        "reference": reference_report(weights, local),
        "candidate": {"records": records, "observed_remote_hit_records": remote_hits},
        "matched": {
            "actions": matches,
            "remote_hits": hits,
            "reference_execution_ns": matched_ns.to_string(),
            "remote_hit_reference_execution_ns": hit_ns.to_string()
        },
        "matched_reference_time_coverage_ppm": (total_ns > 0)
            .then(|| (matched_ns * 1_000_000 / total_ns) as u64),
        "matched_weighted_remote_hit_rate_ppm": (matched_ns > 0)
            .then(|| (hit_ns * 1_000_000 / matched_ns) as u64),
        "unmatched_eligible_reference_actions": {
            "no_candidate_key": 0,
            "ambiguous_candidate": 0,
            "invalid_candidate_evidence": 0,
            "changed_action": if matches!(exclude, Exclude::Edited) { omitted } else { 0 },
            "unknown_candidate_outcome": if matches!(exclude, Exclude::Unknown(_)) { omitted } else { 0 }
        }
    })
}

pub(super) fn reference_report(weights: &Weights, local: bool) -> Value {
    json!({
        "records": OUTPUTS.len(),
        "eligible_actions": weights.len(),
        "eligible_execution_ns": weights.values().sum::<u128>().to_string(),
        "excluded_records": {
            "unkeyed": 0,
            "duplicate_key": 0,
            "not_local_execution": if local { 0 } else { OUTPUTS.len() },
            "invalid_evidence": 0,
            "ambiguous_digest": 0,
            "ambiguous_output": 0,
            "missing_positive_duration": if local { OUTPUTS.len() - weights.len() } else { 0 },
        }
    })
}

fn expect_exact(case: &str, actual: &Value, expected: &Value) -> Result<()> {
    if actual != expected {
        return Err(format!(
            "{case}: weighted report differs\nexpected {expected}\nactual {actual}"
        ));
    }
    Ok(())
}
