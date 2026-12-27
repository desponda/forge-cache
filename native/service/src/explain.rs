//! Offline comparison for completed Bazel 7 `--execution_log_json_file` logs.
//! Match unique records by target label, mnemonic and sorted listed outputs.
//! Count exact canonical action digests only when both structural keys match
//! and each log contains a single claim on the digest hash.
//! An absent label can match only another unlabeled record. Absent evidence
//! remains unknown because these logs do not cover every analyzed action.
//! Only recorded fields are evidence. Cache lookup and upload outcomes need
//! separate observations. Command and environment values stay out of reports.
use std::{fmt::Write as _, path::Path};

#[path = "explain/input.rs"]
mod input;
use input::{Action, Key, Log, Outcome, Selection};

const REPORT_LIMIT: usize = 32 * 1024;
const ROW_LIMIT: usize = 48;
const PATH_LIMIT: usize = 4;
const OUTPUT_PREVIEW: usize = 3;

pub(crate) fn run(args: &[String]) -> Result<String, String> {
    match args {
        [flag, hash, size, before, after] if flag == "--output" => {
            output::compare(hash, size, Path::new(before), Path::new(after))
        }
        [flag, reference, candidate] if flag == "--weighted" => {
            weighted::compare(Path::new(reference), Path::new(candidate))
        }
        [flag, ..] if flag == "--weighted" => {
            Err("usage: forge-service explain --weighted REFERENCE.json CANDIDATE.json".into())
        }
        [flag, logs @ ..] if flag == "--weighted-compare" => {
            let (logs, as_html) = match logs.split_last() {
                Some((format, rest)) if format == "--html" => (rest, true),
                _ => (logs, false),
            };
            match logs {
                [reference, baseline, candidate] if logs.iter().all(|arg| arg != "--html") =>
                    weighted::paired::compare(Path::new(reference), Path::new(baseline), Path::new(candidate), as_html),
                _ => Err("usage: forge-service explain --weighted-compare REFERENCE.json BASELINE.json CANDIDATE.json [--html]".into()),
            }
        }
        [before, after] => compare(Path::new(before), Path::new(after)),
        [flag, ..] if flag == "--output" => {
            Err("usage: forge-service explain --output SHA256 SIZE BEFORE.json AFTER.json".into())
        }
        _ => Err("usage: forge-service explain BEFORE.json AFTER.json".into()),
    }
}

fn compare(before: &Path, after: &Path) -> Result<String, String> {
    let before = input::read(before, Selection::All).map_err(|e| format!("before log: {e}"))?;
    let after = input::read(after, Selection::All).map_err(|e| format!("after log: {e}"))?;
    Ok(report(&before, &after))
}

#[derive(Default)]
struct Findings {
    matched: usize,
    action_identities: usize,
    changed: usize,
    incomplete: usize,
    before_only: usize,
    after_only: usize,
    ambiguous: usize,
    omitted: usize,
    input_changes: Vec<String>,
    other_details: Vec<String>,
}

fn preview(text: &str) -> String {
    let end = text.char_indices().nth(100).map(|(index, _)| index);
    match end {
        Some(end) => format!("{:?}…", &text[..end]),
        None => format!("{text:?}"),
    }
}

fn note(findings: &mut Findings, key: &Key, message: &str, input_changed: bool) {
    let details = if input_changed {
        &mut findings.input_changes
    } else {
        &mut findings.other_details
    };
    if details.len() == ROW_LIMIT {
        findings.omitted += 1;
        return;
    }
    let outputs = key
        .outputs
        .iter()
        .take(OUTPUT_PREVIEW)
        .map(|path| preview(path))
        .collect::<Vec<_>>()
        .join(", ");
    let rest = key.outputs.len().saturating_sub(OUTPUT_PREVIEW);
    let row = format!(
        "{} {} outputs {outputs}{}: {message}\n",
        key.target
            .as_deref()
            .map_or_else(|| "(target unrecorded)".into(), preview),
        preview(&key.mnemonic),
        if rest == 0 {
            String::new()
        } else {
            format!(" (+{rest} more)")
        },
    );
    details.push(row);
}

fn compare_field<T: Eq>(
    before: Option<&T>,
    after: Option<&T>,
    field: &'static str,
    changed: &mut Vec<&'static str>,
    unknown: &mut Vec<&'static str>,
) {
    match (before, after) {
        (Some(a), Some(b)) if a != b => changed.push(field),
        (Some(_), Some(_)) => {}
        _ => unknown.push(field),
    }
}

#[derive(Default)]
struct Inputs<'a> {
    count: usize,
    unknown: usize,
    paths: Vec<(&'a str, &'static str)>,
}

impl<'a> Inputs<'a> {
    fn record(&mut self, path: &'a str, kind: &'static str, limit: usize) {
        self.count += 1;
        if self.paths.len() < limit {
            self.paths.push((path, kind));
        }
    }
}

fn compare_inputs<'a>(before: &'a Action, after: &'a Action, limit: usize) -> Option<Inputs<'a>> {
    let (before, after) = (before.inputs.as_ref()?, after.inputs.as_ref()?);
    let mut diff = Inputs::default();
    for (path, prior) in before {
        match (prior, after.get(path)) {
            (_, None) => diff.record(path, "removed", limit),
            (Some(prior), Some(Some(next))) if prior != next => diff.record(path, "changed", limit),
            (Some(_), Some(Some(_))) => {}
            _ => diff.unknown += 1,
        }
    }
    for path in after.keys().filter(|path| !before.contains_key(*path)) {
        diff.record(path, "added", limit);
    }
    Some(diff)
}

fn observations(action: &Action) -> String {
    let runner = action.runner.unwrap_or("unknown");
    let cacheable = match action.cacheable {
        Some(true) => "yes",
        Some(false) => "no",
        None => "unknown",
    };
    let hit = match action.hit {
        Some(true) => "true",
        Some(false) => "false",
        None => "unknown",
    };
    format!("runner={runner}, cacheable={cacheable}, logged cacheHit={hit}")
}

fn outcomes(log: &Log) -> String {
    Outcome::LABELS
        .into_iter()
        .zip(log.outcomes)
        .map(|(label, count)| format!("{label}: {count}"))
        .collect::<Vec<_>>()
        .join(" | ")
}

fn matched(findings: &mut Findings, key: &Key, before: &Action, after: &Action) {
    findings.matched += 1;
    let mut changed = Vec::new();
    let mut unknown = Vec::new();
    compare_field(
        before.command.as_ref(),
        after.command.as_ref(),
        "command",
        &mut changed,
        &mut unknown,
    );
    compare_field(
        before.env.as_ref(),
        after.env.as_ref(),
        "environment",
        &mut changed,
        &mut unknown,
    );
    let inputs = compare_inputs(before, after, PATH_LIMIT);
    if inputs.as_ref().is_none_or(|diff| diff.unknown != 0) {
        unknown.push("input evidence");
    }
    let changed_inputs = inputs.as_ref().map_or(0, |diff| diff.count);
    let same = changed.is_empty() && changed_inputs == 0;
    findings.changed += usize::from(!same);
    findings.incomplete += usize::from(!unknown.is_empty());
    if same
        && unknown.is_empty()
        && before.cacheable == Some(true)
        && after.cacheable == Some(true)
        && before.hit == Some(true)
        && after.hit == Some(true)
        && before.runner == after.runner
    {
        return;
    }

    let mut message = if same {
        "no differences in comparable action fields".into()
    } else {
        "changed".to_owned()
    };
    if !changed.is_empty() {
        let _ = write!(message, " {}", changed.join(", "));
    }
    if let Some(diff) = inputs.filter(|diff| diff.count != 0) {
        let _ = write!(message, " | {} input path(s)", diff.count);
        for (path, kind) in diff.paths {
            let _ = write!(message, ", {kind} {}", preview(path));
        }
    }
    if !unknown.is_empty() {
        let _ = write!(message, " | unknown {}", unknown.join(", "));
    }
    let _ = write!(
        message,
        " | [{}] → [{}]",
        observations(before),
        observations(after)
    );
    note(findings, key, &message, changed_inputs != 0);
}

fn report(before: &Log, after: &Log) -> String {
    let mut findings = Findings::default();
    for (key, prior) in &before.actions {
        match (prior.as_ref(), after.actions.get(key)) {
            (Some(prior), Some(Some(next))) => {
                if let Some(digest) = &prior.digest
                    && next.digest.as_ref() == Some(digest)
                    && before.digest_claims.is_unique(digest)
                    && after.digest_claims.is_unique(digest)
                {
                    findings.action_identities += 1;
                }
                matched(&mut findings, key, prior, next);
            }
            (Some(prior), None) => {
                findings.before_only += 1;
                note(
                    &mut findings,
                    key,
                    &format!("observed in before only | {}", observations(prior)),
                    false,
                );
            }
            _ => {
                findings.ambiguous += 1;
                note(
                    &mut findings,
                    key,
                    "ambiguous identity (multiple records)",
                    false,
                );
            }
        }
    }
    for (key, action) in after
        .actions
        .iter()
        .filter(|(key, _)| !before.actions.contains_key(*key))
    {
        if let Some(action) = action {
            findings.after_only += 1;
            note(
                &mut findings,
                key,
                &format!("observed in after only | {}", observations(action)),
                false,
            );
        } else {
            findings.ambiguous += 1;
            note(
                &mut findings,
                key,
                "ambiguous identity (multiple records)",
                false,
            );
        }
    }
    let mut details = String::new();
    let mut shown = 0;
    for row in findings
        .input_changes
        .into_iter()
        .chain(findings.other_details)
    {
        if shown < ROW_LIMIT && details.len() + row.len() <= REPORT_LIMIT - 1024 {
            details.push_str(&row);
            shown += 1;
        } else {
            findings.omitted += 1;
        }
    }
    format!(
        "Bazel spawn log comparison\n\
         After outcomes | {}\n\
         Before outcomes | {}\n\
         Records before/after: {}/{} | unkeyed: {}/{} | explicitly noncacheable: {}/{}\n\
         Keys matched: {} | changed: {} | incomplete evidence: {} | ambiguous: {} | before only: {} | after only: {}\n\
         Action identities matched: {}\n\
         Remote lookup and upload outcomes require separate evidence.\n{}\
         Detail rows omitted: {}\n",
        outcomes(after),
        outcomes(before),
        before.records,
        after.records,
        before.unkeyed,
        after.unkeyed,
        before.noncacheable,
        after.noncacheable,
        findings.matched,
        findings.changed,
        findings.incomplete,
        findings.ambiguous,
        findings.before_only,
        findings.after_only,
        findings.action_identities,
        details,
        findings.omitted,
    )
}

#[path = "explain/output.rs"]
mod output;

#[path = "explain/weighted.rs"]
mod weighted;

#[cfg(test)]
#[path = "explain/tests.rs"]
mod tests;
