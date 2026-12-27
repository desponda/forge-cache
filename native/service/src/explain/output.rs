//! Explain one content-addressed output using only recorded spawn evidence.
use super::{Action, Key, Log, ROW_LIMIT, Selection, compare_inputs, input};
use serde_json::{Value, json};
use std::path::Path;

pub(crate) fn compare(
    hash: &str,
    size: &str,
    before: &Path,
    after: &Path,
) -> Result<String, String> {
    let output = selector(hash, size)?;
    let after = input::read(
        after,
        Selection::Output(input::CasDigest { hash, size: output }),
    )
    .map_err(|e| format!("after log: {e}"))?;
    let key = after
        .selected
        .as_ref()
        .ok_or("output digest not found in after log")?;
    let before =
        input::read(before, Selection::Prior(key)).map_err(|e| format!("before log: {e}"))?;
    let mut report = serde_json::to_string(&report(&before, &after, hash, output)?)
        .map_err(|e| e.to_string())?;
    report.push('\n');
    Ok(report)
}

fn selector(hash: &str, size: &str) -> Result<u64, String> {
    if !input::sha256(hash) {
        return Err("expected a lowercase SHA-256 output digest".into());
    }
    size.parse::<u64>()
        .ok()
        .filter(|n| *n <= i64::MAX as u64 && n.to_string() == size)
        .ok_or_else(|| "expected a canonical nonnegative output size".into())
}

fn producer<'a>(log: &'a Log, key: &Key, side: &str) -> Result<&'a Action, String> {
    match log.actions.get(key) {
        Some(Some(action)) => Ok(action),
        Some(None) => Err(format!("ambiguous action identity in {side} log")),
        None => Err(format!("matching action producer not found in {side} log")),
    }
}

fn report(before: &Log, after: &Log, hash: &str, size: u64) -> Result<Value, String> {
    let key = after
        .selected
        .as_ref()
        .ok_or("output digest not found in after log")?;
    let prior = producer(before, &key.key, "before")?;
    let next = producer(after, &key.key, "after")?;
    let digest = |action: &Action, path| {
        action.cas_inputs.get(path).map(|(hash, size)| {
            json!({
                "sha256": hash, "size": size.to_string(),
            })
        })
    };
    let identity = |log: &Log, producer: &Action| {
        log.digest_claims
            .identity(producer)
            .map(|(hash, size)| json!({"sha256": hash, "size": size.to_string()}))
    };
    let inputs = compare_inputs(prior, next, ROW_LIMIT);
    let changes: Vec<_> = inputs
        .iter()
        .flat_map(|inputs| &inputs.paths)
        .map(|&(path, kind)| {
            json!({
                "kind": kind, "before": digest(prior, path), "after": digest(next, path),
            })
        })
        .collect();
    let changed = |before: Option<[u8; 32]>, after: Option<[u8; 32]>| Some(before? != after?);
    Ok(json!({
        "schema": "forge-explain-output-v1",
        "before_action": identity(before, prior),
        "after_action": identity(after, next),
        "output": {"sha256": hash, "size": size.to_string()},
        "before_output": before.prior_output.as_ref().map(|(hash, size)| {
            json!({"sha256": hash, "size": size.to_string()})
        }),
        "output_changed": before.prior_output.as_ref().map(|(old_hash, old_size)| {
            old_hash != hash || *old_size != size
        }),
        "changed_inputs": inputs.as_ref().map(|diff| diff.count),
        "unknown_inputs": inputs.as_ref().map(|diff| diff.unknown),
        "omitted_changes": inputs.as_ref().map(|diff| diff.count - changes.len()),
        "changes": changes,
        "command_changed": changed(prior.command, next.command),
        "environment_changed": changed(prior.env, next.env),
    }))
}

#[cfg(test)]
#[path = "output_tests.rs"]
mod tests;
