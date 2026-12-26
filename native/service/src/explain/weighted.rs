use super::input::{self, Key, Outcome};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    path::Path,
};

const NANOS_PER_SECOND: u128 = 1_000_000_000;
const MAX_SECONDS: u64 = 315_576_000_000;
const OUTPUT_CLAIM_LIMIT: usize = 100_000;

struct Action {
    digest: Option<(String, u64)>,
    evidence: Option<[u8; 32]>,
    outcome: Outcome,
    execution_ns: Option<u128>,
}

#[derive(Default)]
struct Sample {
    actions: BTreeMap<Key, Option<Action>>,
    digest_counts: BTreeMap<String, usize>,
    repeated_output_claims: BTreeMap<String, bool>,
    records: usize,
    unkeyed: usize,
    duplicate_key_records: usize,
    remote_hit_records: usize,
}

impl Sample {
    fn has_unique_outputs(&self, key: &Key) -> bool {
        key.outputs
            .iter()
            .all(|path| self.repeated_output_claims.get(path) == Some(&false))
    }
}

pub(crate) fn compare(reference: &Path, candidate: &Path) -> Result<String, String> {
    let load = |path| parse(&input::read_text(path)?);
    let reference = load(reference).map_err(|e| format!("reference log: {e}"))?;
    let candidate = load(candidate).map_err(|e| format!("candidate log: {e}"))?;
    Ok(format!("{}\n", report(&reference, &candidate)))
}

fn decimal(raw: &str) -> Option<u64> {
    if !raw.bytes().all(|byte| byte.is_ascii_digit()) || (raw.len() > 1 && raw.starts_with('0')) {
        return None;
    }
    raw.parse().ok()
}

fn duration_ns(value: &Value) -> Option<u128> {
    let raw = value.as_str()?.strip_suffix('s')?;
    let (seconds, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    let seconds = decimal(seconds).filter(|&sec| sec <= MAX_SECONDS)?;
    let nanos = if fraction.is_empty() && !raw.contains('.') {
        0
    } else {
        if !matches!(fraction.len(), 3 | 6 | 9)
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        fraction.parse::<u64>().ok()? * 10_u64.pow(9 - fraction.len() as u32)
    };
    let duration = u128::from(seconds) * NANOS_PER_SECOND + u128::from(nanos);
    (duration != 0).then_some(duration)
}

fn parse(text: &str) -> Result<Sample, String> {
    let mut sample = Sample::default();
    let mut output_claims = 0;
    sample.records = input::scan(text, |row| {
        // Even an unusable spawn can compete for a declared output.
        for path in row["listedOutputs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|path| !path.is_empty())
        {
            output_claims += 1;
            if output_claims > OUTPUT_CLAIM_LIMIT {
                return Err("execution log exceeds 100000 declared output claims".into());
            }
            sample
                .repeated_output_claims
                .entry(path.to_owned())
                .and_modify(|repeated| *repeated = true)
                .or_default();
        }
        let outcome = Outcome::from_log(row["runner"].as_str(), row.get("cacheHit"));
        sample.remote_hit_records += usize::from(matches!(outcome, Outcome::RemoteHit));

        // Count repeated hash bytes even when a row lacks a key or spells its
        // digest incorrectly. Only canonical lowercase evidence can be scored.
        let raw = &row["digest"];
        let hash = raw["hash"]
            .as_str()
            .filter(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()));
        if let Some(hash) = hash {
            *sample
                .digest_counts
                .entry(hash.to_ascii_lowercase())
                .or_default() += 1;
        }
        let Some(key) = input::key(&row) else {
            sample.unkeyed += 1;
            return Ok(());
        };
        let slot = match sample.actions.entry(key) {
            Entry::Occupied(mut prior) => {
                sample.duplicate_key_records += 1 + usize::from(prior.insert(None).is_some());
                return Ok(());
            }
            Entry::Vacant(slot) => slot,
        };
        let digest = hash
            .filter(|hash| input::sha256(hash))
            .zip(
                raw["sizeBytes"]
                    .as_str()
                    .and_then(decimal)
                    .filter(|&size| size > 0 && size <= i64::MAX as u64),
            )
            .filter(|_| raw["hashFunctionName"] == "SHA256")
            .map(|(hash, size)| (hash.to_owned(), size));
        let eligible = row["status"] == ""
            && row["exitCode"].as_i64() == Some(0)
            && ["remotable", "cacheable", "remoteCacheable"]
                .into_iter()
                .all(|field| row[field] == true);
        slot.insert(Some(Action {
            digest,
            evidence: eligible.then(|| input::timing_identity(&row)).flatten(),
            outcome,
            execution_ns: duration_ns(&row["metrics"]["executionWallTime"]),
        }));
        Ok(())
    })?;
    Ok(sample)
}

#[derive(Default)]
struct ReferenceExclusions {
    not_local: usize,
    invalid_evidence: usize,
    ambiguous_digest: usize,
    ambiguous_output: usize,
    missing_positive_duration: usize,
}

#[derive(Default)]
struct MatchExclusions {
    no_candidate_key: usize,
    ambiguous_candidate: usize,
    invalid_candidate_evidence: usize,
    changed_action: usize,
    unknown_candidate_outcome: usize,
}

fn ppm(numerator: u128, denominator: u128) -> Option<u64> {
    // At most 32768 durations, each bounded by MAX_SECONDS.
    (denominator != 0).then(|| (numerator * 1_000_000 / denominator) as u64)
}

fn report(reference: &Sample, candidate: &Sample) -> Value {
    let mut eligible = 0;
    let mut eligible_ns = 0;
    let mut matched = 0;
    let mut matched_ns = 0;
    let mut hits = 0;
    let mut hits_ns = 0;
    let mut reference_excluded = ReferenceExclusions::default();
    let mut excluded = MatchExclusions::default();
    for (key, prior) in reference
        .actions
        .iter()
        .filter_map(|(key, row)| Some((key, row.as_ref()?)))
    {
        if !matches!(prior.outcome, Outcome::LocalExecution) {
            reference_excluded.not_local += 1;
            continue;
        }
        let (Some(digest), Some(evidence)) = (&prior.digest, prior.evidence) else {
            reference_excluded.invalid_evidence += 1;
            continue;
        };
        if reference.digest_counts[&digest.0] != 1 {
            reference_excluded.ambiguous_digest += 1;
            continue;
        }
        if !reference.has_unique_outputs(key) {
            reference_excluded.ambiguous_output += 1;
            continue;
        }
        let Some(duration) = prior.execution_ns else {
            reference_excluded.missing_positive_duration += 1;
            continue;
        };
        eligible += 1;
        eligible_ns += duration;

        let Some(next) = candidate.actions.get(key) else {
            excluded.no_candidate_key += 1;
            continue;
        };
        let Some(next) = next else {
            excluded.ambiguous_candidate += 1;
            continue;
        };
        if !candidate.has_unique_outputs(key) {
            excluded.ambiguous_candidate += 1;
            continue;
        }
        let (Some(next_digest), Some(next_evidence)) = (&next.digest, next.evidence) else {
            excluded.invalid_candidate_evidence += 1;
            continue;
        };
        if candidate.digest_counts[&next_digest.0] != 1 {
            excluded.ambiguous_candidate += 1;
            continue;
        }
        if next_digest != digest || next_evidence != evidence {
            excluded.changed_action += 1;
            continue;
        }
        if matches!(next.outcome, Outcome::Unknown) {
            excluded.unknown_candidate_outcome += 1;
            continue;
        }
        matched += 1;
        matched_ns += duration;
        if matches!(next.outcome, Outcome::RemoteHit) {
            hits += 1;
            hits_ns += duration;
        }
    }

    json!({
        "schema": "forge-explain-weighted-v1",
        "reference": {
            "records": reference.records,
            "eligible_actions": eligible,
            "eligible_execution_ns": eligible_ns.to_string(),
            "excluded_records": {
                "unkeyed": reference.unkeyed,
                "duplicate_key": reference.duplicate_key_records,
                "not_local_execution": reference_excluded.not_local,
                "invalid_evidence": reference_excluded.invalid_evidence,
                "ambiguous_digest": reference_excluded.ambiguous_digest,
                "ambiguous_output": reference_excluded.ambiguous_output,
                "missing_positive_duration": reference_excluded.missing_positive_duration,
            }
        },
        "candidate": {
            "records": candidate.records,
            "observed_remote_hit_records": candidate.remote_hit_records,
        },
        "matched": {
            "actions": matched,
            "remote_hits": hits,
            "reference_execution_ns": matched_ns.to_string(),
            "remote_hit_reference_execution_ns": hits_ns.to_string(),
        },
        "matched_reference_time_coverage_ppm": ppm(matched_ns, eligible_ns),
        "matched_weighted_remote_hit_rate_ppm": ppm(hits_ns, matched_ns),
        "unmatched_eligible_reference_actions": {
            "no_candidate_key": excluded.no_candidate_key,
            "ambiguous_candidate": excluded.ambiguous_candidate,
            "invalid_candidate_evidence": excluded.invalid_candidate_evidence,
            "changed_action": excluded.changed_action,
            "unknown_candidate_outcome": excluded.unknown_candidate_outcome,
        }
    })
}

#[cfg(test)]
#[path = "weighted/tests.rs"]
mod tests;
