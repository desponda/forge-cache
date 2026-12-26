use super::{MatchStats, Matched, ReferenceStats, Sample, candidate_observations, load, ppm};
use serde_json::{Value, json};
use std::path::Path;

pub(in crate::explain) fn compare(
    reference: &Path,
    baseline: &Path,
    candidate: &Path,
) -> Result<String, String> {
    let reference = load(reference, "reference")?;
    let baseline = load(baseline, "baseline")?;
    let candidate = load(candidate, "candidate")?;
    Ok(format!("{}\n", report(&reference, &baseline, &candidate)))
}

pub(super) fn report(reference: &Sample, baseline: &Sample, candidate: &Sample) -> Value {
    let mut eligibility = ReferenceStats::default();
    let mut baseline_stats = MatchStats::default();
    let mut candidate_stats = MatchStats::default();
    let mut paired_baseline = Matched::default();
    let mut paired_candidate = Matched::default();
    for (key, row) in reference
        .actions
        .iter()
        .filter_map(|(key, row)| Some((key, row.as_ref()?)))
    {
        let Some(ns) = eligibility.observe(reference, key, row) else {
            continue;
        };
        let baseline_outcome = baseline_stats.observe(baseline, key, row, ns);
        let candidate_outcome = candidate_stats.observe(candidate, key, row, ns);
        if let (Some(baseline), Some(candidate)) = (baseline_outcome, candidate_outcome) {
            paired_baseline.record(ns, baseline);
            paired_candidate.record(ns, candidate);
        }
    }

    json!({
        "schema": "forge-explain-weighted-comparison-v1",
        "reference": eligibility.json(reference),
        "baseline": side(baseline, &baseline_stats, eligibility.ns),
        "candidate": side(candidate, &candidate_stats, eligibility.ns),
        "paired": {
            "actions": paired_baseline.actions,
            "reference_execution_ns": paired_baseline.ns.to_string(),
            "reference_time_coverage_ppm": ppm(paired_baseline.ns, eligibility.ns),
            "baseline": paired_side(&paired_baseline),
            "candidate": paired_side(&paired_candidate),
            "candidate_minus_baseline_remote_hit_reference_execution_ns": signed_delta(&paired_baseline, &paired_candidate),
        },
    })
}

fn side(sample: &Sample, stats: &MatchStats, eligible_ns: u128) -> Value {
    let matched = &stats.matched;
    json!({
        "observations": candidate_observations(sample),
        "matched": matched.json(),
        "matched_reference_time_coverage_ppm": ppm(matched.ns, eligible_ns),
        "matched_weighted_remote_hit_rate_ppm": ppm(matched.hit_ns, matched.ns),
        "verified_remote_hit_reference_time_share_ppm": ppm(matched.hit_ns, eligible_ns),
        "unmatched_eligible_reference_actions": stats.exclusions(),
    })
}

fn paired_side(matched: &Matched) -> Value {
    json!({
        "remote_hits": matched.hits,
        "remote_hit_reference_execution_ns": matched.hit_ns.to_string(),
        "non_remote_hit_reference_execution_ns": (matched.ns - matched.hit_ns).to_string(),
        "weighted_remote_hit_rate_ppm": ppm(matched.hit_ns, matched.ns),
    })
}

fn signed_delta(baseline: &Matched, candidate: &Matched) -> Option<String> {
    (baseline.ns != 0).then(|| {
        let sign = if candidate.hit_ns < baseline.hit_ns {
            "-"
        } else {
            ""
        };
        format!("{sign}{}", candidate.hit_ns.abs_diff(baseline.hit_ns))
    })
}
