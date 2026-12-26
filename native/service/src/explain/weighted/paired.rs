use super::{MatchStats, Matched, ReferenceStats, Sample, candidate_observations, load, ppm};
use serde_json::{Value, json};
use std::path::Path;

#[path = "html.rs"]
mod html;

pub(in crate::explain) fn compare(
    reference: &Path,
    baseline: &Path,
    candidate: &Path,
    as_html: bool,
) -> Result<String, String> {
    let reference = load(reference, "reference")?;
    let baseline = load(baseline, "baseline")?;
    let candidate = load(candidate, "candidate")?;
    if as_html {
        html::render(
            &measure(&reference, &baseline, &candidate),
            baseline.remote_hit_records,
            candidate.remote_hit_records,
        )
        .map_err(|err| err.to_string())
    } else {
        Ok(format!("{}\n", report(&reference, &baseline, &candidate)))
    }
}

#[derive(Default)]
struct Comparison {
    reference: ReferenceStats,
    baseline: MatchStats,
    candidate: MatchStats,
    paired_baseline: Matched,
    paired_candidate: Matched,
}

impl Comparison {
    fn delta_ns(&self) -> Option<i128> {
        // A sum of at most 32,768 bounded durations fits in signed i128.
        (self.paired_baseline.ns != 0)
            .then(|| self.paired_candidate.hit_ns as i128 - self.paired_baseline.hit_ns as i128)
    }
}

fn measure(reference: &Sample, baseline: &Sample, candidate: &Sample) -> Comparison {
    let mut stats = Comparison::default();
    for (key, row) in reference
        .actions
        .iter()
        .filter_map(|(key, row)| Some((key, row.as_ref()?)))
    {
        let Some(ns) = stats.reference.observe(reference, key, row) else {
            continue;
        };
        let baseline_outcome = stats.baseline.observe(baseline, key, row, ns);
        let candidate_outcome = stats.candidate.observe(candidate, key, row, ns);
        if let (Some(baseline), Some(candidate)) = (baseline_outcome, candidate_outcome) {
            stats.paired_baseline.record(ns, baseline);
            stats.paired_candidate.record(ns, candidate);
        }
    }

    stats
}

pub(super) fn report(reference: &Sample, baseline: &Sample, candidate: &Sample) -> Value {
    let stats = measure(reference, baseline, candidate);
    let (paired_baseline, paired_candidate) = (&stats.paired_baseline, &stats.paired_candidate);
    json!({
        "schema": "forge-explain-weighted-comparison-v1",
        "reference": stats.reference.json(reference),
        "baseline": side(baseline, &stats.baseline, stats.reference.ns),
        "candidate": side(candidate, &stats.candidate, stats.reference.ns),
        "paired": {
            "actions": paired_baseline.actions,
            "reference_execution_ns": paired_baseline.ns.to_string(),
            "reference_time_coverage_ppm": ppm(paired_baseline.ns, stats.reference.ns),
            "baseline": paired_side(paired_baseline),
            "candidate": paired_side(paired_candidate),
            "candidate_minus_baseline_remote_hit_reference_execution_ns": stats.delta_ns().map(|ns| ns.to_string()),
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
