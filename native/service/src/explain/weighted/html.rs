//! Render aggregate timing evidence without reading any raw log fields.
use super::{Comparison, MatchStats, Matched, ppm};
use std::fmt::{self, Write as _};

const CSS: &str = include_str!("../../economics/report.css");

pub(super) fn render(
    stats: &Comparison,
    baseline_observed: usize,
    candidate_observed: usize,
) -> Result<String, fmt::Error> {
    let mut out = String::new();
    let reference = &stats.reference;
    let paired = &stats.paired_baseline;
    let coverage = percent(paired.ns, reference.ns);
    let delta = stats.delta_ns().map_or_else(
        || "Unknown".into(),
        |ns| {
            let sign = match ns.cmp(&0) {
                std::cmp::Ordering::Less => "−",
                std::cmp::Ordering::Greater => "+",
                std::cmp::Ordering::Equal => "",
            };
            format!("{sign}{}", duration(ns.unsigned_abs()))
        },
    );
    writeln!(
        out,
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Paired cache hits · Kiln</title>
<style>{CSS}</style>
</head>
<body>
<header><div class="shell">
<p class="brand">Kiln</p>
<h1>Paired cache hits</h1>
<p>Hit weight uses recorded local execution time from one reference log.</p>
</div></header>
<main class="shell">
<section class="delta" aria-labelledby="paired-change">
<div><h2 id="paired-change">Paired remote hit time change</h2><p><b>{delta}</b></p></div>
<p class="exact">Candidate minus baseline on actions matched in both logs</p>
</section>
<dl class="scope">
<div><dt>Eligible reference</dt><dd>{}</dd></div>
<div><dt>Paired coverage</dt><dd>{coverage} · {}</dd></div>
<div><dt>Unpaired reference time</dt><dd>{}</dd></div>
</dl>
<div class="windows">"#,
        cohort(reference.ns, reference.actions),
        cohort(paired.ns, paired.actions),
        cohort(reference.ns - paired.ns, reference.actions - paired.actions),
    )?;
    arm(
        &mut out,
        "Baseline",
        &stats.baseline,
        &stats.paired_baseline,
        reference.actions,
        baseline_observed,
    )?;
    arm(
        &mut out,
        "Candidate",
        &stats.candidate,
        &stats.paired_candidate,
        reference.actions,
        candidate_observed,
    )?;
    writeln!(
        out,
        r#"</div>
<p class="period">Unmatched actions lack comparable evidence in that log. Remote hit markers require a matching action before they earn weight. Build elapsed time and spend require separate measurements.</p>
</main></body></html>"#
    )?;
    Ok(out)
}

fn arm(
    out: &mut String,
    label: &str,
    stats: &MatchStats,
    paired: &Matched,
    eligible_actions: usize,
    observed: usize,
) -> fmt::Result {
    let exclusions = &stats.excluded;
    let unmatched = eligible_actions - stats.matched.actions;
    writeln!(
        out,
        r#"<section class="window">
<h2>{label}</h2>
<dl class="metrics">
<div><dt>Paired remote hit time</dt><dd>{}</dd></div>
<div><dt>Paired weighted hit rate</dt><dd>{}</dd></div>
</dl>
<h3>Unmatched eligible actions · {unmatched}</h3>
<dl class="details">
<div><dt>No matching action record</dt><dd>{}</dd></div>
<div><dt>Ambiguous action</dt><dd>{}</dd></div>
<div><dt>Incomplete or failed action evidence</dt><dd>{}</dd></div>
<div><dt>Changed action</dt><dd>{}</dd></div>
<div><dt>Unknown outcome</dt><dd>{}</dd></div>
</dl>
<h3>Recorded outcomes</h3>
<dl class="details">
<div><dt>Remote hit markers in log</dt><dd>{observed}</dd></div>
<div><dt>Verified remote hits in paired cohort</dt><dd>{}</dd></div>
<div><dt>Reference time on other paired outcomes</dt><dd>{}</dd></div>
</dl>
</section>"#,
        duration(paired.hit_ns),
        percent(paired.hit_ns, paired.ns),
        exclusions.no_candidate_key,
        exclusions.ambiguous_candidate,
        exclusions.invalid_candidate_evidence,
        exclusions.changed_action,
        exclusions.unknown_candidate_outcome,
        paired.hits,
        duration(paired.ns - paired.hit_ns),
    )
}

fn percent(part: u128, total: u128) -> String {
    ppm(part, total).map_or_else(
        || "Unknown".into(),
        |value| format!("{}%", decimal(value.into(), 10_000, 4)),
    )
}

fn duration(ns: u128) -> String {
    format!("{} s", decimal(ns, 1_000_000_000, 9))
}

fn cohort(ns: u128, actions: usize) -> String {
    let noun = if actions == 1 { "action" } else { "actions" };
    format!("{} across {actions} {noun}", duration(ns))
}

fn decimal(value: u128, scale: u128, digits: usize) -> String {
    let whole = value / scale;
    let fraction = value % scale;
    if fraction == 0 {
        return whole.to_string();
    }
    let fraction = format!("{fraction:0digits$}");
    format!("{whole}.{}", fraction.trim_end_matches('0'))
}
