//! Standalone economics report over validated windows, with no live lookups.
use super::{Report, comparison::Delta, formatted_ratio};
use std::{
    fmt::{self, Write as _},
    io::{self, Write},
};

const CSS: &str = include_str!("report.css");

pub(super) fn write_report(
    out: &mut impl Write,
    baseline: &Report,
    comparison: Option<(&Report, Option<&Delta>)>,
) -> io::Result<()> {
    write!(
        out,
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Cache economics · Kiln</title>
<style>{CSS}</style>
</head>
<body>
<header><div class="shell"><p class="brand">Kiln</p><h1>Cache economics</h1><p>Operator-supplied measurements · Missing inputs leave related totals and rates unknown.</p></div></header>
<main class="shell">
"#
    )?;
    if let Some(scope) = &baseline.scope {
        definitions(
            out,
            "scope",
            &[
                ("Corpus", scope.corpus_id.clone()),
                ("Client profile", scope.client_profile.clone()),
                ("Acknowledgements", scope.acknowledgements.to_string()),
            ],
        )?;
    }
    if let Some((_, delta)) = comparison {
        let (direction, change, exact) = match delta {
            Some(d) => (
                if d.negative {
                    "Lower cost"
                } else if d.numerator == 0 {
                    "No change"
                } else {
                    "Higher cost"
                },
                money(d.numerator, d.denominator, &baseline.currency),
                d.text(),
            ),
            None => (
                "Not comparable",
                "Unknown".to_string(),
                "Unknown".to_string(),
            ),
        };
        writeln!(
            out,
            r#"<section class="delta" aria-labelledby="delta-heading"><div><h2 id="delta-heading">Change per successful build</h2><p><b>{}</b> <span>{direction}</span></p></div><div class="exact">Candidate minus baseline<p><strong>{}</strong> {} micros per successful build</p></div></section>"#,
            Escaped(&change),
            Escaped(&exact),
            Escaped(&baseline.currency),
        )?;
    }
    writeln!(out, r#"<div class="windows">"#)?;
    if let Some((candidate, _)) = comparison {
        window(out, "Baseline", baseline)?;
        window(out, "Candidate", candidate)?;
    } else {
        window(out, "Measurement window", baseline)?;
    }
    writeln!(out, "</div></main></body></html>")
}

// Round a nonnegative amount to the nearest micro for display only.
// Compare against the complement so even a product of two u64 denominators fits.
pub(super) fn money(n: u128, d: u128, currency: &str) -> String {
    if d == 0 {
        return "Unknown".into();
    }
    if n != 0 && n < d {
        return format!("< {currency} 0.000001");
    }
    let amount = n / d + u128::from(n % d >= d - n % d);
    let decimals = format!("{:06}", amount % 1_000_000);
    let digits = decimals.trim_end_matches('0').len().max(2);
    format!("{currency} {}.{}", amount / 1_000_000, &decimals[..digits])
}

fn window(out: &mut impl Write, label: &str, report: &Report) -> io::Result<()> {
    let bytes = &report.bytes;
    let spend = &report.spend;
    let currency = &report.currency;
    let amount = |value: Option<u64>| {
        value.map_or_else(|| "Unknown".into(), |n| money(n.into(), 1, currency))
    };
    let (estimate, estimate_coverage) = report.estimate.as_ref().map_or_else(
        || ("Unknown".into(), "Unknown".into()),
        |estimate| {
            (
                amount(Some(estimate.micros)),
                format!(
                    "{} of {} successful builds",
                    estimate.covered_successes, report.successes
                ),
            )
        },
    );
    writeln!(
        out,
        r#"<section class="window"><h2>{}</h2><p class="period">{} to {} Unix seconds · {} s elapsed</p>"#,
        Escaped(label),
        report.start,
        report.end,
        report.duration_seconds,
    )?;
    let cost = spend.total.map_or_else(
        || "Unknown".into(),
        |n| money(n.into(), report.successes.into(), currency),
    );
    let exact_rate = formatted_ratio(spend.total, Some(report.successes)).map_or_else(
        || "Unknown".into(),
        |rate| format!("{rate} {currency} micros"),
    );
    let writes = formatted_ratio(bytes.device, bytes.logical).unwrap_or_else(|| "Unknown".into());
    definitions(
        out,
        "metrics",
        &[
            ("Cost per successful build", cost),
            ("Device bytes per accepted logical byte", writes),
        ],
    )?;
    writeln!(out, "<h3>Build outcomes</h3>")?;
    definitions(
        out,
        "details",
        &[
            ("Successful builds", report.successes.to_string()),
            ("Failed attempts", report.failures.to_string()),
            ("Build attempts", report.attempts.to_string()),
            ("Actual spend per successful build", exact_rate),
        ],
    )?;
    writeln!(out, "<h3>Spend</h3>")?;
    definitions(
        out,
        "details",
        &[
            ("Actual spend", amount(spend.total)),
            ("Worker spend", amount(spend.worker)),
            ("Cache spend", amount(spend.cache)),
            ("Included repair cost", amount(spend.repair)),
            ("Included location cost", amount(spend.location)),
        ],
    )?;
    writeln!(out, "<h3>Storage and network</h3>")?;
    let dedup = formatted_ratio(bytes.logical, bytes.unique)
        .map_or_else(|| "Unknown".into(), |x| format!("{x}×"));
    let cross_share = bytes
        .cross_zone
        .zip(bytes.traffic)
        .filter(|(_, total)| *total > 0)
        .map_or_else(
            || "Unknown".into(),
            |(cross, total)| {
                let tenths = (u128::from(cross) * 1000 + u128::from(total) / 2) / u128::from(total);
                format!("{}.{:01}%", tenths / 10, tenths % 10)
            },
        );
    definitions(
        out,
        "details",
        &[
            ("Logical to unique ingest", dedup),
            ("Unique ingest bytes", counter(bytes.unique)),
            ("Replicated payload bytes", counter(bytes.replicated)),
            ("Accepted logical bytes", counter(bytes.logical)),
            ("Device bytes written", counter(bytes.device)),
            ("Local traffic bytes", counter(bytes.local)),
            ("Cross-zone traffic bytes", counter(bytes.cross_zone)),
            ("Cross-zone share", cross_share),
        ],
    )?;
    writeln!(out, "<h3>Estimated benefit</h3>")?;
    definitions(
        out,
        "details",
        &[
            ("Avoided compute estimate", estimate),
            ("Estimate coverage", estimate_coverage),
        ],
    )?;
    writeln!(out, "</section>")
}

fn counter(value: Option<u64>) -> String {
    value.map_or_else(|| "Unknown".into(), |n| n.to_string())
}

fn definitions(out: &mut impl Write, class: &str, entries: &[(&str, String)]) -> io::Result<()> {
    writeln!(out, r#"<dl class="{}">"#, Escaped(class))?;
    for (term, value) in entries {
        writeln!(
            out,
            "<div><dt>{}</dt><dd>{}</dd></div>",
            Escaped(term),
            Escaped(value),
        )?;
    }
    writeln!(out, "</dl>")
}

struct Escaped<'a>(&'a str);

impl fmt::Display for Escaped<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        for character in self.0.chars() {
            match character {
                '&' => out.write_str("&amp;")?,
                '<' => out.write_str("&lt;")?,
                '>' => out.write_str("&gt;")?,
                '"' => out.write_str("&quot;")?,
                '\'' => out.write_str("&#39;")?,
                _ => out.write_char(character)?,
            }
        }
        Ok(())
    }
}
