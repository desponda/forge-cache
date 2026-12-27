//! Standalone economics report over validated windows, with no live lookups.
use super::{Report, comparison::Delta, devices::Devices, formatted_ratio};
use std::{
    fmt::{self, Write as _},
    io::{self, Write},
};

const CSS: &str = include_str!("report.css");
const DEVICE_STYLE: &str = r#"<style>
.device-slots { width: 100%; table-layout: fixed; border-collapse: collapse; margin-top: .75rem; font-size: .85rem; }
.device-slots caption { text-align: start; font-weight: 650; }
.device-slots th, .device-slots td { padding: .35rem .25rem; border-bottom: 1px solid #d8e3e9; overflow-wrap: anywhere; text-align: end; }
.device-slots thead th { background: #e0ebf0; color: #253f51; }
.device-slots th:first-child { width: 3em; text-align: start; }
.device-slots td { font-variant-numeric: tabular-nums; }
</style>"#;

pub(super) fn write_report(
    out: &mut impl Write,
    baseline: &Report,
    comparison: Option<(&Report, Option<&Delta>)>,
) -> io::Result<()> {
    let device_style = if baseline.device_io.is_some()
        || comparison.is_some_and(|(candidate, _)| candidate.device_io.is_some())
    {
        DEVICE_STYLE
    } else {
        ""
    };
    write!(
        out,
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Cache economics · Kiln</title>
<style>{CSS}</style>{device_style}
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
    if let Some(devices) = &report.device_io {
        device_io(out, report, devices)?;
    }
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

fn device_io(out: &mut impl Write, report: &Report, devices: &Devices) -> io::Result<()> {
    let io = &devices.total;
    let window_ms = report.duration_seconds.checked_mul(1000);
    let per_second = |count| device_ratio(count, Some(report.duration_seconds));
    let per_success = |count| device_ratio(Some(count), Some(report.successes));
    writeln!(
        out,
        r#"<h3>Device I/O</h3><p class="period">Totals cover the sampled devices. Data IOPS counts reads and writes.</p>"#,
    )?;
    definitions(
        out,
        "metrics",
        &[
            ("Writes per success", per_success(io.writes)),
            ("Data IOPS", per_second(io.reads.checked_add(io.writes))),
        ],
    )?;
    definitions(
        out,
        "details",
        &[
            ("Read IOPS", per_second(Some(io.reads))),
            ("Write IOPS", per_second(Some(io.writes))),
            ("Reads per success", per_success(io.reads)),
            ("Flushes", io.flushes.to_string()),
            ("Flushes per success", per_success(io.flushes)),
            (
                "Read await (ms)",
                device_ratio(Some(io.read_ms), Some(io.reads)),
            ),
            (
                "Write await (ms)",
                device_ratio(Some(io.write_ms), Some(io.writes)),
            ),
            (
                "Mean requests in flight",
                device_ratio(Some(io.weighted_ms), window_ms),
            ),
        ],
    )?;
    writeln!(
        out,
        r#"<table class="device-slots"><caption>By device slot</caption><thead><tr><th scope="col">Slot</th><th scope="col">Write IOPS</th><th scope="col">Data IOPS</th><th scope="col">Busy fraction</th><th scope="col">Mean in flight</th></tr></thead><tbody>"#,
    )?;
    for (slot, counts) in &devices.rows {
        writeln!(
            out,
            r#"<tr><th scope="row">{slot}</th><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>"#,
            per_second(Some(counts.writes)),
            per_second(counts.reads.checked_add(counts.writes)),
            device_ratio(Some(counts.busy_ms), window_ms),
            device_ratio(Some(counts.weighted_ms), window_ms),
        )?;
    }
    writeln!(out, "</tbody></table>")?;
    if let Some(warning) = devices.busy_warning() {
        writeln!(out, "<p>{warning}</p>")?;
    }
    Ok(())
}

fn device_ratio(numerator: Option<u64>, denominator: Option<u64>) -> String {
    formatted_ratio(numerator, denominator).unwrap_or_else(|| "Unknown".into())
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn device_windows_show_rates_and_slot_skew_only_when_observed() {
        let mut input = json!({
            "schema": "forge-economics-input-v1",
            "window": {"start_unix_seconds": 20, "end_unix_seconds": 22},
            "successful_builds": 3,
            "failed_attempts": 0,
            "currency": "USD",
            "spend_micros": {},
            "bytes": {}
        });
        let render = |report: &Report, comparison| {
            let mut output = Vec::new();
            write_report(&mut output, report, comparison).unwrap();
            String::from_utf8(output).unwrap()
        };
        let plain = Report::parse(&input).unwrap();
        let absent = render(&plain, None);
        assert!(!absent.contains("Device I/O"));
        assert!(!absent.contains("device-slots"));
        input["device_io"] = serde_json::Value::Null;
        assert_eq!(render(&Report::parse(&input).unwrap(), None), absent);

        let zero = [0; 17];
        input["device_io"] = json!([
            {"slot": 9, "before": zero, "after": [0, 0, 0, 0, 8, 0, 32, 36, 0, 2500, 3500, 5, 0, 8, 1, 2, 2]},
            {"slot": 2, "before": zero, "after": [4, 0, 8, 20, 1, 0, 8, 24, 0, 200, 400, 0, 0, 0, 0, 1, 1]}
        ]);
        let sampled = Report::parse(&input).unwrap();
        let page = render(&plain, Some((&sampled, None)));
        assert!(page.contains(".device-slots {"));
        assert_eq!(page.matches("<h3>Device I/O</h3>").count(), 1);
        assert!(page.contains("<dt>Writes per success</dt><dd>3.000</dd>"));
        assert!(page.contains("<dt>Data IOPS</dt><dd>6.500</dd>"));
        assert!(page.contains("<dt>Flushes</dt><dd>3</dd>"));
        assert!(page.contains("<dt>Read await (ms)</dt><dd>5.000</dd>"));
        assert!(page.contains("<dt>Write await (ms)</dt><dd>6.667</dd>"));
        assert!(page.contains("<dt>Mean requests in flight</dt><dd>1.950</dd>"));
        let slot2 =
            r#"<th scope="row">2</th><td>0.500</td><td>2.500</td><td>0.100</td><td>0.200</td>"#;
        let slot9 =
            r#"<th scope="row">9</th><td>4.000</td><td>4.000</td><td>1.250</td><td>1.750</td>"#;
        assert!(page.find(slot2).unwrap() < page.find(slot9).unwrap());

        input["successful_builds"] = json!(0);
        let unknown = render(&Report::parse(&input).unwrap(), None);
        assert!(unknown.contains("<dt>Writes per success</dt><dd>Unknown</dd>"));
    }
}
