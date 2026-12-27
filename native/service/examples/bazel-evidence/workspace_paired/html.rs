//! Checks the report's visible values against the independently calculated oracle.
use crate::evidence::Result;
use serde_json::Value;

const CSS: &str = include_str!("../../../src/economics/report.css");
const HEAD: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Paired cache hits · Kiln</title>
<style>"#;

pub(super) fn verify(page: &str, oracle: &Value) -> Result<()> {
    let body = page
        .strip_prefix(HEAD)
        .and_then(|rest| rest.strip_prefix(CSS))
        .and_then(|rest| rest.strip_prefix("</style>\n</head>\n<body>\n"))
        .and_then(|rest| rest.strip_suffix("</body></html>\n"))
        .ok_or("unexpected document head, stylesheet or closing markup")?;
    let visible = visible_text(body)?;
    let expected = expected_text(oracle);
    if let Some(index) = visible
        .iter()
        .zip(&expected)
        .position(|(actual, expected)| actual != expected)
    {
        return Err(format!(
            "visible field {} disagrees with the oracle",
            index + 1
        ));
    }
    if visible.len() != expected.len() {
        return Err("unexpected number of visible fields".into());
    }
    Ok(())
}

// The local report uses a fixed subset of plain HTML. Restricting this subset
// keeps unverified text from being injected with another active element.
fn visible_text(body: &str) -> Result<Vec<&str>> {
    let mut fragments = body.split('<');
    let mut visible = Vec::new();
    let mut open = Vec::new();
    if fragments
        .next()
        .is_some_and(|first| !first.trim().is_empty())
    {
        return Err("unexpected content before document markup".into());
    }
    for fragment in fragments {
        let (tag, text) = fragment.split_once('>').ok_or("unfinished HTML tag")?;
        let mut parts = tag.split_ascii_whitespace();
        let name = parts.next().ok_or("empty HTML tag")?;
        if let Some(closing) = name.strip_prefix('/') {
            if open.pop() != Some(closing) || parts.next().is_some() {
                return Err("unbalanced HTML elements".into());
            }
        } else {
            if !matches!(
                name,
                "header"
                    | "div"
                    | "p"
                    | "h1"
                    | "h2"
                    | "h3"
                    | "main"
                    | "section"
                    | "b"
                    | "dl"
                    | "dt"
                    | "dd"
            ) {
                return Err("unexpected HTML element".into());
            }
            for attribute in parts {
                let (key, value) = attribute
                    .split_once('=')
                    .ok_or("unexpected HTML attribute")?;
                let value = value
                    .strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'))
                    .ok_or("unexpected HTML attribute value")?;
                if !matches!(key, "class" | "id" | "aria-labelledby")
                    || value.is_empty()
                    || !value
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                {
                    return Err("unexpected HTML attribute".into());
                }
            }
            open.push(name);
        }
        if !text.trim().is_empty() {
            visible.push(text.trim());
        }
    }
    if !open.is_empty() {
        return Err("unclosed HTML elements".into());
    }
    Ok(visible)
}

fn expected_text(oracle: &Value) -> Vec<String> {
    let reference = &oracle["reference"];
    let paired = &oracle["paired"];
    let eligible = ns(&reference["eligible_execution_ns"]);
    let paired_ns = ns(&paired["reference_execution_ns"]);
    let eligible_actions = reference["eligible_actions"].as_u64().unwrap();
    let paired_actions = paired["actions"].as_u64().unwrap();
    let delta = &paired["candidate_minus_baseline_remote_hit_reference_execution_ns"];
    let headline = delta.as_str().map_or_else(
        || "Unknown".into(),
        |delta| {
            let value: i128 = delta.parse().unwrap();
            let sign = if value < 0 {
                "−"
            } else if value > 0 {
                "+"
            } else {
                ""
            };
            format!("{sign}{}", seconds(value.unsigned_abs()))
        },
    );
    let mut expected = vec![
        "Kiln".into(),
        "Paired cache hits".into(),
        "Hit weight uses recorded local execution time from one reference log.".into(),
        "Paired remote hit time change".into(),
        headline,
        "Candidate minus baseline on actions matched in both logs".into(),
        "Eligible reference".into(),
        cohort(eligible, eligible_actions),
        "Paired coverage".into(),
        format!(
            "{} · {}",
            percent(&paired["reference_time_coverage_ppm"]),
            cohort(paired_ns, paired_actions)
        ),
        "Unpaired reference time".into(),
        cohort(eligible - paired_ns, eligible_actions - paired_actions),
    ];
    for (key, label) in [("baseline", "Baseline"), ("candidate", "Candidate")] {
        let arm = &oracle[key];
        let timed = &paired[key];
        let missing = &arm["unmatched_eligible_reference_actions"];
        let unmatched = eligible_actions - arm["matched"]["actions"].as_u64().unwrap();
        expected.extend([
            label.into(),
            "Paired remote hit time".into(),
            seconds(ns(&timed["remote_hit_reference_execution_ns"])),
            "Paired weighted hit rate".into(),
            percent(&timed["weighted_remote_hit_rate_ppm"]),
            format!("Unmatched eligible actions · {unmatched}"),
            "No matching action record".into(),
            missing["no_candidate_key"].to_string(),
            "Ambiguous action".into(),
            missing["ambiguous_candidate"].to_string(),
            "Incomplete or failed action evidence".into(),
            missing["invalid_candidate_evidence"].to_string(),
            "Changed action".into(),
            missing["changed_action"].to_string(),
            "Unknown outcome".into(),
            missing["unknown_candidate_outcome"].to_string(),
            "Recorded outcomes".into(),
            "Remote hit markers in log".into(),
            arm["observations"]["observed_remote_hit_records"].to_string(),
            "Verified remote hits in paired cohort".into(),
            timed["remote_hits"].to_string(),
            "Reference time on other paired outcomes".into(),
            seconds(ns(&timed["non_remote_hit_reference_execution_ns"])),
        ]);
    }
    expected.push("Unmatched actions lack comparable evidence in that log. Remote hit markers require a matching action before they earn weight. Build elapsed time and spend require separate measurements.".into());
    expected
}

// Only the constructed oracle feeds these projections. The child HTML never
// supplies numbers, labels, digit strings or expectations to the verifier.
fn ns(value: &Value) -> u128 {
    value.as_str().unwrap().parse().unwrap()
}

fn percent(value: &Value) -> String {
    let Some(ppm) = value.as_u64() else {
        return "Unknown".into();
    };
    let digits = format!("{}.{:04}", ppm / 10_000, ppm % 10_000);
    format!("{}%", digits.trim_end_matches('0').trim_end_matches('.'))
}

fn seconds(ns: u128) -> String {
    let digits = format!("{}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000);
    format!("{} s", digits.trim_end_matches('0').trim_end_matches('.'))
}

fn cohort(ns: u128, actions: u64) -> String {
    format!(
        "{} across {actions} action{}",
        seconds(ns),
        if actions == 1 { "" } else { "s" }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace_weighted::Rows;
    use serde_json::json;

    fn page(text: &[String]) -> String {
        let paragraphs: String = text.iter().map(|text| format!("<p>{text}</p>\n")).collect();
        format!("{HEAD}{CSS}</style>\n</head>\n<body>\n{paragraphs}</body></html>\n")
    }

    #[test]
    fn rejects_credit_or_savings_added_to_an_omitted_action() {
        let reference = Rows::from([
            (
                "a".into(),
                json!({"digest": "a", "metrics": {"executionWallTime": "2s"}}),
            ),
            (
                "b".into(),
                json!({"digest": "b", "metrics": {"executionWallTime": "1s"}}),
            ),
        ]);
        let baseline = Rows::from([
            ("a".into(), json!({"digest": "a", "cacheHit": true})),
            ("b".into(), json!({"digest": "b", "cacheHit": true})),
        ]);
        let mut loss = baseline.clone();
        loss.get_mut("b").unwrap()["cacheHit"] = json!(false);
        let mut omitted = baseline.clone();
        omitted.remove("b");
        let loss = super::super::expected(&reference, &baseline, &loss, true).unwrap();
        let omitted = super::super::expected(&reference, &baseline, &omitted, true).unwrap();
        let loss_text = expected_text(&loss);
        let omitted_text = expected_text(&omitted);
        assert!(loss_text.iter().any(|field| field == "−1 s"));
        assert!(
            omitted_text
                .iter()
                .any(|field| field == "66.6666% · 2 s across 1 action")
        );

        let loss_page = page(&loss_text);
        let correct = page(&omitted_text);
        assert!(verify(&loss_page, &loss).is_ok());
        assert!(verify(&correct, &omitted).is_ok());
        assert!(verify(&loss_page, &omitted).is_err());

        let claimed_savings = correct.replace("</body>", "<p>Worker savings $1</p></body>");
        assert!(verify(&claimed_savings, &omitted).is_err());
        let linked = correct.replacen("<p>", r#"<p onclick="alert(1)">"#, 1);
        assert!(verify(&linked, &omitted).is_err());
        let hidden = correct.replacen("<p>", "<title>", 1);
        assert!(verify(&hidden, &omitted).is_err());
    }
}
