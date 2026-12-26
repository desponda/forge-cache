use super::*;

const INPUT: &str = r#"{
    "schema": "forge-economics-input-v1",
    "window": {"start_unix_seconds": 1200, "end_unix_seconds": 4800},
    "successful_builds": 8,
    "failed_attempts": 2,
    "currency": "USD",
    "spend_micros": {"cache_total": 2000000, "worker_total": 10000000,
                     "cache_repair": 400000, "cache_location": 100000},
    "bytes": {"logical_ingest": 1024, "unique_ingest": 256,
              "replicated_payload": 768, "device_written": 1536,
              "local_traffic": 1200, "cross_zone_traffic": 300},
    "avoided_compute": {"estimated_micros": 5000000, "covered_successful_builds": 4}
}"#;

#[test]
fn exact_window_economics_keeps_estimates_and_actual_spend_separate() {
    let report = read_report(INPUT.as_bytes()).unwrap();
    assert_eq!(
        report.json(),
        json!({
            "schema": "forge-economics-report-v1",
            "window": {"start_unix_seconds": 1200, "end_unix_seconds": 4800, "duration_seconds": 3600},
            "successful_builds": 8, "failed_attempts": 2, "build_attempts": 10, "currency": "USD",
            "spend_micros": {"cache_total": 2000000, "worker_total": 10000000,
                "actual_total": 12000000, "cache_repair": 400000, "cache_location": 100000},
            "bytes": {"logical_ingest": 1024, "unique_ingest": 256, "replicated_payload": 768,
                "device_written": 1536, "local_traffic": 1200, "cross_zone_traffic": 300, "total_traffic": 1500},
            "ratios": {
                "failed_per_attempt": {"numerator": 2, "denominator": 10},
                "cache_micros_per_success": {"numerator": 2000000, "denominator": 8},
                "actual_micros_per_success": {"numerator": 12000000, "denominator": 8},
                "unique_per_logical": {"numerator": 256, "denominator": 1024},
                "replicated_per_unique": {"numerator": 768, "denominator": 256},
                "device_written_per_logical": {"numerator": 1536, "denominator": 1024},
                "cross_zone_per_total_traffic": {"numerator": 300, "denominator": 1500}
            },
            "avoided_compute": {"estimated_micros": 5000000, "covered_successful_builds": 4,
                "coverage": {"numerator": 4, "denominator": 8}}
        })
    );
    let text = rendered(&report);
    assert!(text.contains("2000000 cache, 10000000 worker, 12000000 total"));
    assert!(text.contains("250000.000 cache, 1500000.000 actual total"));
    assert!(
        text.contains(
            "0.250 unique/logical, 3.000 replicated/unique, 1.500 device written/logical"
        )
    );
    assert!(text.contains("300 cross-zone, 1500 total (0.200 cross-zone share)"));
    assert!(text.contains("5000000 micros for 4 of 8 successful builds"));
}

fn rendered(report: &Report) -> String {
    let mut text = Vec::new();
    report.write_text(&mut text).unwrap();
    String::from_utf8(text).unwrap()
}

#[test]
fn undefined_ratios_and_unknown_estimates_are_explicit() {
    let mut value: Value = serde_json::from_str(INPUT).unwrap();
    value["successful_builds"] = json!(0);
    value["failed_attempts"] = json!(0);
    value.as_object_mut().unwrap().remove("avoided_compute");
    let spend = value["spend_micros"].as_object_mut().unwrap();
    spend.remove("cache_repair");
    spend.remove("cache_location");
    value["bytes"]["logical_ingest"] = json!(0);
    value["bytes"]["unique_ingest"] = json!(0);
    value["bytes"]["local_traffic"] = json!(0);
    value["bytes"]["cross_zone_traffic"] = json!(0);
    let report = Report::parse(&value).unwrap();
    let output = report.json();
    assert!(
        output["ratios"]
            .as_object()
            .unwrap()
            .values()
            .all(Value::is_null)
    );
    assert!(output["spend_micros"]["cache_repair"].is_null());
    assert!(output["avoided_compute"].is_null());
    assert_eq!(output["bytes"]["device_written"], 1536);
    assert_eq!(output["spend_micros"]["actual_total"], 12_000_000);
    assert!(rendered(&report).contains("unknown device written/logical"));

    value["failed_attempts"] = json!(2);
    let output = Report::parse(&value).unwrap().json();
    assert_eq!(
        output["ratios"]["failed_per_attempt"],
        json!({"numerator": 2, "denominator": 2})
    );
    assert!(output["ratios"]["actual_micros_per_success"].is_null());
}

#[test]
fn checked_boundaries_and_exact_ratio_rendering() {
    assert_eq!(ratio_text(Some(1), Some(6)), "0.167");
    assert_eq!(ratio_text(Some(0), Some(1)), "0.000");
    assert_eq!(
        ratio_text(Some(u64::MAX), Some(1)),
        "18446744073709551615.000"
    );
    let mut value: Value = serde_json::from_str(INPUT).unwrap();
    value["spend_micros"]["cache_total"] = json!(u64::MAX);
    value["spend_micros"]["worker_total"] = json!(0);
    assert_eq!(
        Report::parse(&value).unwrap().json()["spend_micros"]["actual_total"],
        u64::MAX
    );
}

#[test]
fn invalid_measurements_fail_closed() {
    for (before, after, expected) in [
        ("input-v1", "input-v2", "expected schema"),
        ("\"USD\"", "\"usd\"", "currency"),
        (
            "\"end_unix_seconds\": 4800",
            "\"end_unix_seconds\": 1200",
            "window end",
        ),
        (
            "\"failed_attempts\": 2",
            "\"failed_attempts\": 2.0",
            "nonnegative integer",
        ),
        (
            "\"local_traffic\": 1200",
            "\"local_traffic\": -1",
            "nonnegative integer",
        ),
        (
            "\"local_traffic\": 1200",
            "\"local_traffic\": 1e1000",
            "invalid economics JSON",
        ),
        (
            "\"failed_attempts\": 2",
            "\"failed_attempts\": 18446744073709551615",
            "build attempts",
        ),
        (
            "\"worker_total\": 10000000",
            "\"worker_total\": 18446744073709551615",
            "actual spend",
        ),
        (
            "\"cache_repair\": 400000",
            "\"cache_repair\": 18446744073709551615",
            "cache breakdown",
        ),
        (
            "\"cache_location\": 100000",
            "\"cache_location\": 2000001",
            "exceed actual cache spend",
        ),
        (
            "\"unique_ingest\": 256",
            "\"unique_ingest\": 1025",
            "unique ingest",
        ),
        (
            "\"cross_zone_traffic\": 300",
            "\"cross_zone_traffic\": 18446744073709551615",
            "traffic bytes",
        ),
        (
            "\"covered_successful_builds\": 4",
            "\"covered_successful_builds\": 9",
            "covered successful build",
        ),
        (
            "\"covered_successful_builds\": 4",
            "\"covered_successful_builds\": 0",
            "covered successful build",
        ),
        (
            "\"unique_ingest\": 256",
            "\"unique_ingest_extra\": 256",
            "unknown field in bytes",
        ),
        ("\"currency\": \"USD\",", "", "currency"),
        (
            "\"currency\": \"USD\"",
            r#""currenc\u0079": "EUR", "currency": "USD""#,
            "duplicate JSON field",
        ),
        (
            "\"unique_ingest\": 256",
            "\"unique_ingest\": 257, \"unique_ingest\": 256",
            "duplicate JSON field",
        ),
    ] {
        assert!(INPUT.contains(before), "{before}");
        let input = INPUT.replace(before, after);
        let error = read_report(input.as_bytes())
            .err()
            .expect("invalid input succeeded");
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn bounded_input_and_cli_grammar() {
    let mut padded = INPUT.as_bytes().to_vec();
    padded.resize(INPUT_LIMIT as usize, b' ');
    assert!(read_report(padded.as_slice()).is_ok());
    padded.push(b' ');
    assert_eq!(
        read_report(padded.as_slice()).err().unwrap(),
        "economics input exceeds 16 KiB"
    );
    assert!(read_report(&[0xff][..]).err().unwrap().contains("UTF-8"));
    assert!(read_report(format!("{INPUT} {{}}").as_bytes()).is_err());
    for args in [
        vec![],
        vec!["--json".to_owned()],
        vec!["--html".to_owned()],
        vec![
            "report.json".to_owned(),
            "--json".to_owned(),
            "--html".to_owned(),
        ],
        vec!["compare".to_owned()],
        vec!["compare".to_owned(), "baseline.json".to_owned()],
        vec!["report.json".to_owned(), "--unknown".to_owned()],
        vec![
            "report.json".to_owned(),
            "--json".to_owned(),
            "--json".to_owned(),
        ],
    ] {
        assert_eq!(run(&args).unwrap_err(), USAGE);
    }
}

fn scoped_input() -> Value {
    let mut value: Value = serde_json::from_str(INPUT).unwrap();
    value["scope"] = json!({
        "corpus_id": "builds-2026-01",
        "client_profile": "bazel-7.6.1-jobs-4",
        "acknowledgements": 2,
    });
    value
}

#[test]
fn matched_windows_report_exact_delta_and_build_coverage() {
    let baseline = Report::parse(&scoped_input()).unwrap();
    let mut value = scoped_input();
    value["window"] = json!({"start_unix_seconds": 5000, "end_unix_seconds": 8600});
    value["successful_builds"] = json!(9);
    value["failed_attempts"] = json!(3);
    value["spend_micros"]["cache_total"] = json!(1_800_000);
    value["spend_micros"]["worker_total"] = json!(10_800_000);
    // A huge avoided-compute estimate must leave the actual cost delta alone.
    value["avoided_compute"]["estimated_micros"] = json!(u64::MAX);
    let candidate = Report::parse(&value).unwrap();
    let comparison = Comparison::new(&baseline, &candidate).unwrap();
    let result = comparison.json();
    assert_eq!(result["schema"], "forge-economics-comparison-v1");
    assert_eq!(result["scope"], value["scope"]);
    assert_eq!(result["baseline"]["successful_builds"], 8);
    assert_eq!(result["baseline"]["failed_attempts"], 2);
    assert_eq!(result["candidate"]["successful_builds"], 9);
    assert_eq!(result["candidate"]["failed_attempts"], 3);
    assert_eq!(result["candidate"]["build_attempts"], 12);
    assert_eq!(
        result["candidate"]["spend_micros"]["actual_total"],
        12_600_000
    );
    assert_eq!(
        result["candidate_minus_baseline_micros_per_success"],
        json!({"numerator": "-100000", "denominator": "1"})
    );
    let mut text = Vec::new();
    comparison.write_text(&mut text).unwrap();
    let text = String::from_utf8(text).unwrap();
    assert!(
        text.contains(
            "9 successful, 3 failed, 12600000 USD micros actual, 1400000.000 per success"
        )
    );
    assert!(text.contains("Candidate minus baseline  -100000 USD micros per successful build"));
}

#[test]
fn unknown_components_and_zero_successes_leave_the_delta_undefined() {
    let baseline = Report::parse(&scoped_input()).unwrap();
    let mut value = scoped_input();
    value["bytes"]["local_traffic"] = json!(0);
    value["bytes"]["cross_zone_traffic"] = Value::Null;
    value["bytes"]
        .as_object_mut()
        .unwrap()
        .remove("device_written");
    value["spend_micros"]["cache_location"] = Value::Null;
    value["spend_micros"]["worker_total"] = Value::Null;
    let candidate = Report::parse(&value).unwrap();
    let report = candidate.json();
    assert_eq!(report["bytes"]["local_traffic"], 0);
    assert!(report["bytes"]["cross_zone_traffic"].is_null());
    assert!(report["bytes"]["total_traffic"].is_null());
    assert!(report["ratios"]["cross_zone_per_total_traffic"].is_null());
    assert!(report["ratios"]["device_written_per_logical"].is_null());
    assert!(report["spend_micros"]["cache_location"].is_null());
    assert!(report["spend_micros"]["actual_total"].is_null());
    assert!(report["ratios"]["actual_micros_per_success"].is_null());
    assert!(report["ratios"]["cache_micros_per_success"].is_object());
    assert!(rendered(&candidate).contains("0 local, unknown cross-zone, unknown total"));
    assert!(Comparison::new(&baseline, &candidate).unwrap().json()
        ["candidate_minus_baseline_micros_per_success"].is_null());

    value["spend_micros"]["worker_total"] = json!(100);
    value["successful_builds"] = json!(0);
    value.as_object_mut().unwrap().remove("avoided_compute");
    let candidate = Report::parse(&value).unwrap();
    assert_eq!(candidate.json()["spend_micros"]["actual_total"], 2_000_100);
    assert!(Comparison::new(&baseline, &candidate).unwrap().json()
        ["candidate_minus_baseline_micros_per_success"].is_null());
}

#[test]
fn comparison_refuses_absent_or_mismatched_scope_and_currency() {
    let baseline = Report::parse(&scoped_input()).unwrap();
    let unscoped = read_report(INPUT.as_bytes()).unwrap();
    assert!(
        Comparison::new(&baseline, &unscoped)
            .err()
            .unwrap()
            .contains("both windows")
    );
    for (key, wrong) in [
        ("corpus_id", json!("different-corpus")),
        ("client_profile", json!("bazel-7.6.1-jobs-8")),
        ("acknowledgements", json!(3)),
    ] {
        let mut value = scoped_input();
        value["scope"][key] = wrong;
        let candidate = Report::parse(&value).unwrap();
        assert!(
            Comparison::new(&baseline, &candidate)
                .err()
                .unwrap()
                .contains("scope mismatch")
        );
    }
    let mut value = scoped_input();
    value["currency"] = json!("EUR");
    let candidate = Report::parse(&value).unwrap();
    assert!(
        Comparison::new(&baseline, &candidate)
            .err()
            .unwrap()
            .contains("currency mismatch")
    );

    for (key, invalid) in [
        ("corpus_id", json!("")),
        ("corpus_id", json!("x".repeat(129))),
        ("client_profile", json!("two\nlines")),
        ("acknowledgements", json!(0)),
        ("acknowledgements", json!(4)),
        ("acknowledgements", Value::Null),
    ] {
        let mut value = scoped_input();
        value["scope"][key] = invalid;
        assert!(Report::parse(&value).is_err(), "accepted invalid {key}");
    }
}

fn with_cost(spend: u64, successes: u64) -> Report {
    let mut value = scoped_input();
    value["spend_micros"] = json!({ "cache_total": spend, "worker_total": 0 });
    value["successful_builds"] = json!(successes);
    value["failed_attempts"] = json!(0);
    value.as_object_mut().unwrap().remove("avoided_compute");
    Report::parse(&value).unwrap()
}

#[test]
fn signed_delta_survives_large_products_and_near_cancellation() {
    let max = u64::MAX;
    let baseline = with_cost(max, 1);
    let candidate = with_cost(1, max);
    let delta = Comparison::new(&baseline, &candidate).unwrap().json();
    assert_eq!(
        delta["candidate_minus_baseline_micros_per_success"],
        json!({
            "numerator": "-340282366920938463426481119284349108224",
            "denominator": "18446744073709551615"
        })
    );
    let reversed = Comparison::new(&candidate, &baseline).unwrap().json();
    assert_eq!(
        reversed["candidate_minus_baseline_micros_per_success"]["numerator"],
        "340282366920938463426481119284349108224"
    );

    let baseline = with_cost(max - 2, max - 1);
    let candidate = with_cost(max - 1, max);
    let delta = Comparison::new(&baseline, &candidate).unwrap().json();
    assert_eq!(
        delta["candidate_minus_baseline_micros_per_success"],
        json!({
            "numerator": "1",
            "denominator": "340282366920938463408034375210639556610"
        })
    );
    let equal = Comparison::new(&candidate, &candidate).unwrap().json();
    assert_eq!(
        equal["candidate_minus_baseline_micros_per_success"],
        json!({
            "numerator": "0", "denominator": "1"
        })
    );
}

#[test]
fn comparison_requires_exact_elapsed_time() {
    let read_window = |start, end| {
        let mut value = scoped_input();
        value["window"] = json!({"start_unix_seconds": start, "end_unix_seconds": end});
        Report::parse(&value).unwrap()
    };
    let baseline = read_window(100, 106);
    let later = read_window(u64::MAX - 6, u64::MAX);
    let result = Comparison::new(&baseline, &later).unwrap().json();
    assert_eq!(result["baseline"]["window"]["duration_seconds"], 6);
    assert_eq!(result["candidate"]["window"]["duration_seconds"], 6);

    let shorter = read_window(200, 205);
    let Err(error) = Comparison::new(&baseline, &shorter) else {
        panic!("comparison accepted unequal durations");
    };
    assert_eq!(
        error,
        "comparison window duration mismatch (baseline 6 s, candidate 5 s)"
    );

    let widest = read_window(0, u64::MAX);
    let almost_widest = read_window(1, u64::MAX);
    assert_eq!(widest.json()["window"]["duration_seconds"], u64::MAX);
    assert!(Comparison::new(&widest, &widest).is_ok());
    assert!(Comparison::new(&widest, &almost_widest).is_err());
}

#[test]
fn invalid_timestamp_ranges_fail_without_wrapping() {
    for (start, end) in [
        ("18446744073709551616", "18446744073709551615"),
        ("0", "18446744073709551616"),
    ] {
        let input = INPUT.replace(
            r#""start_unix_seconds": 1200, "end_unix_seconds": 4800"#,
            &format!(r#""start_unix_seconds": {start}, "end_unix_seconds": {end}"#),
        );
        assert!(
            read_report(input.as_bytes())
                .err()
                .unwrap()
                .contains("must be a nonnegative integer")
        );
    }
    let mut value = scoped_input();
    value["window"] = json!({"start_unix_seconds": u64::MAX, "end_unix_seconds": 0});
    assert_eq!(
        Report::parse(&value).err().unwrap(),
        "window end must follow its start"
    );
}

#[test]
fn matched_build_windows_keep_measured_write_ratios_alongside_spend() {
    // Synthetic one-hour records with measured-style counts and byte units.
    const GIB: u64 = 1 << 30;
    let window = |start, cache, workers, device_written| {
        let mut input = scoped_input();
        input["window"] = json!({"start_unix_seconds": start, "end_unix_seconds": start + 3600});
        input["successful_builds"] = json!(24);
        input["failed_attempts"] = json!(2);
        input["spend_micros"] = json!({"cache_total": cache, "worker_total": workers});
        input["bytes"] = json!({
            "logical_ingest": 48 * GIB,
            "unique_ingest": 16 * GIB,
            "replicated_payload": 48 * GIB,
            "device_written": device_written,
            "local_traffic": 112 * GIB,
            "cross_zone_traffic": 16 * GIB,
        });
        input.as_object_mut().unwrap().remove("avoided_compute");
        Report::parse(&input).unwrap()
    };

    let baseline = window(1_750_000_000u64, 1_800_000, 10_200_000, 108 * GIB);
    let candidate = window(1_750_003_600u64, 2_100_000, 9_300_000, 90 * GIB);
    let result = Comparison::new(&baseline, &candidate).unwrap().json();
    assert_eq!(
        result["baseline"]["spend_micros"]["actual_total"],
        12_000_000
    );
    assert_eq!(
        result["candidate"]["spend_micros"]["actual_total"],
        11_400_000
    );
    assert_eq!(
        result["candidate_minus_baseline_micros_per_success"],
        json!({"numerator": "-25000", "denominator": "1"})
    );
    assert_eq!(
        result["baseline"]["ratios"]["device_written_per_logical"],
        json!({"numerator": 115_964_116_992u64, "denominator": 51_539_607_552u64})
    );
    assert_eq!(
        result["candidate"]["ratios"]["device_written_per_logical"],
        json!({"numerator": 96_636_764_160u64, "denominator": 51_539_607_552u64})
    );
    assert!(result["baseline"]["avoided_compute"].is_null());
    assert!(result["candidate"]["avoided_compute"].is_null());
}

#[test]
fn currency_rounding_preserves_small_values_and_large_denominators() {
    assert_eq!(html::money(0, 0, "USD"), "Unknown");
    assert_eq!(html::money(0, 1, "GBP"), "GBP 0.00");
    assert_eq!(html::money(1, 2, "EUR"), "< EUR 0.000001");
    assert_eq!(html::money(3, 2, "USD"), "USD 0.000002");
    assert_eq!(html::money(1_999_999, 2, "USD"), "USD 1.00");
    assert_eq!(
        html::money(u64::MAX as u128, 1, "USD"),
        "USD 18446744073709.551615"
    );
    let d = (u64::MAX as u128).pow(2);
    assert_eq!(html::money(d - 1, d, "USD"), "< USD 0.000001");
    assert_eq!(html::money(u128::MAX, d, "USD"), "USD 0.000001");
}

#[test]
fn html_escapes_scope_labels_and_displays_covered_builds() {
    let mut value = scoped_input();
    value["scope"]["corpus_id"] = json!(r#"<script>alert(1)</script>&"'"#);
    value["scope"]["client_profile"] = json!("<img/src=x/onerror=alert(1)>");
    let report = Report::parse(&value).unwrap();
    let mut output = Vec::new();
    html::write_report(&mut output, &report, None).unwrap();
    let page = String::from_utf8(output).unwrap();
    assert!(page.starts_with("<!doctype html>\n<html lang=\"en\">"));
    assert!(page.contains("<h1>Cache economics</h1>"));
    assert!(page.contains("<h2>Measurement window</h2>"));
    assert!(page.contains("&lt;script&gt;alert(1)&lt;/script&gt;&amp;&quot;&#39;"));
    assert!(page.contains("&lt;img/src=x/onerror=alert(1)&gt;"));
    for unsafe_markup in ["<script", "<img", "<iframe", "<link"] {
        assert!(!page.contains(unsafe_markup));
    }
    assert!(page.contains("<dt>Successful builds</dt><dd>8</dd>"));
    assert!(page.contains("<dt>Failed attempts</dt><dd>2</dd>"));
    assert!(page.contains("<dt>Avoided compute estimate</dt><dd>USD 5.00</dd>"));
    assert!(page.contains("<dt>Estimate coverage</dt><dd>4 of 8 successful builds</dd>"));
    assert!(page.contains("<dt>Cost per successful build</dt><dd>USD 1.50</dd>"));
    assert!(page.contains("<dt>Logical to unique ingest</dt><dd>4.000×</dd>"));
    assert!(
        page.contains("<dt>Actual spend per successful build</dt><dd>1500000.000 USD micros</dd>")
    );
    assert!(page.contains("<dt>Device bytes per accepted logical byte</dt><dd>1.500</dd>"));
}

#[test]
fn html_preserves_missing_evidence_and_the_exact_comparison_delta() {
    let mut value = scoped_input();
    value["spend_micros"] = json!({"cache_total": u64::MAX, "worker_total": 0});
    value["successful_builds"] = json!(1);
    value["failed_attempts"] = json!(0);
    value["bytes"] = json!({"logical_ingest": 1, "device_written": u64::MAX, "local_traffic": 0});
    value.as_object_mut().unwrap().remove("avoided_compute");
    let baseline = Report::parse(&value).unwrap();
    let candidate = with_cost(1, u64::MAX);
    let mut output = Vec::new();
    Comparison::new(&baseline, &candidate)
        .unwrap()
        .write_html(&mut output)
        .unwrap();
    let page = String::from_utf8(output).unwrap();
    assert!(page.contains("<h2>Baseline</h2>"));
    assert!(page.contains("<h2>Candidate</h2>"));
    assert!(page.contains(
        "<strong>-340282366920938463426481119284349108224/18446744073709551615</strong>"
    ));
    assert!(page.contains(
        "<dt>Actual spend per successful build</dt><dd>18446744073709551615.000 USD micros</dd>"
    ));
    assert!(page.contains(
        "<dt>Device bytes per accepted logical byte</dt><dd>18446744073709551615.000</dd>"
    ));
    assert!(page.contains("<dt>Cross-zone traffic bytes</dt><dd>Unknown</dd>"));
    assert!(page.contains("<dt>Local traffic bytes</dt><dd>0</dd>"));
    assert!(page.contains("<dt>Estimate coverage</dt><dd>Unknown</dd>"));

    value["spend_micros"]["worker_total"] = Value::Null;
    value["bytes"]["logical_ingest"] = json!(0);
    let incomplete = Report::parse(&value).unwrap();
    let mut output = Vec::new();
    Comparison::new(&incomplete, &candidate)
        .unwrap()
        .write_html(&mut output)
        .unwrap();
    let page = String::from_utf8(output).unwrap();
    assert!(page.contains("<strong>Unknown</strong> USD micros per successful build"));
    assert!(page.contains("<dt>Actual spend per successful build</dt><dd>Unknown</dd>"));
    assert!(page.contains("<dt>Device bytes per accepted logical byte</dt><dd>Unknown</dd>"));
    assert!(page.contains("<dt>Device bytes written</dt><dd>18446744073709551615</dd>"));
}
