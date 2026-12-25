use super::*;

#[test]
fn cli_is_loopback_port_only_and_reserves_sweep_ranges() {
    assert!(Options::parse(&["19000", "48", "90", "/tmp/stop"]).is_some());
    for args in [
        ["0", "48", "90", "/tmp/stop"],
        ["localhost:19000", "48", "90", "/tmp/stop"],
        ["19000", "47", "90", "/tmp/stop"],
        ["19000", "18446744073709551489", "90", "/tmp/stop"],
        ["19000", "48", "91", "/tmp/stop"],
        ["19000", "48", "0", "/tmp/stop"],
        ["19000", "48", "90", "stop"],
    ] {
        assert!(Options::parse(&args).is_none(), "accepted {args:?}");
    }
}

#[test]
fn pressure_alone_does_not_open_an_outage_and_recovery_counts_once() {
    let start = Instant::now();
    let mut outages = Outages::default();
    outages.observe(Failure::Pressure, start);
    assert_eq!(outages.started, 0);
    outages.observe(Failure::Outage(Code::Unavailable), start);
    outages.observe(Failure::Deadline, start + Duration::from_millis(200));
    assert_eq!(outages.started, 1);
    assert_eq!(
        outages.recover(start + Duration::from_secs(2)),
        Some(2_000_000)
    );
    assert_eq!(outages.recover(start + Duration::from_secs(3)), None);
    assert_eq!(outages.recovered, 1);
    outages.observe(Failure::Deadline, start + Duration::from_secs(4));
    assert_eq!(outages.started, 2);
    assert!(outages.active.is_some());
}

#[test]
fn latency_keeps_refusals_and_does_not_invent_empty_quantiles() {
    let successful = Samples {
        successes: (1..=100).rev().collect(),
        late: vec![700],
        failures: vec![220, 400],
    };
    let value = successful.report();
    assert_eq!(value["ok"]["p50_us"], 50);
    assert_eq!(value["ok"]["p95_us"], 95);
    assert_eq!(value["ok"]["p99_us"], 99);
    assert_eq!(value["failed"]["count"], 2);
    assert_eq!(value["failed"]["p99_us"], 400);
    assert_eq!(value["late"]["count"], 1);
    assert_eq!(value["late"]["p99_us"], 700);
    assert!(Samples::default().report()["failed"]["p99_us"].is_null());
}

#[test]
fn audit_keeps_acknowledgements_across_an_outage_and_skips_unknown_tail() {
    let mut state = Run::new(Instant::now());
    let digest_48 = Blob::at(48).digest.hash;
    let digest_50 = Blob::at(50).digest.hash;
    state.ledger.push(Acknowledged {
        index: 48,
        digest: digest_48.clone(),
        read_back: true,
    });
    state.outage.observe(Failure::Deadline, Instant::now());
    state.attempted_writes = 4;
    state.attempts_without_ack = 2;
    state.ledger.push(Acknowledged {
        index: 50,
        digest: digest_50.clone(),
        read_back: false,
    });
    let actual: Vec<_> = state
        .audit_batch()
        .unwrap()
        .into_iter()
        .map(|blob| blob.digest.hash)
        .collect();
    assert_eq!(actual, [digest_48, digest_50]);
    state.ledger[1].digest.clear();
    assert!(matches!(state.audit_batch(), Err(Failure::Integrity(_))));
}
