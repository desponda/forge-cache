use super::*;

#[test]
fn legacy_corpus_fingerprints_are_exact() {
    for (label, index, size, hash) in [
        (
            "seed",
            0,
            4096,
            "50d0e93fe8c7bf124c5a7c7bb895a7c28791567dd3f1ad5e0d5fee0237699a84",
        ),
        (
            "hot",
            1,
            16384,
            "7f8eb714541345fdfa1e33568ffe63c216400031a13821de5bf8a1f58c71fe45",
        ),
        (
            "late",
            7,
            16384,
            "3d1c6810dd02f16796dda41672bf4349270bcbe925f7ada9f247f4c2cffea4c4",
        ),
    ] {
        assert_eq!(Entry::new(label, index, size, 1).key(), hash);
    }
}

#[test]
fn first_page_retains_debt_after_wrong_report_then_replay_recovers_behind_cursor() {
    let mut ledger = Ledger::new();
    for index in 0..64 {
        let entry = Entry::new(
            "seed",
            index,
            SIZES[index % SIZES.len()],
            MASKS[index % MASKS.len()],
        );
        ledger.insert(entry.key().to_owned(), entry);
    }
    let first = Plan::from(&ledger, None).unwrap();
    let boundary = first.keys.last().unwrap();
    let mut forged = Counters {
        counts: first.expected,
        next: "done".into(),
    };
    let initial_debt: usize = ledger.values().map(Entry::missing).sum();
    assert!(first.accept(&forged, &mut ledger).is_err());
    assert_eq!(
        ledger.values().map(Entry::missing).sum::<usize>(),
        initial_debt
    );
    forged.next = "valid-opaque-cursor".into();
    first.accept(&forged, &mut ledger).unwrap();

    let (behind, ahead) = choose_inserts(boundary).unwrap();
    assert_eq!((behind.len(), ahead.len()), (4, 4));
    assert!(behind.iter().all(|row| row.key() < boundary.as_str()));
    assert!(ahead.iter().all(|row| row.key() > boundary.as_str()));
    let behind_debt: usize = behind.iter().map(Entry::missing).sum();
    ledger.extend(
        behind
            .into_iter()
            .chain(ahead)
            .map(|row| (row.key().to_owned(), row)),
    );
    continue_pass(&mut ledger, Some(boundary.clone()));
    assert_eq!(
        ledger.values().map(Entry::missing).sum::<usize>(),
        behind_debt
    );
    assert_eq!(continue_pass(&mut ledger, None), behind_debt);
    assert_eq!(continue_pass(&mut ledger, None), 0);
}

fn continue_pass(ledger: &mut Ledger, mut boundary: Option<String>) -> usize {
    let mut repaired = 0;
    loop {
        let page = Plan::from(ledger, boundary.as_deref()).unwrap();
        let next = if page.done {
            "done"
        } else {
            "opaque-page-cursor"
        };
        page.accept(
            &Counters {
                counts: page.expected,
                next: next.into(),
            },
            ledger,
        )
        .unwrap();
        repaired += page.expected[2];
        if page.done {
            return repaired;
        }
        boundary = page.keys.last().cloned();
    }
}

#[test]
fn report_parser_refuses_truncation_duplicate_fields_and_long_cursors() {
    let good = "scanned=32 verified=32 repaired=4 logical_bytes=131072 next_cursor=opaque\n";
    assert_eq!(parse(good.as_bytes()).unwrap().counts, [32, 32, 4, 131072]);
    for bad in [
        good.replace("verified=32 ", ""),
        good.replace("repaired=4", "scanned=4"),
        good.replace("opaque", &"a".repeat(201)),
        format!("{good}extra=1"),
        good.replace("repaired=4", "repaired=+4"),
    ] {
        assert!(parse(bad.as_bytes()).is_err(), "{bad}");
    }
}

#[test]
fn cli_keeps_seed_defaults_and_range() {
    let parse =
        |args: &[&str]| options(&args.iter().copied().map(OsString::from).collect::<Vec<_>>());
    assert_eq!(parse(&["service"]).unwrap().1, 192);
    assert_eq!(parse(&["service", "064"]).unwrap().1, 64);
    assert!(parse(&["service", "63"]).is_err());
    assert!(parse(&["service", "385"]).is_err());
    assert!(parse(&["service", "64", "extra"]).is_err());
}

#[tokio::test]
async fn expired_run_reaps_a_started_owner_and_the_inflight_page() {
    use rustix::{
        io::Errno,
        process::{Pid, WaitId, WaitIdOptions, waitid},
    };

    let root = Arc::new(TestRoot::new().unwrap());
    let mut harness = Harness {
        binary: "/bin/sh".into(),
        action: root.store("actions").unwrap(),
        clock: Clock(Instant::now() - RUN),
        root,
        nodes: std::array::from_fn(|_| None),
        page: None,
        cleanup_errors: Vec::new(),
    };

    // The script has no subprocess. Readiness arrives only after writing
    // its PID. It remains stopped until the fixture sends SIGKILL.
    let mut owner = Command::new("/bin/sh");
    owner.args([
        "-c",
        "printf '%s\n' \"$$\" > owner-pid; printf '127.0.0.1:12345\n'; kill -STOP \"$$\"",
    ]);
    harness.nodes[0] = Some(harness.root.start(owner, CHILD).unwrap());
    let owner_pid = fs::read_to_string(harness.root.path().join("owner-pid")).unwrap();
    let owner_pid = Pid::from_raw(owner_pid.trim().parse().unwrap()).unwrap();

    let mut command = Command::new("/bin/sh");
    command.args(["-c", "kill -STOP \"$$\""]);
    let page = harness
        .page
        .insert(PageChild::start(command, Arc::clone(&harness.root)).unwrap());
    let page_pid = Pid::from_raw(page.pid().try_into().unwrap()).unwrap();
    let result: Result<()> = tokio::time::timeout(Duration::ZERO, page.output())
        .await
        .map(|_| ())
        .map_err(|_| "reconcile page timed out".into());
    assert!(result.is_err());
    assert!(harness.clock.remaining().is_zero());

    let cleanup = harness.cleanup().await;
    let mut report = json!({});
    assert!(verdict(&mut report, result, cleanup).is_err());
    assert_eq!(report["error"], "reconcile page timed out");
    assert!(report.get("cleanupError").is_none(), "{report}");
    for pid in [owner_pid, page_pid] {
        let status = waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        );
        assert!(
            matches!(status, Err(Errno::CHILD)),
            "child {pid:?} was not reaped: {status:?}"
        );
    }
}

#[test]
fn report_preserves_primary_error_when_cleanup_also_fails() {
    let mut report = json!({});
    let error = verdict(
        &mut report,
        Err("interrupted by SIGTERM".into()),
        Err("node 0: exit timed out".into()),
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "interrupted by SIGTERM");
    assert_eq!(report["error"], "interrupted by SIGTERM");
    assert_eq!(report["cleanupError"], "node 0: exit timed out");

    let mut report = json!({});
    assert!(verdict(&mut report, Ok(()), Err("page reap timed out".into())).is_err());
    assert_eq!(report["error"], "page reap timed out");
    assert_eq!(report["cleanupError"], "page reap timed out");
}
