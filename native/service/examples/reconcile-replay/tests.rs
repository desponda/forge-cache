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
