use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};

#[test]
fn every_version_and_policy_matches_the_historical_oracle() {
    // Fingerprints of the original JS model's complete, key-sorted reports.
    // These bind every phase counter, trace fingerprint and final resident.
    let expected = [
        [
            "5c3974496d34ee6c5b22db1bcac4023a2f1b04984753f8b6b5fcb71296fdc699",
            "b3627accb973b66a227f3d927fc6a3d4e2d381daa61f07404478c67c95255041",
        ],
        [
            "ce6eb05dda628909ffa3f2c10e6067e68c04f7377bbf2ee24d7267ab93ff5008",
            "a0d45c63d710832b1e7c04276fb1f47a0eab2c2f03c90abbe0cbedf379280b6b",
        ],
        [
            "ca4480b91b471bbdf427c64fa46b008081e6d4000c598200c51fc69fb0e8613a",
            "7304db7b0c1e5f9cafacc6c8bddcfbc2cf897a3b1283c034117c7d406e2d79c9",
        ],
        [
            "83fb4d6dc683bf0102024cef2f1b51233ec76e7964286de478b0eb76422c12e4",
            "34782b86cc6ca70d54414993ed84a3d726b713c345d4b3f9a5e1a143d3e18412",
        ],
        [
            "71f4262ebbd629268c9606d62f009976ca3f65125458abf31a28fb6150b79c84",
            "4dc66da33936d82fa1af54b3dcb01332729c93da9bc92aebf3295aef529651c0",
        ],
    ];
    for (mode, policies) in [
        Mode::Unique,
        Mode::Shared,
        Mode::Tracked,
        Mode::Joined,
        Mode::Volatile,
    ]
    .into_iter()
    .zip(expected)
    {
        for (policy, fingerprint) in [Policy::Fifo, Policy::SecondChance]
            .into_iter()
            .zip(policies)
        {
            let report = model::report(mode, policy);
            let data = serde_json::to_vec(&report).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(data)),
                fingerprint,
                "{mode:?} {policy:?}"
            );
        }
    }
}

#[test]
fn driver_passes_exact_policy_directory_and_mode_arguments() {
    for (flag, mode) in [
        (None, Mode::Unique),
        (Some("shared"), Mode::Shared),
        (Some("tracked"), Mode::Tracked),
        (Some("joined"), Mode::Joined),
        (Some("volatile"), Mode::Volatile),
    ] {
        let input: Vec<_> = ["./retention_bench"]
            .into_iter()
            .chain(flag)
            .map(OsString::from)
            .collect();
        let (path, raw, actual) = parse(&input).unwrap();
        assert_eq!(actual, mode);
        let directory = Path::new("scratch path");
        let command = child_command(path, Policy::SecondChance, directory, raw);
        let expected: Vec<_> = [OsStr::new("second-chance"), directory.as_os_str()]
            .into_iter()
            .chain(flag.map(OsStr::new))
            .collect();
        assert_eq!(command.get_args().collect::<Vec<_>>(), expected);
    }
    for input in [
        vec![],
        vec![""],
        vec!["bench", "unique"],
        vec!["bench", "tracked", "extra"],
    ] {
        let input: Vec<_> = input.into_iter().map(OsString::from).collect();
        assert!(parse(&input).is_err());
    }
}

#[test]
fn report_rejects_corrupt_counts_missing_fields_and_extra_output() {
    let expected = json!({"phases":[{"hits":5, "tail":6}], "residents":[1, 3]});
    assert!(
        check_report(
            br#"{"residents":[1,3],"phases":[{"tail":6,"hits":5}]}"#,
            &expected
        )
        .is_ok()
    );
    for wrong in [
        br#"{"phases":[{"hits":5,"tail":7}],"residents":[1,3]}"#.as_slice(),
        br#"{"phases":[{"hits":5}],"residents":[1,3]}"#,
        br#"{"phases":[{"hits":5,"tail":6}],"residents":[3,1]}"#,
        br#"{"phases":[{"hits":5,"tail":6}],"residents":[1,3],"ignored":true}"#,
        br#"{"phases":[{"hits":5,"tail":6}],"residents":[1,3]} {}"#,
        b"{",
    ] {
        assert!(check_report(wrong, &expected).is_err(), "{wrong:?}");
    }
}

#[test]
fn each_policy_can_start_in_a_distinct_empty_directory() {
    let first = Scratch::create().unwrap();
    let second = Scratch::create().unwrap();
    assert_ne!(first.0, second.0);
    fs::write(first.0.join("previous"), b"fixture").unwrap();
    assert!(fs::read_dir(&second.0).unwrap().next().is_none());
    let path = first.0.clone();
    first.remove().unwrap();
    assert!(!path.exists());
    let path = second.0.clone();
    drop(second);
    assert!(!path.exists());
}

#[cfg(unix)]
#[test]
fn child_failure_or_signal_cannot_supply_a_success_report() {
    for (failure, status) in [
        ("exit 7", "exit status: 7"),
        ("kill -KILL \"$$\"", "signal: 9"),
    ] {
        let mut child = Command::new("/bin/sh");
        child.arg("-c").arg(format!("printf '{{}}'; {failure}"));
        let error =
            process::run_with_limit(&mut child, Duration::from_secs(2), CAPTURE_LIMIT).unwrap_err();
        assert!(error.contains(status), "{error}");
    }
}

#[cfg(unix)]
#[test]
fn child_capture_enforces_output_and_time_limits() {
    let mut burst = Command::new("/bin/sh");
    burst.args(["-c", "printf 123456789"]);
    let oversized = process::run_with_limit(&mut burst, Duration::from_secs(2), 8).unwrap_err();
    assert!(oversized.contains("8 byte output limit"), "{oversized}");

    let mut blocked = Command::new("/bin/sh");
    blocked.args(["-c", "exec sleep 5"]);
    let expired = process::run_with_limit(&mut blocked, Duration::from_millis(50), CAPTURE_LIMIT)
        .unwrap_err();
    assert!(expired.contains("command exceeded 50ms"), "{expired}");
}
