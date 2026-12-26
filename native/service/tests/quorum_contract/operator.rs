use super::{
    START, TestRoot, assert_absent, checksummed, command, file_identity, offline_ports, refuse,
    triple, unchanged, v1_body,
};
use std::{fs, path::Path, process::Command};

const OPERATORS: [&str; 11] = [
    "quorum-status",
    "quorum-health",
    "quorum-capacity",
    "quorum-retire-action",
    "quorum-prepare",
    "quorum-grow",
    "quorum-abort",
    "quorum-resume",
    "quorum-replace",
    "quorum-rebuild",
    "quorum-reclaim",
];
const GROWTH: [&str; 4] = [
    "quorum-prepare",
    "quorum-grow",
    "quorum-abort",
    "quorum-resume",
];
const ACTION_HASH: &str = "0101010101010101010101010101010101010101010101010101010101010101";

fn invoke(verb: &str, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear().arg(verb).args(args);
    cmd
}

#[test]
fn retire_action_validates_digest_size_and_revision_before_config_access() {
    let root = TestRoot::new().unwrap();
    for (hash, size, revision, diagnostic) in [
        ("invalid", "2", "42", "invalid sha-256 digest"),
        (
            ACTION_HASH,
            "-1",
            "42",
            "expected a nonnegative action digest size",
        ),
        (
            ACTION_HASH,
            "9223372036854775808",
            "42",
            "expected a nonnegative action digest size",
        ),
        (ACTION_HASH, "2", "0", "expected a positive action revision"),
        (
            ACTION_HASH,
            "2",
            "9223372036854775808",
            "expected a positive action revision",
        ),
    ] {
        refuse(
            &root,
            invoke(
                "quorum-retire-action",
                &["absent.conf", hash, size, revision],
            ),
            &[diagnostic],
        );
    }
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

fn growth(verb: &str, config: &Path, tail: [&str; 4]) -> Command {
    let mut cmd = command(verb, config);
    let len = if matches!(verb, "quorum-abort" | "quorum-resume") {
        4
    } else {
        3
    };
    cmd.args(&tail[..len]);
    cmd
}

#[test]
fn malformed_operator_arity_never_falls_back_to_a_standalone_owner() {
    let root = TestRoot::new().unwrap();
    // The fallback would open the relative directory named after the verb.
    // Make that directory real and empty so a fallback is observable even
    // when the service fails before announcing readiness.
    let stores = OPERATORS.map(|verb| root.store(verb).unwrap());
    let tails: [&[&str]; 11] = [
        &["absent.conf"],
        &["absent.conf"],
        &["absent.conf"],
        &["absent.conf", ACTION_HASH, "2", "42"],
        &["absent.conf", "1", "1", "19101,19102,19103"],
        &["absent.conf", "1", "1", "19101,19102,19103"],
        &["absent.conf", "1", "1", "19101,19102,19103", "42"],
        &["absent.conf", "1", "1", "19101,19102,19103", "42"],
        &[
            "absent.conf",
            "2",
            "19101",
            ACTION_HASH,
            "0202020202020202020202020202020202020202020202020202020202020202",
        ],
        &["absent.conf", "3", "19101", ACTION_HASH, "42"],
        &[
            "preview",
            "absent.conf",
            "2",
            "19101",
            ACTION_HASH,
            "2",
            "1",
            "-",
            "store",
        ],
    ];
    for (verb, complete) in OPERATORS.into_iter().zip(tails) {
        let refuse_clean = |args: &[&str], reason: &str| {
            refuse(&root, invoke(verb, args), &[reason]);
            for dir in &stores {
                assert_eq!(fs::read_dir(dir).unwrap().count(), 0, "{}", dir.display());
            }
            assert_eq!(fs::read_dir(root.path()).unwrap().count(), stores.len());
        };
        let diagnostic = format!("missing or invalid {verb} arguments");
        let extra = [complete, &["extra"]].concat();
        refuse_clean(&[], &diagnostic);
        if complete.len() > 1 {
            refuse_clean(&complete[..complete.len() - 1], &diagnostic);
        }
        refuse_clean(&extra, &diagnostic);

        // Status, health and capacity take one argument, so "0" names a missing
        // file. The standalone DIR PORT fallback must never serve it.
        let zero_error = if complete.len() == 1 {
            "no such file or directory"
        } else {
            &diagnostic
        };
        refuse_clean(&["0"], zero_error);
        refuse_clean(complete, "no such file or directory");
        assert_absent(&root.path().join("0"));
        assert_absent(&root.path().join("absent.conf"));
    }
}

#[cfg(not(feature = "guest-lab"))]
#[test]
fn guest_quorum_health_requires_the_guest_feature() {
    let root = TestRoot::new().unwrap();
    let verb = "guest-quorum-health";
    let fallback = root.store(verb).unwrap();
    for args in [&[][..], &["0"][..], &["missing.conf", "extra"][..]] {
        refuse(
            &root,
            invoke(verb, args),
            &["guest-quorum-health requires the guest-lab feature"],
        );
        assert_eq!(fs::read_dir(&fallback).unwrap().count(), 0);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }
}

#[test]
fn growth_operators_refuse_bad_generation_weight_and_owner_triple() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("catalog.conf");
    let (_held, [v1, v2, v3, o1, o2, o3, a, b, c]) = offline_ports();
    let expected = checksummed(v1_body(
        [v1, v2, v3],
        [o1, o2, o3],
        [[1; 32], [2; 32], [3; 32]],
    ));
    fs::write(&config, &expected).unwrap();
    let identity = file_identity(&config);
    let valid = triple([a, b, c]);
    let short = format!("{a},{b}");
    let long = format!("{a},{b},{c},{o1}");
    let duplicate = triple([a, b, a]);
    let zero = triple([a, b, 0]);
    let named = format!("localhost,{b},{c}");

    for verb in GROWTH {
        for (tail, diagnostic) in [
            (["0", "1", &valid, "42"], "positive generation"),
            (["invalid", "1", &valid, "42"], "invaliddigit"),
            (["1", "0", &valid, "42"], "weight 1..256"),
            (["1", "257", &valid, "42"], "weight 1..256"),
            (["1", "invalid", &valid, "42"], "invaliddigit"),
            (["1", "1", &short, "42"], "expected three replica ports"),
            (
                ["1", "1", &long, "42"],
                "expected exactly three replica ports",
            ),
            (
                ["1", "1", &duplicate, "42"],
                "replica ports must be distinct",
            ),
            (
                ["1", "1", &zero, "42"],
                "replica ports must be distinct, nonzero",
            ),
            (["1", "1", &named, "42"], "invaliddigit"),
        ] {
            refuse(&root, growth(verb, &config, tail), &[diagnostic]);
            unchanged(&config, &expected, identity);
            assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
        }
    }
}

fn refuse_revision(root: &TestRoot, cmd: Command, diagnostic: &str) {
    let invocation = format!("{cmd:?}");
    let error = root
        .start(cmd, START)
        .err()
        .unwrap_or_else(|| panic!("{invocation} unexpectedly announced readiness"));
    assert!(error.cleanup_error.is_none(), "{invocation}: {error}");
    let exit = error
        .exit
        .as_ref()
        .unwrap_or_else(|| panic!("{invocation}: {error}"));
    assert_eq!(exit.status.code(), Some(1), "{invocation}: {error}");
    assert!(exit.stdout.is_empty(), "{invocation}: {error}");
    assert_eq!(
        exit.stderr,
        format!("Error: {diagnostic:?}\n"),
        "{invocation}"
    );
}

#[test]
fn abort_and_resume_validate_revision_before_loading_config() {
    let root = TestRoot::new().unwrap();
    let missing = root.path().join("absent.conf");
    let malformed = root.path().join("malformed.conf");
    let damaged = b"torn";
    fs::write(&malformed, damaged).unwrap();
    let identity = file_identity(&malformed);
    let triple = "19101,19102,19103";

    // These controls separate a catalog file error from a revision error.
    // Neither path permits metadata discovery.
    for (verb, diagnostic) in [
        ("quorum-abort", "expected a positive prepare revision"),
        ("quorum-resume", "expected a positive worker revision"),
    ] {
        refuse(
            &root,
            growth(verb, &missing, ["1", "1", triple, "1"]),
            &["no such file or directory"],
        );
        refuse(
            &root,
            growth(verb, &malformed, ["1", "1", triple, "9223372036854775807"]),
            &["invalid catalog configuration length"],
        );
        for revision in ["", "invalid", "0", "-1", "9223372036854775808"] {
            for config in [&missing, &malformed] {
                refuse_revision(
                    &root,
                    growth(verb, config, ["1", "1", triple, revision]),
                    diagnostic,
                );
                assert_absent(&missing);
                unchanged(&malformed, damaged, identity);
                assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
            }
        }
    }
}
