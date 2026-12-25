use crate::evidence::{Artifact, Report, Result};
use crate::rebuild;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const GROUPS: [[u16; 3]; 2] = [[41000, 41001, 41002], [41003, 41004, 41005]];

fn health(generation: u64, failures: &[(u16, &str)]) -> Value {
    let groups = GROUPS
        .iter()
        .enumerate()
        .map(|(index, ports)| {
            let owners: Vec<_> = ports
                .iter()
                .map(|port| {
                    let status = failures
                        .iter()
                        .find_map(|(failed, status)| (failed == port).then_some(*status))
                        .unwrap_or("ok");
                    json!({"port": port, "status": status, "elapsed_ms": 1})
                })
                .collect();
            let responding = owners
                .iter()
                .filter(|owner| owner["status"] == "ok")
                .count();
            let status = ["lost", "two_unavailable", "one_unavailable", "full"][responding];
            json!({
                "group": index,
                "ports": ports,
                "weight": 1,
                "buckets": 32768,
                "owners": owners,
                "status": status,
                "responding_members": responding,
            })
        })
        .collect::<Vec<_>>();
    json!({"generation": generation, "groups": groups})
}

fn check_health(code: i32, generation: u64, failures: &[(u16, &str)]) -> Result<()> {
    rebuild::verify_health(
        code,
        &health(generation, failures).to_string(),
        GROUPS,
        generation,
        failures,
    )
}

#[test]
fn health_accepts_exact_layout_across_failure_sequence() {
    check_health(0, 1, &[]).unwrap();
    check_health(1, 1, &[(41000, "transport_error")]).unwrap();
    check_health(1, 2, &[(41000, "identity_mismatch")]).unwrap();
    check_health(
        1,
        2,
        &[(41001, "transport_error"), (41002, "transport_error")],
    )
    .unwrap();
}

#[test]
fn health_rejects_wrong_exit_generation_and_failure_sequence() {
    assert!(check_health(1, 1, &[]).is_err());
    assert!(check_health(0, 1, &[(41000, "transport_error")]).is_err());
    assert!(check_health(0, 2, &[(41000, "transport_error")]).is_err());

    let observed = health(2, &[(41001, "transport_error"), (41002, "transport_error")]);
    for expected in [
        vec![(41001, "identity_mismatch"), (41002, "transport_error")],
        vec![(41001, "transport_error")],
    ] {
        assert!(rebuild::verify_health(1, &observed.to_string(), GROUPS, 2, &expected).is_err());
    }
}

#[test]
fn health_rejects_wrong_owner_order_and_summary_counts() {
    let mut wrong_owner = health(2, &[]);
    wrong_owner["groups"][0]["owners"][0]["port"] = json!(41001);

    let mut wrong_group_order = health(2, &[]);
    wrong_group_order["groups"][0]["group"] = json!(1);

    let mut wrong_responding_count = health(2, &[]);
    wrong_responding_count["groups"][0]["responding_members"] = json!(2);

    let mut wrong_summary = health(2, &[]);
    wrong_summary["groups"][0]["status"] = json!("one_unavailable");

    for report in [
        wrong_owner,
        wrong_group_order,
        wrong_responding_count,
        wrong_summary,
    ] {
        assert!(rebuild::verify_health(0, &report.to_string(), GROUPS, 2, &[]).is_err());
    }

    let mut stale_generation = health(2, &[]);
    stale_generation["generation"] = json!(1);
    assert!(rebuild::verify_health(0, &stale_generation.to_string(), GROUPS, 2, &[]).is_err());
}

#[test]
fn rebuild_receipt_requires_generation_and_minimum_rebuilt_output_count() {
    rebuild::verify_rebuilt("generation=2 rebuilt=5\n").unwrap();
    rebuild::verify_rebuilt("generation=2 rebuilt=9\n").unwrap();

    for output in [
        "generation=1 rebuilt=5\n",
        "generation=2 rebuilt=4\n",
        "generation=2 rebuilt=not-a-count\n",
        "generation=2 rebuilt=5 extra\n",
        "generation=2 rebuilt=5\ngeneration=2 rebuilt=5\n",
    ] {
        assert!(
            rebuild::verify_rebuilt(output).is_err(),
            "accepted {output:?}"
        );
    }
}

fn cold_report() -> Report {
    // Literal outputs from test/bazel/bundle.bzl and the fixture source files.
    // Keep these expectations independent of evidence::verify's model.
    let outputs: [(&str, &[u8]); 6] = [
        (
            "admin.bundle",
            b"// shared version one\n// admin version one\n",
        ),
        (
            "shop.bundle",
            b"// shared version one\n// shop version one\n",
        ),
        ("isolated.bundle", b"// isolated version one\n"),
        ("admin.sources", b"43\n"),
        ("shop.sources", b"42\n"),
        ("isolated.sources", b"24\n"),
    ];
    let artifacts = outputs
        .into_iter()
        .map(|(name, bytes)| {
            (
                name.to_owned(),
                Artifact {
                    bytes: bytes.len(),
                    sha256: format!("{:x}", Sha256::digest(bytes)),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    Report {
        hits: 0,
        misses: 6,
        artifacts,
    }
}

#[test]
fn cold_report_matches_each_literal_fixture_output() {
    rebuild::verify_cold(&cold_report()).unwrap();
}

#[test]
fn cold_report_rejects_wrong_counts_mapping_bytes_hash_and_coverage() {
    let mut wrong = cold_report();
    wrong.hits = 1;
    assert!(rebuild::verify_cold(&wrong).is_err());

    let mut wrong = cold_report();
    wrong.misses = 5;
    assert!(rebuild::verify_cold(&wrong).is_err());

    let mut wrong = cold_report();
    wrong.artifacts.get_mut("admin.bundle").unwrap().bytes += 1;
    assert!(rebuild::verify_cold(&wrong).is_err());

    let mut wrong = cold_report();
    wrong.artifacts.get_mut("admin.bundle").unwrap().sha256 = "00".repeat(32);
    assert!(rebuild::verify_cold(&wrong).is_err());

    let mut wrong = cold_report();
    let admin = wrong.artifacts["admin.bundle"].sha256.clone();
    let shop = wrong.artifacts["shop.bundle"].sha256.clone();
    wrong.artifacts.get_mut("admin.bundle").unwrap().sha256 = shop;
    wrong.artifacts.get_mut("shop.bundle").unwrap().sha256 = admin;
    assert!(rebuild::verify_cold(&wrong).is_err());

    let mut wrong = cold_report();
    wrong.artifacts.remove("isolated.sources");
    assert!(rebuild::verify_cold(&wrong).is_err());

    let mut wrong = cold_report();
    wrong.artifacts.insert(
        "unexpected.bundle".into(),
        Artifact {
            bytes: 1,
            sha256: "00".repeat(32),
        },
    );
    assert!(rebuild::verify_cold(&wrong).is_err());
}
