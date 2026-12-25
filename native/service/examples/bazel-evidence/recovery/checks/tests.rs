use super::*;

const COMMITTED: &str = "operation=7 generation=2 state=committed scanned=16 objects=9 writes=9 bytes=262400 survivor_copies=0 debt=3 debt_copies=0 actions=8";
const GROWN: &str = "generation=3 scanned=32 moved=5 bytes=131201 writes=15 actions=8";
const INSPECT: &str = concat!(
    "generation=3\n",
    "group=0 ports=41200,41201,41202 weight=1 buckets=16384\n",
    "group=1 ports=41203,41204,41205 weight=1 buckets=16384\n",
    "group=2 ports=41206,41207,41208 weight=2 buckets=32768\n",
);
const PORTS: [u16; 9] = [
    41200, 41201, 41202, 41203, 41204, 41205, 41206, 41207, 41208,
];

#[test]
fn masked_and_committed_receipts_bind_operation_and_audited_actions() {
    let operation = begin("operation=7 generation=1 state=masked\n").unwrap();
    assert_eq!(operation, "7");
    committed(COMMITTED, &operation).unwrap();
    committed(&COMMITTED.replace("debt=3", "debt=0"), &operation).unwrap();
    assert!(committed(COMMITTED, "8").is_err());
    assert!(committed("operation=7 generation=2 state=committed", &operation).is_err());
    for invalid in [
        "operation=0 generation=1 state=masked",
        "operation=07 generation=1 state=masked",
        "operation=7 generation=2 state=masked",
        "operation=7 generation=1 state=committed",
        "operation=7 generation=1 state=masked operation=7",
        "operation=7 generation=1\nstate=masked",
    ] {
        assert!(begin(invalid).is_err(), "{invalid}");
    }
    for (from, to) in [
        ("actions=8", "actions=6"),
        ("objects=9", "objects=17"),
        ("writes=9", "writes=10"),
        ("survivor_copies=0", "survivor_copies=10"),
        ("bytes=262400", "bytes=67"),
        ("debt_copies=0", "debt_copies=7"),
        ("scanned=16", "scanned=18446744073709551616"),
    ] {
        assert!(
            committed(&COMMITTED.replace(from, to), &operation).is_err(),
            "{to}"
        );
    }
    assert!(committed(&format!("{COMMITTED} unknown=0"), &operation).is_err());
}

fn repair_status() -> Value {
    json!({
        "version": 1, "generation": "1", "capacity": 65536,
        "entries": 2, "logical_bytes": 128,
        "groups": [
            { "group": 0, "entries": 2, "logical_bytes": 128 },
            { "group": 1, "entries": 0, "logical_bytes": 0 }
        ]
    })
}

#[test]
fn debt_is_bound_to_its_generation_and_exact_group_breakdown() {
    let report = repair_status().to_string();
    assert_eq!(debt(&format!("{report}\n"), 1, 2).unwrap(), 2);
    assert!(debt(&report, 2, 2).is_err());
    assert!(debt(&report, 1, 3).is_err());
    assert!(debt(&report, 1, usize::MAX).is_err());
    assert!(
        debt(
            &report.replace("\"version\":1", "\"version\":2,\"version\":1"),
            1,
            2
        )
        .is_err()
    );

    let mut altered = repair_status();
    altered["groups"][0]["entries"] = json!(1);
    altered["groups"][1]["entries"] = json!(1);
    altered["groups"][0]["logical_bytes"] = json!(64);
    altered["groups"][1]["logical_bytes"] = json!(64);
    assert!(debt(&altered.to_string(), 1, 2).is_err());

    let mut empty = repair_status();
    empty["generation"] = json!("3");
    empty["groups"][0]["entries"] = json!(0);
    empty["groups"][0]["logical_bytes"] = json!(0);
    empty["entries"] = json!(0);
    empty["logical_bytes"] = json!(0);
    empty["groups"].as_array_mut().unwrap().push(json!({
        "group": 2, "entries": 0, "logical_bytes": 0,
    }));
    assert_eq!(debt(&empty.to_string(), 3, 3).unwrap(), 0);
    empty["logical_bytes"] = json!(1);
    assert!(debt(&empty.to_string(), 3, 3).is_err());
}

#[test]
fn growth_requires_complete_copies_and_the_ordered_weighted_layout() {
    growth(GROWN, INSPECT, PORTS).unwrap();
    for (from, to) in [
        ("generation=3", "generation=2"),
        ("scanned=32", "scanned=7"),
        ("moved=5", "moved=1"),
        ("bytes=131201", "bytes=128"),
        ("writes=15", "writes=14"),
        ("actions=8", "actions=6"),
    ] {
        assert!(
            growth(&GROWN.replace(from, to), INSPECT, PORTS).is_err(),
            "{to}"
        );
    }
    for (from, to) in [
        ("41200,41201,41202", "41201,41200,41202"),
        ("weight=2", "weight=1"),
        ("buckets=32768", "buckets=32767"),
    ] {
        assert!(
            growth(GROWN, &INSPECT.replace(from, to), PORTS).is_err(),
            "{to}"
        );
    }
    assert!(growth(GROWN, INSPECT, [41200; 9]).is_err());
    assert!(growth(GROWN, &format!("{INSPECT}{}", "x".repeat(4096)), PORTS).is_err());
}

#[test]
fn aggregate_receipts_cover_the_exact_known_outputs_and_allow_one_extra_empty() {
    let replacement = |writes, bytes| {
        format!(
            "operation=1 generation=2 state=committed scanned=12 objects=10 writes={writes} bytes={bytes} survivor_copies=0 debt=2 debt_copies=0 actions=8"
        )
    };
    let grow = |moved, bytes, writes| {
        format!("generation=3 scanned=12 moved={moved} bytes={bytes} writes={writes} actions=8")
    };
    // Seven known candidate objects represent 138 bytes, four moving
    // objects represent 129 bytes, and three destinations receive each move.
    committed(&replacement(7, 138), "1").unwrap();
    growth(&grow(4, 129, 12), INSPECT, PORTS).unwrap();
    assert!(committed(&replacement(6, 138), "1").is_err());
    assert!(committed(&replacement(7, 137), "1").is_err());
    assert!(growth(&grow(3, 129, 9), INSPECT, PORTS).is_err());
    assert!(growth(&grow(4, 128, 12), INSPECT, PORTS).is_err());
    assert!(growth(&grow(4, 129, 11), INSPECT, PORTS).is_err());

    // Aggregate receipts cannot identify the extra digest. Only one extra
    // object can account for zero additional logical bytes.
    committed(&replacement(8, 138), "1").unwrap();
    growth(&grow(5, 129, 15), INSPECT, PORTS).unwrap();
    assert!(committed(&replacement(9, 138), "1").is_err());
    assert!(growth(&grow(6, 129, 18), INSPECT, PORTS).is_err());
}

#[test]
fn exact_output_sizes_and_buckets_match_the_cold_and_edited_fixture() {
    use crate::evidence::{Artifact, Report};
    use crate::recovery::placement::Outputs;
    use sha2::{Digest, Sha256};

    fn report(files: &[(&str, &str)]) -> Report {
        let artifacts = files
            .iter()
            .map(|&(name, text)| {
                (
                    name.to_owned(),
                    Artifact {
                        bytes: text.len(),
                        sha256: format!("{:x}", Sha256::digest(text.as_bytes())),
                    },
                )
            })
            .collect();
        Report {
            hits: 0,
            misses: files.len(),
            artifacts,
        }
    }

    let cold = report(&[
        (
            "admin.bundle",
            "// shared version one\n// admin version one\n",
        ),
        ("admin.sources", "43\n"),
        ("isolated.bundle", "// isolated version one\n"),
        ("isolated.sources", "24\n"),
        (
            "shop.bundle",
            "// shared version one\n// shop version one\n",
        ),
        ("shop.sources", "42\n"),
    ]);
    let mut edited = report(&[
        (
            "admin.bundle",
            "// shared version one\n// admin version two from a teammate\n",
        ),
        ("admin.sources", "59\n"),
    ]);
    let observed = Outputs::observe(&cold, &edited).unwrap();
    assert_eq!(observed.moving.map(|item| item.bytes), [43, 24, 59, 3]);
    edited.artifacts.get_mut("admin.bundle").unwrap().bytes -= 1;
    assert!(Outputs::observe(&cold, &edited).is_err());
}
