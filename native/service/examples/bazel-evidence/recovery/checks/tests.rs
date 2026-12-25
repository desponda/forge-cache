use super::*;

const COMMITTED: &str = "operation=7 generation=2 state=committed scanned=16 objects=9 writes=9 bytes=262400 survivor_copies=0 debt=3 debt_copies=0 actions=8";
const GROWN: &str = "generation=3 scanned=32 moved=3 bytes=131139 writes=9 actions=8";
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
        ("moved=3", "moved=1"),
        ("bytes=131139", "bytes=67"),
        ("writes=9", "writes=8"),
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
