use super::*;

fn schedule_fixture(order: &[&str]) -> String {
    order.iter().map(|tag| {
        let build = if tag.starts_with('u') { "a" } else { "b" }.repeat(64);
        format!("{build}  bin/forge-service\n{tag}exp complete\n{{truncated progress\n{tag}re complete\n{tag}au complete\n")
    }).collect()
}

#[test]
fn requires_complete_adjacent_pairs_and_one_build_per_variant() {
    let order = ["u1", "p1", "p2", "u2", "u3", "p3"];
    let valid = schedule_fixture(&order);
    assert_eq!(
        schedule(&valid)
            .unwrap()
            .iter()
            .map(|(tag, _)| *tag)
            .collect::<Vec<_>>(),
        order
    );
    for bad in [
        schedule_fixture(&order[..5]),
        schedule_fixture(&["u1", "p1", "p2", "u3", "u2", "p3"]),
        schedule_fixture(&["u1", "p1", "p2", "u2", "u3", "p2"]),
        valid.replacen("p2au complete\n", "", 1),
        valid.replacen(&"a".repeat(64), &"c".repeat(64), 1),
        valid.replace(&"b".repeat(64), &"a".repeat(64)),
    ] {
        assert!(schedule(&bad).is_err());
    }
}

#[test]
fn rejects_wrong_node_slot_and_missing_clean_exit() {
    let audit_router = "id=1 groups=2 boot=623f06e8-9363-459a-b884-685e5a6ea7ac\nROUTER_COMPLETE\nFORGE_VM_EXIT=0\n";
    assert!(logs::node(audit_router, 1, Phase::Audit).is_ok());
    assert!(logs::node(audit_router, 2, Phase::Audit).is_err());
    assert!(
        logs::node(
            &audit_router.replace("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1"),
            1,
            Phase::Audit
        )
        .is_err()
    );
    assert!(
        logs::node(
            &audit_router.replace("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1\nFORGE_VM_EXIT=0"),
            1,
            Phase::Audit
        )
        .is_err()
    );
}

#[test]
fn refuses_a_self_consistent_forged_placement_count() {
    let profile = evidence::Profile {
        seed: 512,
        reads: 128,
        writes: 64,
        after: 64,
    };
    let expected = Expected::new(profile).unwrap();
    let audit = |first, count: u64, original, incoming| {
        let bytes = count * evidence::BLOB_BYTES;
        logs::Event::Load(json!({
            "mode":"audit-append", "workload":"guest-load-v1", "port":19090,
            "first":first, "count": count, "blobBytes":evidence::BLOB_BYTES, "totalBytes":bytes,
            "batchItems":16,"rpcCalls":count.div_ceil(16),"elapsedMs":100,
            "rpcMs":{"p50":1,"p95":1,"p99":1},
            "group":1,"groups":2,"weight":1,"bucketCounts":[32768,32768],
            "expectation":"selected-final-group-only","passed":true,
            "expectedGroupCounts":[original,incoming],
            "present":incoming,"expectedPresent":incoming,"notFound":original,"expectedAbsent":original,
            "verifiedBytes":incoming * evidence::BLOB_BYTES,
        }))
    };
    let later = || audit(576, 64, 32, 32);
    assert_eq!(
        expected
            .audit(&[audit(0, 576, 272, 304), later()], 1)
            .unwrap(),
        (336, 304)
    );
    assert!(
        expected
            .audit(&[audit(0, 576, 273, 303), later()], 1)
            .is_err()
    );
}

fn node_log(id: usize, phase: Phase, marks: &str) -> String {
    let process = usage::tests::delta();
    let boot = process["boot_id"].as_str().unwrap();
    let mut log = format!("id={id} groups=2 boot={boot}\n");
    if id == 1 && phase == Phase::Audit {
        return format!("{log}{marks}FORGE_VM_EXIT=0\n");
    }
    let address = match (id, phase) {
        (1, _) => "127.0.0.1:19000".to_owned(),
        (_, Phase::Audit) => "127.0.0.1:19090".to_owned(),
        _ => format!("192.0.2.{}:{}", 2 + 4 * (id - 2), 19101 + id - 2),
    };
    let disk = json!({
        "logical_bytes": 0, "write_amplification": null, "write_bytes": 8192,
        "read_bytes": 4096, "flushes": 2,
    });
    use std::fmt::Write;
    write!(
        log,
        "{address}\n{marks}{process}\n{disk}\nFORGE_VM_EXIT=0\n"
    )
    .unwrap();
    log
}

#[test]
fn node_seven_expansion_requires_one_destination_witness_after_ready() {
    let phase = Phase::Expansion;
    let good = node_log(7, phase, "OWNER_READY\nFIRST_DESTINATION_BYTES\n");
    assert!(logs::node(&good.replace('\n', "\r\n"), 7, phase).is_ok());
    for marks in [
        "OWNER_READY\n",
        "FIRST_DESTINATION_BYTES\nOWNER_READY\n",
        "OWNER_READY\nFIRST_DESTINATION_BYTES\nFIRST_DESTINATION_BYTES\n",
    ] {
        assert!(
            logs::node(&node_log(7, phase, marks), 7, phase).is_err(),
            "accepted node 7 expansion marks {marks:?}"
        );
    }
}

#[test]
fn destination_witness_is_forbidden_on_other_nodes_and_phases() {
    for (id, phase, ready) in [
        (1, Phase::Expansion, "ROUTER_COMPLETE"),
        (6, Phase::Expansion, "OWNER_READY"),
        (7, Phase::Reopen, "OWNER_READY"),
        (7, Phase::Audit, "OWNER_READY"),
    ] {
        assert!(logs::node(&node_log(id, phase, &format!("{ready}\n")), id, phase).is_ok());
        let log = node_log(id, phase, &format!("{ready}\nFIRST_DESTINATION_BYTES\n"));
        assert!(
            logs::node(&log, id, phase).is_err(),
            "accepted misplaced witness at slot {id}"
        );
    }
}

const SMALL: evidence::Profile = evidence::Profile {
    seed: 512,
    reads: 128,
    writes: 64,
    after: 64,
};
const SAVED_COUNTS: [u64; 3] = [562, 295, 804];

fn expansion_fixture(counters: [u64; 3], read_elapsed: u64) -> Vec<logs::Event> {
    use logs::Event::{Growth, Health, Inspect, Load, Mark};
    let health =
        |generation| {
            let groups: Vec<_> = (0..generation).map(|group| {
            let first = 19101 + group * 3;
            let ports = [first, first + 1, first + 2];
            json!({
                "group": group,"weight": 1, "buckets": 65536 / generation,
                "responding_members": 3, "status":"full", "ports":ports,
                "owners": ports.map(|port| json!({"port":port, "status":"ok", "elapsed_ms":0}))
            })
        }).collect();
            Health(json!({"generation": generation, "groups": groups}))
        };
    let serial = |mode: &str, first, count: u64, elapsed| {
        json!({
            "workload": "guest-load-v1", "mode":mode, "port":19000, "first":first, "count":count,
            "blobBytes": evidence::BLOB_BYTES, "totalBytes": count * evidence::BLOB_BYTES,
            "rpcCalls": count.div_ceil(16), "batchItems":16,"elapsedMs":elapsed,
            "rpcMs": {"p50":1,"p95":1,"p99":1},
        })
    };
    let scaled = |mode, first, count, elapsed, clients, [a, b, c, d]: [u64; 4]| {
        let mut row = serial(mode, first, count, elapsed);
        let fields = json!({
            "workload":"guest-load-scale-v1", "passed":true, "clients":clients,
            "requestedCount":count, "failedRpcCalls":0, "successfulRpcCalls":count.div_ceil(16),
            "failures":[], "itemsPerSecond": count as f64 * 1000.0 / elapsed as f64,
            "bytesPerSecond": (count * evidence::BLOB_BYTES) as f64 * 1000.0 / elapsed as f64,
            "completedItemsByInitialGroup":{"1":[count], "2":[a+c,b+d], "4":[a,b,c,d]},
        });
        row.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        row["rpcMs"]["samples"] = json!(count.div_ceil(16));
        Load(row)
    };
    let mark = |name: &str, ms| Mark(name.to_owned(), ms);
    let [scanned, moved, writes] = counters;
    vec![
        health(1),
        mark("seed", 1000),
        scaled("seed", 0, 512, 300, 1, [110, 139, 127, 136]),
        Load(serial("verify", 0, 512, 200)),
        mark("begin-live", 2000),
        mark("observed-target-bytes", 2100),
        scaled("verify", 0, 128, read_elapsed, 2, [28, 35, 33, 32]),
        scaled("seed", 512, 64, 500, 1, [12, 12, 15, 25]),
        Load(serial("verify", 512, 64, 20)),
        mark("foreground-complete", 3100),
        Growth([scanned, moved, moved * evidence::BLOB_BYTES, writes]),
        mark("published", 5000),
        Inspect("generation=2".to_owned()),
        Inspect("group=0 ports=19101,19102,19103 weight=1 buckets=32768".to_owned()),
        Inspect("group=1 ports=19104,19105,19106 weight=1 buckets=32768".to_owned()),
        health(2),
        Load(serial("seed", 576, 64, 100)),
        Load(serial("verify", 0, 640, 250)),
        mark("verified", 6000),
    ]
}

fn audit_expansion(
    commands: &[logs::Event],
    expected: &Expected,
) -> io::Result<(Timing, [Timing; 3], Timing)> {
    Expansion::read(commands)?.validate(expected)
}

#[test]
fn rejects_impossible_split_of_stationary_and_moving_scans() {
    let expected = Expected::new(SMALL).unwrap();
    assert!(audit_expansion(&expansion_fixture(SAVED_COUNTS, 700), &expected).is_ok());
    for counters in [
        [512, 304, 804], // Only 208 stationary rows, fewer than the 244 seeds.
        [576, 268, 804], // 64 added stationary rows but only 28 were written.
        [512, 513, 804], // Cannot move more rows than were visited.
        [576, 305, 804], // 37 added moved rows but only 36 were written.
    ] {
        assert!(
            audit_expansion(&expansion_fixture(counters, 700), &expected).is_err(),
            "accepted impossible scan totals {counters:?}"
        );
    }
}

#[test]
fn rejects_extra_copy_writes_for_foreground_keys() {
    let expected = Expected::new(SMALL).unwrap();
    for writes in [803, 805] {
        let [scanned, moved, _] = SAVED_COUNTS;
        assert!(
            audit_expansion(&expansion_fixture([scanned, moved, writes], 700), &expected).is_err(),
            "accepted {writes} copy writes for 268 moving seeds"
        );
    }
}

#[test]
fn rejects_overlapping_client_times_that_leave_no_time_for_serial_readback() {
    let expected = Expected::new(SMALL).unwrap();
    let at_limit = expansion_fixture(SAVED_COUNTS, 990);
    assert!(audit_expansion(&at_limit, &expected).is_ok());
    let past_limit = expansion_fixture(SAVED_COUNTS, 995);
    assert!(audit_expansion(&past_limit, &expected).is_err());
}
