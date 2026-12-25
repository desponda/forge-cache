use super::*;

fn report(mode: &str, port: u64, first: u64, count: u64) -> String {
    let bytes = match (mode, first, count) {
        ("seed" | "verify", 0, 12) => 1_991_011,
        ("seed", 12, 12) => 2_061_136,
        ("verify" | "read-only", 0, 24) => 4_052_147,
        ("unavailable" | "missing", _, _) => 0,
        _ => panic!("fixture range"),
    };
    let refused_first = match mode {
        "read-only" => Some(1u64 << 31),
        "unavailable" => Some(24),
        _ => None,
    };
    json!({
        "schema": "forge-quorum-probe-v1", "mode": mode, "port": port, "first": first, "count": count,
        "verified_records": if bytes == 0 { 0 } else { count }, "verified_bytes": bytes,
        "missing_records": if mode == "missing" { count } else { 0 }, "refused_first": refused_first,
        "refused_blob_writes": if refused_first.is_some() { count * 3 } else { 0 },
        "refused_action_updates": if refused_first.is_some() { count } else { 0 },
        "refused_action_reads": if mode == "unavailable" { count } else { 0 },
        "retryable_presence_probes": if mode == "read-only" { 87 } else { 0 },
    }).to_string()
}

const WINNERS: [u8; 8] = [1, 2, 1, 1, 1, 1, 1, 1];

fn race() -> String {
    let router_winners = [WINNERS; 2];
    json!({
        "schema": "forge-quorum-probe-v1", "mode": "race", "port": 19000, "second_port": 19001,
        "count": 8, "record_starts": [10_000, 20_000, 30_000], "verified_records": 24,
        "agreed_actions": 8, "first_router_action_wins": 7, "second_router_action_wins": 1,
        "router_winners": router_winners,
        "contention_retries": 11,
    })
    .to_string()
}

fn owner_audit(slot: usize, first: u64) -> String {
    let (count, bytes) = match first {
        0 => (24, 4_052_147),
        2_147_483_648 => (24, COMPANION_BYTES),
        10_000 => (8, 1_403_634),
        20_000 => (8, 1_374_968),
        30_000 => (8, 1_403_639),
        _ => panic!("unexpected owner audit fixture range"),
    };
    json!({
        "schema": "forge-quorum-probe-v1", "mode": "owner-audit", "port": 19090,
        "owner_identity": format!("{slot:064x}"), "first": first, "count": count,
        "verified_records": count, "verified_blobs": 3 * count,
        "verified_bytes": bytes, "missing_actions": count,
    })
    .to_string()
}

const COMPANION_BYTES: u64 = 4_150_671;

fn audit(post_race: bool) -> String {
    let (revision, records, blob_keys, action_keys, action_bytes) = if post_race {
        (246, 48, 144, 32, 7495)
    } else {
        (150, 24, 72, 24, 5620)
    };
    let pins = [1, 2, 3].map(|slot| format!("{slot:064x}"));
    let mut receipt = json!({
        "revision": revision, "records": records, "blob_keys": blob_keys,
        "action_keys": action_keys, "action_bytes": action_bytes,
        "config_sha256": format!("{:064x}", 7),
        "owner_pins": pins,
    });
    if post_race {
        receipt["race_winners"] = json!(WINNERS);
    }
    receipt.to_string()
}

const UNAME: &str = "Linux guest 7.3.9 #1 SMP aarch64 Linux";

fn base_log(id: usize, boot: usize) -> String {
    let links = [
        "    inet 192.0.2.1/30 scope global eth0\n    inet 192.0.2.5/30 scope global eth0\n    inet 192.0.2.9/30 scope global eth0\n    inet 198.51.100.1/24 scope global eth1",
        "    inet 192.0.2.2/30 scope global eth0",
        "    inet 192.0.2.6/30 scope global eth0",
        "    inet 192.0.2.10/30 scope global eth0",
        "    inet 198.51.100.2/24 scope global eth0",
        "    inet 198.51.100.3/24 scope global eth0",
        "    inet 198.51.100.4/24 scope global eth0",
    ];
    format!(
        "{UNAME}\nid={id} groups=2 boot=00000000-0000-0000-0000-{boot:012x}\n    inet 127.0.0.1/8 scope host lo\n{}\n",
        links[id - 1]
    )
}

fn router_log(fresh: bool) -> String {
    let mut events = vec![
        format!("CONFIG_SHA256={:064x}", 7),
        "ROUTER_READY port=19000".into(),
        "ROUTER_READY port=19001".into(),
    ];
    if fresh {
        events.extend([
            report("seed", 19000, 0, 12),
            report("verify", 19001, 0, 12),
            "REQUEST_DOWN1".into(),
            report("seed", 19000, 12, 12),
            report("verify", 19001, 0, 24),
            "ROUTER_READY port=19000".into(),
            report("verify", 19000, 0, 24),
            "REQUEST_DOWN2".into(),
            report("unavailable", 19000, 24, 4),
            "REQUEST_RESTORE".into(),
            report("missing", 19001, 24, 4),
            report("verify", 19001, 0, 24),
            "REQUEST_OWNER_STOP".into(),
            report("read-only", 19000, 0, 24),
            "REQUEST_OWNER_RESTORE".into(),
        ]);
    }
    for port in [19000, 19001] {
        events.extend([
            report("verify", port, 0, 24),
            report("missing", port, 24, 4),
            report("missing", port, 1 << 31, 24),
        ]);
    }
    events.push(audit(false));
    if !fresh {
        events.push(race());
        events.push(audit(true));
    }
    events.push(format!(
        "ROUTER_COMPLETE phase={}",
        if fresh { "fresh" } else { "reopen" }
    ));
    events.join("\n")
}

fn node(fresh: bool, id: usize) -> String {
    let log = if id == 1 {
        router_log(fresh)
    } else if id <= 4 {
        let slot = id - 1;
        let fault = if fresh && slot == 3 {
            "OWNER_STOPPED slot=3\nOWNER_REJOINED slot=3\n"
        } else {
            ""
        };
        let second = if slot == 3 {
            report("missing", 19090, 1 << 31, 24)
        } else {
            owner_audit(slot, 1 << 31)
        };
        let mut events = format!(
            "OWNER_READY slot={slot}\n{fault}{}\n{second}\n",
            owner_audit(slot, 0)
        );
        if !fresh {
            for first in [10_000, 20_000, 30_000] {
                events.push_str(&owner_audit(slot, first));
                events.push('\n');
            }
        }
        events.push_str(&format!("OWNER_COMPLETE slot={slot}"));
        events
    } else {
        let slot = id - 4;
        let fault = if fresh && slot < 3 {
            format!(
                "VOTER_EXIT slot={slot} signal=KILL status=137 start=7.25 end=7.35\nVOTER_DOWN slot={slot}\nVOTER_REJOINED slot={slot}\n"
            )
        } else {
            String::new()
        };
        let status = if fresh { 143 } else { 0 };
        format!(
            "VOTER_READY slot={slot}\n{fault}VOTER_EXIT slot={slot} signal=TERM status={status} start=9.03 end=16.14\nVOTER_FINISHED slot={slot}"
        )
    };
    let boot = id + if fresh { 0 } else { 7 };
    format!("{}{log}\n{EXIT}\n", base_log(id, boot))
}

struct Fixture(PathBuf);
use std::path::PathBuf;

impl Fixture {
    fn new() -> Self {
        static SEQUENCE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "forge-quorum-guests-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        for (name, fresh) in [("fresh", true), ("reopen", false)] {
            let phase = root.join(name);
            fs::create_dir(&phase).unwrap();
            for id in 1..=7 {
                fs::write(phase.join(format!("node{id}.log")), node(fresh, id)).unwrap();
            }
            fs::write(
                phase.join("host.log"),
                "LAN sent=900 dropped=0 retries=0\nLAN sent=500 dropped=1 retries=0\n",
            )
            .unwrap();
        }
        Self(root)
    }

    fn rejects(&self, path: &str, from: &str, to: &str, error: &str) {
        let path = self.0.join(path);
        let text = fs::read_to_string(&path).unwrap();
        assert!(
            text.contains(from),
            "missing fixture text {from:?} in {}",
            path.display()
        );
        fs::write(&path, text.replacen(from, to, 1)).unwrap();
        let observed = check(&self.0).unwrap_err();
        fs::write(path, text).unwrap();
        assert!(observed.contains(error), "expected {error}, got {observed}");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn reports_complete_two_phase_receipts_including_postflight_and_lan_rows() {
    let fixture = Fixture::new();
    let receipt = check(&fixture.0).unwrap();
    assert_eq!(receipt["unique_boots"], 14);
    assert_eq!(receipt["committed_records_before_race"], 24);
    assert_eq!(receipt["reopen_race_rounds"], 8);
    assert_eq!(receipt["direct_owner_probe_receipts"], 21);
    assert_eq!(receipt["reopen"]["catalog_after_race"]["revision"], 246);
    assert_eq!(receipt["fresh"]["lan"][1]["dropped"], 1);
    assert_eq!(receipt["kernel"], UNAME);
    assert_eq!(receipt["reopen"]["race"]["first_router_action_wins"], 7);
    assert_eq!(
        receipt["reopen"]["race"]["router_winners"][1],
        json!(WINNERS)
    );
    assert_eq!(receipt["fresh"]["voter_exits"].as_array().unwrap().len(), 5);
    assert_eq!(
        receipt["reopen"]["voter_exits"].as_array().unwrap().len(),
        3
    );
    assert_eq!(
        receipt["fresh"]["voter_exits"][0],
        json!({"slot": 1, "signal": "KILL", "status": 137, "start_centiseconds": 725,
            "end_centiseconds": 735, "elapsed_ms": 100})
    );
    assert_eq!(receipt["reopen"]["voter_exits"][0]["elapsed_ms"], 7110);
}

#[test]
fn refuses_missing_or_reused_boot_and_failed_or_duplicate_exit() {
    let fixture = Fixture::new();
    fixture.rejects(
        "reopen/node1.log",
        &base_log(1, 8),
        &base_log(1, 1),
        "boot is reused",
    );
    fixture.rejects(
        "fresh/node2.log",
        "id=2 groups=2",
        "id=1 groups=2",
        "guest identity",
    );
    fixture.rejects(
        "fresh/node2.log",
        EXIT,
        "FORGE_VM_EXIT=1",
        "clean final VM exit",
    );
    fixture.rejects(
        "fresh/node2.log",
        EXIT,
        "FORGE_VM_EXIT=0\nFORGE_VM_EXIT=0",
        "earlier VM exit",
    );
    fixture.rejects(
        "fresh/node2.log",
        "FORGE_VM_EXIT=0\n",
        "FORGE_VM_EXIT=0",
        "incomplete final log line",
    );
}

#[test]
fn refuses_incomplete_roles_changed_config_and_bad_direct_ownership() {
    let fixture = Fixture::new();
    fixture.rejects(
        "fresh/node5.log",
        "VOTER_DOWN slot=1\n",
        "",
        "voter transition",
    );
    fixture.rejects(
        "fresh/node4.log",
        "OWNER_REJOINED slot=3\n",
        "",
        "owner loss and recovery",
    );
    fixture.rejects(
        "reopen/node1.log",
        &format!("CONFIG_SHA256={:064x}", 7),
        &format!("CONFIG_SHA256={:064x}", 8),
        "incorrect pre-race catalog audit",
    );
    fixture.rejects(
        "reopen/node3.log",
        &format!("{:064x}", 2),
        &format!("{:064x}", 1),
        "owner pin changed",
    );
    fixture.rejects(
        "fresh/node4.log",
        "\"missing_records\":24",
        "\"missing_records\":23",
        "incorrect missing receipt",
    );
}

#[test]
fn rejects_duplicate_fields_even_when_the_last_value_matches() {
    let fixture = Fixture::new();
    for key in [r#""verified_bytes""#, r#""verified_\u0062ytes""#] {
        fixture.rejects(
            "fresh/node1.log",
            r#""verified_bytes":1991011"#,
            &format!(r#"{key}:0,"verified_bytes":1991011"#),
            "duplicate JSON field",
        );
    }
    fixture.rejects(
        "reopen/node1.log",
        r#""action_bytes":5620"#,
        r#""action_bytes":0,"action_bytes":5620"#,
        "duplicate JSON field",
    );
}

#[test]
fn refuses_wrong_probe_totals_out_of_order_audit_race_and_host_counters() {
    let fixture = Fixture::new();
    fixture.rejects(
        "fresh/node1.log",
        "\"verified_bytes\":1991011",
        "\"verified_bytes\":1991012",
        "incorrect seed receipt",
    );
    fixture.rejects(
        "fresh/node1.log",
        "\"refused_blob_writes\":12",
        "\"refused_blob_writes\":0",
        "incorrect unavailable receipt",
    );
    fixture.rejects(
        "reopen/node1.log",
        "\"action_bytes\":5620",
        "\"action_bytes\":5619",
        "incorrect pre-race catalog audit",
    );
    let audit = audit(false);
    fixture.rejects(
        "reopen/node1.log",
        &format!("{audit}\n{}", race()),
        &format!("{}\n{audit}", race()),
        "catalog audit revision",
    );
    fixture.rejects(
        "reopen/node1.log",
        "\"agreed_actions\":8",
        "\"agreed_actions\":7",
        "incorrect reopened router race",
    );
    fixture.rejects(
        "reopen/host.log",
        "retries=0",
        "retries=-1",
        "invalid LAN counter",
    );
}

#[test]
fn refuses_voter_exit_signal_status_time_budget_and_missing_receipts() {
    let fixture = Fixture::new();
    for (from, to, error) in [
        (
            "signal=KILL status=137",
            "signal=TERM status=137",
            "exit signal",
        ),
        (
            "signal=KILL status=137",
            "signal=KILL status=143",
            "exit status",
        ),
        (
            "status=143 start=9.03",
            "status=137 start=9.03",
            "exit status",
        ),
        (
            "start=7.25 end=7.35",
            "start=7.25 end=7.24",
            "uptime regressed",
        ),
        ("start=7.25 end=7.35", "start=7.25 end=7.3", "uptime format"),
        (
            "start=7.25 end=7.35",
            "start=7.25 end=12.26",
            "signal budget",
        ),
        (
            "start=9.03 end=16.14",
            "start=9.03 end=27.04",
            "signal budget",
        ),
        (
            "start=9.03 end=16.14",
            "start=7.34 end=16.14",
            "uptime regressed",
        ),
        ("VOTER_EXIT slot=1", "VOTER_EXIT slot=2", "exit slot"),
        (
            "VOTER_EXIT slot=1",
            "VOTER_STOP slot=1",
            "malformed VOTER_EXIT",
        ),
    ] {
        fixture.rejects("fresh/node5.log", from, to, error);
    }
    fixture.rejects(
        "fresh/node5.log",
        "VOTER_EXIT slot=1 signal=KILL status=137 start=7.25 end=7.35
",
        "",
        "expected KILL and TERM exit receipts",
    );
    fixture.rejects(
        "fresh/node7.log",
        "VOTER_FINISHED slot=3
FORGE_VM_EXIT=0",
        "VOTER_FAIL slot=3 etcd did not exit after TERM
FORGE_VM_EXIT=1",
        "voter timed out",
    );
}

#[test]
fn requires_complete_matching_guest_layout_and_unchanged_pre_race_revision() {
    let fixture = Fixture::new();
    fixture.rejects(
        "fresh/node1.log",
        &format!(
            "{UNAME}
"
        ),
        "",
        "uname preamble",
    );
    fixture.rejects(
        "reopen/node7.log",
        UNAME,
        "Linux guest 7.4 #1 SMP aarch64 Linux",
        "kernel identity differs",
    );
    fixture.rejects(
        "fresh/node6.log",
        "198.51.100.3/24",
        "198.51.100.4/24",
        "unexpected guest IPv4 layout",
    );
    fixture.rejects(
        "fresh/node6.log",
        "VOTER_READY slot=2",
        "    inet 198.51.100.3/24 scope global eth0
VOTER_READY slot=2",
        "extra IPv4 address",
    );
    fixture.rejects(
        "fresh/node1.log",
        "\"revision\":150",
        "\"revision\":151",
        "catalog revision changed",
    );
    let missing = fixture.0.join("reopen/node7.log");
    fs::remove_file(&missing).unwrap();
    assert!(check(&fixture.0).unwrap_err().contains("reopen/node7.log"));
}

#[test]
fn rejects_unbound_pins_missing_direct_race_bytes_and_bad_post_race_catalog() {
    let fixture = Fixture::new();
    // Change every direct claim on one guest together. The catalog roster
    // still binds that slot independently of agreement among its receipts.
    let original = node(true, 2);
    let swapped = original.replace(&format!("{:064x}", 1), &format!("{:064x}", 9));
    fixture.rejects(
        "fresh/node2.log",
        &original,
        &swapped,
        "pin differs from catalog configuration",
    );
    fixture.rejects(
        "reopen/node4.log",
        &format!("{}\n", owner_audit(3, 30_000)),
        "",
        "complete direct owner checks",
    );
    fixture.rejects(
        "reopen/node3.log",
        &owner_audit(2, 20_000),
        &owner_audit(1, 20_000),
        "owner pin changed in direct race checks",
    );
    fixture.rejects(
        "reopen/node3.log",
        &owner_audit(2, 30_000),
        &owner_audit(2, 20_000),
        "incorrect direct physical owner audit",
    );
    fixture.rejects(
        "reopen/node1.log",
        &format!("{}\n", audit(true)),
        "",
        "expected a complete JSON receipt",
    );
    fixture.rejects(
        "reopen/node1.log",
        "\"race_winners\":[1,2,1,1,1,1,1,1]",
        "\"race_winners\":[2,2,1,1,1,1,1,1]",
        "router 19000 winners disagree with catalog round order",
    );
    for (from, to) in [
        ("\"blob_keys\":144", "\"blob_keys\":143"),
        ("\"action_bytes\":7495", "\"action_bytes\":7494"),
        ("\"revision\":246", "\"revision\":245"),
    ] {
        fixture.rejects(
            "reopen/node1.log",
            from,
            to,
            "incorrect post-race catalog audit",
        );
    }
}

#[test]
fn race_winner_swap_fails_with_identical_totals_and_action_bytes() {
    let fixture = Fixture::new();
    let original = race();
    let mut swapped = WINNERS;
    // Both candidates have the same encoded length in each of rounds 0 and 1.
    swapped.swap(0, 1);
    let mut routed: Value = serde_json::from_str(&original).unwrap();
    routed["router_winners"] = json!([WINNERS, swapped]);
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "router 19001 winners disagree with catalog round order",
    );
    routed["router_winners"] = json!([swapped, swapped]);
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "router 19000 winners disagree with catalog round order",
    );
    let original_catalog = audit(true);
    let mut catalog: Value = serde_json::from_str(&original_catalog).unwrap();
    catalog["race_winners"] = json!(swapped);
    fixture.rejects(
        "reopen/node1.log",
        &original_catalog,
        &catalog.to_string(),
        "router 19000 winners disagree with catalog round order",
    );
}

#[test]
fn race_requires_two_complete_sequences_and_exact_aggregates() {
    let fixture = Fixture::new();
    let original = race();
    let mut routed: Value = serde_json::from_str(&original).unwrap();
    routed.as_object_mut().unwrap().remove("router_winners");
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "missing ordered router winners",
    );
    routed["router_winners"] = json!([WINNERS]);
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "winner sequences for two routers",
    );
    routed["router_winners"] = json!([WINNERS, &WINNERS[..7]]);
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "wrong number of routed race winners",
    );
    routed["router_winners"] = json!([WINNERS, WINNERS]);
    routed["router_winners"][1][0] = json!(0);
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "winner must be router 1 or 2",
    );
    routed["router_winners"] = json!([WINNERS, WINNERS]);
    routed["first_router_action_wins"] = json!(8);
    routed["second_router_action_wins"] = json!(0);
    fixture.rejects(
        "reopen/node1.log",
        &original,
        &routed.to_string(),
        "incorrect reopened router race receipt",
    );
}

#[test]
fn voter_boundaries_are_inclusive_and_failure_conflicts_with_a_zero_vm_exit() {
    let evidence = voter::check(
        &[
            "VOTER_READY slot=1",
            "VOTER_EXIT slot=1 signal=KILL status=137 start=7.25 end=12.25",
            "VOTER_DOWN slot=1",
            "VOTER_REJOINED slot=1",
            "VOTER_EXIT slot=1 signal=TERM status=0 start=12.25 end=30.25",
            "VOTER_FINISHED slot=1",
        ],
        Phase::Fresh,
        1,
    )
    .unwrap();
    assert_eq!(evidence[0]["elapsed_ms"], 5000);
    assert_eq!(evidence[1]["elapsed_ms"], 18000);
    let fixture = Fixture::new();
    fixture.rejects(
        "reopen/node7.log",
        "VOTER_FINISHED slot=3",
        "VOTER_FAIL slot=3 etcd did not exit after TERM",
        "missing voter completion",
    );
    fixture.rejects(
        "reopen/node7.log",
        "VOTER_EXIT slot=3",
        " VOTER_EXIT slot=3",
        "unexpected indentation",
    );
}
