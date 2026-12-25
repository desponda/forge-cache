use super::pending;
use crate::pending::tests::fixture;
use std::{fs, path::PathBuf};

struct Capture(PathBuf);

impl Drop for Capture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn boot(run: usize, node: usize, cold: bool) -> String {
    format!(
        "{run:08x}-2222-4333-8444-{:012x}",
        node + if cold { 10 } else { 0 }
    )
}

const KERNEL: &str = "Linux fixture aarch64 Linux";
const TERMINAL: &str = "FORGE_VM_EXIT=0";

fn capture(run: usize, strict: bool) -> Capture {
    let root = std::env::temp_dir().join(format!(
        "forge-pending-provenance-{}-{run}-{strict}",
        std::process::id()
    ));
    fs::create_dir(&root).unwrap();
    let result = Capture(root);
    let batch = run == 1;
    let order = if batch {
        "guest-batch-first"
    } else {
        "guest-stream-first"
    };
    let (fresh, reopen) = fixture(batch);
    for (phase, mut control) in [("fresh", fresh), ("reopen", reopen)] {
        let cold = phase == "reopen";
        let dir = result.0.join(phase);
        fs::create_dir(&dir).unwrap();
        let controller = boot(run, 1, cold);
        let old = control[0].split_once("boot=").unwrap().1.to_string();
        for row in &mut control {
            *row = row.replace(&old, &controller);
        }
        control.insert(0, KERNEL.into());
        control.push(TERMINAL.into());
        fs::write(dir.join("node1.log"), control.join("\n") + "\n").unwrap();

        let mut host = Vec::new();
        if strict {
            host.push(format!("HOST_PENDING phase={phase} order={order}"));
            for node in 1..=10 {
                host.push(format!(
                    "HOST_SLOT slot={node} boot={} disk={run}:{}",
                    boot(run, node, cold),
                    100 + node
                ));
            }
        }
        let mut offline = Vec::new();
        let mut rejoined = Vec::new();
        for node in 2..=10 {
            let (label, slot, endpoint) = if node <= 7 {
                let slot = node - 1;
                (
                    "OWNER",
                    slot,
                    format!("192.0.2.{}:{}", 4 * slot - 2, 19100 + slot),
                )
            } else {
                let slot = node - 7;
                (
                    "VOTER",
                    slot,
                    format!("http://198.51.100.{}:{}", slot + 1, 19200 + slot),
                )
            };
            let boot_id = boot(run, node, cold);
            let context = format!("slot={slot} phase={phase}");
            let pinned = format!("{context} boot={boot_id}");
            let identity = format!("VOTER_IDENTITY {context} cluster={run} member={node}");
            let mut rows = vec![KERNEL.to_string()];
            if cold {
                rows.push(format!(
                    "OUTAGE_DISK role={} slot={slot} previous={}",
                    label.to_lowercase(),
                    boot(run, node, false)
                ));
            }
            if label == "VOTER" {
                rows.push(identity.clone());
            }
            rows.push(format!("{label}_READY {pinned} endpoint={endpoint}"));
            if !cold && (node == 7 || node == 10) {
                let stopped = format!(
                    "{label}_OFFLINE {pinned} endpoint={endpoint} pid=11 birth=21 status=137"
                );
                let restarted =
                    format!("{label}_REJOINED {pinned} endpoint={endpoint} pid=12 birth=22");
                offline.push(format!("HOST_WITNESS {stopped}"));
                rejoined.push(format!("HOST_WITNESS {restarted}"));
                rows.push(stopped);
                if label == "VOTER" {
                    rows.push(identity);
                }
                rows.push(restarted);
            }
            rows.push(format!(
                "{label}_LOG slot={slot} active_bytes=12 shutdown_bytes=21"
            ));
            rows.push(format!("{label}_COMPLETE {pinned} status=0"));
            rows.push(TERMINAL.into());
            fs::write(dir.join(format!("node{node}.log")), rows.join("\n") + "\n").unwrap();
        }
        if strict {
            host.extend(offline);
            host.extend(rejoined);
        }
        for slot in 1..=3 {
            host.push(format!(
                "LAN phase={phase} boot={controller} slot={slot} sent=100 dropped=0 retries=0"
            ));
        }
        fs::write(dir.join("host.log"), host.join("\n") + "\n").unwrap();
    }
    result
}

impl Capture {
    fn donate(&self, original: &Self, nodes: &[usize]) -> Vec<(PathBuf, Vec<u8>)> {
        let mut saved = Vec::new();
        for phase in ["fresh", "reopen"] {
            for node in nodes {
                let name = format!("{phase}/node{node}.log");
                let dest = original.0.join(&name);
                saved.push((dest.clone(), fs::read(&dest).unwrap()));
                fs::copy(self.0.join(name), dest).unwrap();
            }
        }
        saved
    }
}

#[test]
fn genuine_ordered_capture_rejects_paired_cross_trial_role_splices() {
    for strict in [false, true] {
        let batch = capture(1, strict);
        let stream = capture(2, strict);
        for (target, donor) in [(&batch, &stream), (&stream, &batch)] {
            let expected = if strict { 2 } else { 1 };
            let report = pending(&target.0, strict).unwrap();
            assert_eq!(
                report["schema"],
                format!("forge-quorum-pending-guests-v{expected}")
            );
            assert_eq!(report["matched_role_disks"], 9);
            if strict {
                assert_eq!(report["launcher_bound_slots"], 10);
                assert_eq!(report["launcher_matched_disks"], 10);
                assert_eq!(report["launcher_outage_witnesses"], 4);
            } else {
                assert!(report.get("launcher_bound_slots").is_none());
                assert!(pending(&target.0, true).is_err());
            }
            for slots in [&[7][..], &[8, 9, 10], &[2, 3, 4, 5, 6, 7, 8, 9, 10]] {
                let saved = donor.donate(target, slots);
                let output = pending(&target.0, strict);
                if strict {
                    assert_eq!(
                        output.unwrap_err(),
                        "launcher readiness boot does not match guest slot"
                    );
                } else {
                    assert!(
                        output.is_ok(),
                        "legacy parser admits a paired same-slot substitution"
                    );
                }
                for (file, contents) in saved {
                    fs::write(file, contents).unwrap();
                }
            }
        }
    }
}

#[test]
fn host_must_match_ordered_boots_disks_and_live_witnesses() {
    let run = capture(3, true);
    assert!(pending(&run.0, true).is_ok());
    for (phase, from, to, expected) in [
        (
            "reopen",
            "order=guest-stream-first",
            "order=guest-batch-first",
            "provenance",
        ),
        ("reopen", "disk=3:101", "disk=3:111", "disk changed"),
        ("reopen", "disk=3:101", "disk=3:102", "reused a disk"),
        (
            "reopen",
            "disk=3:101",
            "disk=3:0101",
            "invalid launcher disk inode",
        ),
        ("fresh", "status=137", "status=0", "outage witness differs"),
        (
            "fresh",
            "HOST_SLOT slot=1",
            "HOST_SLOT slot=2",
            "does not match guest slot",
        ),
        (
            "fresh",
            "HOST_WITNESS OWNER_REJOINED",
            "HOST_WITNESS OWNER_OFFLINE",
            "outage witness differs",
        ),
    ] {
        let file = run.0.join(phase).join("host.log");
        let original = fs::read_to_string(&file).unwrap();
        let changed = original.replacen(from, to, 1);
        assert_ne!(original, changed);
        fs::write(&file, changed).unwrap();
        assert!(pending(&run.0, true).unwrap_err().contains(expected));
        fs::write(file, original).unwrap();
    }
}
