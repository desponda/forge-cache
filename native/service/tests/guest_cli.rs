#![cfg(feature = "guest-lab")]

#[allow(dead_code)]
mod support;

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    fs::File, io::Read, os::unix::fs::MetadataExt, path::Path, process::Command, time::Duration,
};
use support::{Service, TestRoot};

const READY: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(5);
const LAB: [u16; 3] = [19101, 19102, 19103];

#[test]
fn owner_directory_is_not_reparsed_as_a_command() {
    let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
        .args(["guest-owner", "enroll", "19100"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("expected guest port"),
        "{output:?}"
    );
}

#[test]
fn invalid_lab_group_counts_are_rejected_before_enrollment() {
    for groups in ["0", "3", "5", "8", "02", "19101,19102,19103"] {
        let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .args(["guest-router", "unused", groups])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("expected 1, 2 or 4 guest groups"),
            "{output:?}"
        );
    }
}

#[test]
fn unsupported_lab_owner_ports_are_rejected_before_store_open() {
    for port in ["0", "19100", "19113", "65535"] {
        let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .args(["guest-owner", "unused", port])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("expected guest port 19101 through 19112"),
            "{output:?}"
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Enrollment {
    pins: [(u64, Vec<u8>); 2],
    receipt: (u64, [u8; 32]),
}

impl Enrollment {
    fn read(actions: &Path) -> Self {
        let pins = ["placement.v1", "members.v1"].map(|name| {
            let file = File::open(actions.join(name)).unwrap();
            let metadata = file.metadata().unwrap();
            let mut bytes = Vec::new();
            file.take(1025).read_to_end(&mut bytes).unwrap();
            assert!(metadata.is_file() && !bytes.is_empty() && bytes.len() <= 1024);
            (metadata.ino(), bytes)
        });
        assert!(!actions.join("members.pending").exists());
        let store = Store::open(actions, 16 << 20, 1024, 4096).unwrap();
        let receipt = store.placement_receipt().unwrap().unwrap();
        let fingerprint: [u8; 32] = Sha256::digest(&pins[1].1).into();
        assert_eq!(receipt, (1, fingerprint), "initial durable enrollment");
        Self { pins, receipt }
    }
}

fn stop(service: &mut Service) {
    let exit = service.terminate(EXIT).unwrap();
    assert_eq!(exit.status.code(), Some(0), "{exit:?}");
}

#[test]
fn guest_restart_rejects_incompatible_enrollment_without_changing_pins() {
    let root = TestRoot::new().unwrap();
    let mut owners: Vec<_> = [LAB[0], LAB[1], LAB[2], 0]
        .into_iter()
        .enumerate()
        .map(|(index, port)| {
            let dir = root.store(&format!("owner-{index}")).unwrap();
            root.start(root.owner(&dir, port), READY).unwrap()
        })
        .collect();
    let nonlab = owners[3].ready.address.port();
    assert!(!(19000..=19112).contains(&nonlab));

    for (name, ports, count, expected) in [
        (
            "different-count",
            LAB,
            "2",
            "cluster groups differ from committed membership",
        ),
        (
            "reordered-members",
            [LAB[1], LAB[0], LAB[2]],
            "1",
            "expected consecutive guest triples in link order",
        ),
        (
            "nonlab-member",
            [LAB[0], LAB[1], nonlab],
            "1",
            "expected consecutive guest triples in link order",
        ),
    ] {
        let actions = root.store(name).unwrap();
        let mut original = root
            .start(root.router(&actions, 0, &[ports]), READY)
            .unwrap();
        let router_port = original.ready.address.port();
        stop(&mut original);
        let before = Enrollment::read(&actions);

        // Normal enrollment uses loopback. No guest owner or private guest
        // link is needed because these restarts must fail during validation.
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .arg("guest-router")
            .arg(&actions)
            .arg(count);
        let refusal = root
            .start(command, READY)
            .err()
            .unwrap_or_else(|| panic!("guest router accepted {name}"));
        assert!(refusal.cleanup_error.is_none(), "{refusal}");
        let exit = refusal.exit.unwrap();
        assert_eq!(exit.status.code(), Some(1), "{name}: {exit:?}");
        assert!(exit.stdout.is_empty(), "{name}: {exit:?}");
        assert_eq!(exit.stderr.trim(), format!("Error: {expected:?}"), "{name}");
        assert_eq!(Enrollment::read(&actions), before, "{name}");

        let mut reopened = root
            .start(root.router(&actions, router_port, &[ports]), READY)
            .unwrap();
        assert_eq!(reopened.ready.address.port(), router_port);
        stop(&mut reopened);
        assert_eq!(Enrollment::read(&actions), before, "{name} after reopen");
    }
    for owner in &mut owners {
        stop(owner);
    }
}
