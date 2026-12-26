#![cfg(feature = "guest-lab")]

#[allow(dead_code)]
mod support;

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::Path,
    process::Command,
    sync::Mutex,
    time::Duration,
};
use support::{Service, TestRoot};

const READY: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(5);
const LAB: [u16; 3] = [19101, 19102, 19103];
// The explicit guest-router command always listens on 19000.
static ROUTER_PORT: Mutex<()> = Mutex::new(());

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
    for groups in ["0", "5", "8", "02", "19101,19102,19103"] {
        let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .env_clear()
            .args(["guest-router", "unused", groups])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("expected 1, 2, 3 or 4 guest groups"),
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

#[test]
fn guest_prefill_opt_in_reaches_link_validation_without_relaxing_other_options() {
    for (port, prefill, other, expected) in [
        (
            "19100",
            "1",
            None,
            "expected guest port 19101 through 19112",
        ),
        (
            "19101",
            "2",
            None,
            "prefill requires a standard owner and a value of 0 or 1",
        ),
        (
            "19101",
            "1",
            Some(("FORGE_RETENTION", "fifo")),
            "prefill requires a standard owner and a value of 0 or 1",
        ),
        (
            "19100",
            "1",
            Some(("FORGE_LOCAL_VERIFY", "1")),
            "expected guest port 19101 through 19112",
        ),
        (
            "19101",
            "1",
            Some(("FORGE_LOCAL_VERIFY", "2")),
            "FORGE_LOCAL_VERIFY must be 0 or 1",
        ),
        (
            "19101",
            "1",
            Some(("FORGE_INVENTORY_PORT", "0")),
            "expected a standard guest owner",
        ),
    ] {
        let root = TestRoot::new().unwrap();
        let store = root.store("owner").unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .env("FORGE_PREFILL_SOURCE", prefill)
            .arg("guest-owner")
            .arg(&store)
            .arg(port);
        if let Some((key, value)) = other {
            command.env(key, value);
        }
        assert_refused(&root, command, expected);
        assert!(fs::read_dir(&store).unwrap().next().is_none());
    }
}

#[test]
fn incomplete_large_guest_owner_refuses_before_store_open() {
    let root = TestRoot::new().unwrap();
    let mut owner = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    // Keep the pre-fix path from creating a store or reaching bind.
    owner
        .env_clear()
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .args(["guest-owner", "--large", "19101"]);
    assert_refused(&root, owner, "invalid guest command");
    assert!(matches!(
        root.path().join("--large").symlink_metadata(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    ));
}

#[test]
fn reserved_large_flag_never_selects_a_standard_guest_router_role() {
    let root = TestRoot::new().unwrap();
    let reserved = root.path().join("--large");
    // A preexisting CONFIG spelling makes the old init path stop before
    // contacting voters. The parser must refuse the flag before that check.
    fs::write(&reserved, b"sentinel").unwrap();
    for args in [
        &["guest-quorum-init", "--large"][..],
        &["guest-router", "--large", "0"],
        &["guest-health", "--large"],
        &["guest-quorum-router", "--large", "19000"],
        &[
            "guest-quorum-prepare",
            "unused",
            "--large",
            "1",
            "19104,19105,19106",
        ],
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().args(args);
        assert_refused(&root, command, "invalid guest command");
        assert_eq!(fs::read(&reserved).unwrap(), b"sentinel");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn large_guest_owner_requires_opt_in_exact_slot_and_private_store() {
    let root = TestRoot::new().unwrap();
    let outside = root.store("outside").unwrap();
    let owner = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().arg("guest-owner").args(args);
        command
    };
    let mut implicit = owner(&[outside.to_str().unwrap(), "19101"]);
    implicit
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1");
    assert_refused(
        &root,
        implicit,
        "FORGE_LARGE_BLOBS requires a dedicated standard owner",
    );

    for (args, setting, expected) in [
        (
            ["--large", outside.to_str().unwrap(), "19101"],
            None,
            "large guest owner requires /data/store",
        ),
        (
            ["--large", "/data/store", "19107"],
            None,
            "large guest owner requires port 19101 through 19106",
        ),
        (
            ["--large", "/data/store", "19101"],
            Some(("FORGE_LARGE_INVENTORY", "0")),
            "large guest owner requires FORGE_LARGE_BLOBS=1 and FORGE_LARGE_INVENTORY=1",
        ),
        (
            ["--large", "/data/store", "19101"],
            Some(("FORGE_LOCAL_VERIFY", "1")),
            "FORGE_LOCAL_VERIFY must be off on a large guest owner",
        ),
        (
            ["--large", "/data/store", "19101"],
            Some(("FORGE_PREFILL_SOURCE", "1")),
            "FORGE_PREFILL_SOURCE must be off on a large guest owner",
        ),
    ] {
        let mut command = owner(&args);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1");
        if let Some((key, value)) = setting {
            command.env(key, value);
        }
        assert_refused(&root, command, expected);
    }
    assert!(outside.read_dir().unwrap().next().is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn large_guest_catalog_refuses_wrong_roles_paths_or_settings_before_io() {
    const SPOOL: &str = "FORGE_CLUSTER_SPOOL_DIR";
    let root = TestRoot::new().unwrap();
    let foreign = root.path().join("catalog.conf");
    let scratch = root.store("scratch").unwrap();
    let blocked_spool = "FORGE_CLUSTER_SPOOL_DIR requires cluster, local-cluster, a large quorum router or a large quorum copy worker";
    for (args, setting, expected) in [
        (
            vec!["guest-quorum-init", "--large", foreign.to_str().unwrap()],
            None,
            "large guest catalog requires /data/catalog.conf",
        ),
        (
            vec!["guest-quorum-init", "--large", "/data/catalog.conf"],
            Some(("FORGE_MIRROR_ACKS", "3")),
            "large guest catalog requires FORGE_MIRROR_ACKS=2",
        ),
        (
            vec!["guest-quorum-health", "--large", "/data/catalog.conf"],
            Some(("FORGE_LOCAL_VERIFY", "1")),
            "large guest catalog requires FORGE_LOCAL_VERIFY off",
        ),
        (
            vec![
                "guest-quorum-prepare",
                "--large",
                "/data/catalog.conf",
                "1",
                "1",
                "19107,19108,19109",
            ],
            None,
            "large guest append requires generation 1 and destination 19104,19105,19106",
        ),
        (
            vec![
                "guest-quorum-grow",
                "--large",
                "/data/catalog.conf",
                "1",
                "1",
                "19104,19105,19106",
            ],
            None,
            "large guest copy worker requires FORGE_CLUSTER_SPOOL_DIR=/data/copy-spool",
        ),
        (
            vec![
                "guest-quorum-resume",
                "--large",
                "/data/catalog.conf",
                "1",
                "1",
                "19104,19105,19106",
                "44",
            ],
            Some((SPOOL, scratch.to_str().unwrap())),
            "large guest copy worker requires FORGE_CLUSTER_SPOOL_DIR=/data/copy-spool",
        ),
        (
            vec![
                "guest-quorum-grow",
                "/data/catalog.conf",
                "1",
                "1",
                "19104,19105,19106",
            ],
            Some((SPOOL, "/data/copy-spool")),
            blocked_spool,
        ),
        (
            vec![
                "guest-quorum-prepare",
                "--large",
                "/data/catalog.conf",
                "1",
                "1",
                "19104,19105,19106",
            ],
            Some((SPOOL, "/data/copy-spool")),
            blocked_spool,
        ),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().env("FORGE_MIRROR_ACKS", "2").args(args);
        if let Some((key, value)) = setting {
            command.env(key, value);
        }
        assert_refused(&root, command, expected);
    }
    assert!(!foreign.exists());
    assert!(scratch.read_dir().unwrap().next().is_none());
}

fn assert_refused(root: &TestRoot, command: Command, expected: &str) {
    let refusal = root
        .start(command, READY)
        .err()
        .unwrap_or_else(|| panic!("expected refusal {expected}"));
    assert!(refusal.cleanup_error.is_none(), "{refusal}");
    let exit = refusal.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert_eq!(exit.stderr.trim(), format!("Error: {expected:?}"));
}

#[derive(Debug, PartialEq, Eq)]
struct Enrollment {
    pins: [(u64, Vec<u8>); 2],
    receipt: (u64, [u8; 32]),
}

impl Enrollment {
    fn read(actions: &Path, generation: u64) -> Self {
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
        assert_eq!(receipt, (generation, fingerprint), "durable enrollment");
        Self { pins, receipt }
    }
}

fn stop(service: &mut Service) {
    let exit = service.terminate(EXIT).unwrap();
    assert_eq!(exit.status.code(), Some(0), "{exit:?}");
}

#[test]
fn guest_restart_rejects_incompatible_enrollment_without_changing_pins() {
    let _port = ROUTER_PORT.lock().unwrap();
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
        stop(&mut original);
        let before = Enrollment::read(&actions, 1);

        // Normal enrollment uses loopback. No guest owner or private guest
        // link is needed because these restarts must fail during validation.
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .arg("guest-router")
            .arg(&actions)
            .arg(count);
        assert_refused(&root, command, expected);
        assert_eq!(Enrollment::read(&actions, 1), before, "{name}");

        let mut reopened = root
            .start(root.router(&actions, 0, &[ports]), READY)
            .unwrap();
        stop(&mut reopened);
        assert_eq!(Enrollment::read(&actions, 1), before, "{name} after reopen");
    }
    for owner in &mut owners {
        stop(owner);
    }
}

#[test]
fn three_guest_groups_require_a_committed_ordered_growth() {
    let _port = ROUTER_PORT.lock().unwrap();
    let root = TestRoot::new().unwrap();
    let router = |actions: &Path| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .arg("guest-router")
            .arg(actions)
            .arg("3");
        command
    };

    let fresh = root.store("fresh-three").unwrap();
    let refusal = root.start(router(&fresh), READY).err().unwrap();
    assert!(refusal.cleanup_error.is_none(), "{refusal}");
    let exit = refusal.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr.contains("expected 1, 2, 4 or 8 initial groups"),
        "{exit:?}"
    );
    assert!(fs::read_dir(&fresh).unwrap().next().is_none());

    for (name, triple) in [
        ("ordered", "19107,19108,19109"),
        ("reordered", "19108,19107,19109"),
    ] {
        let actions = root.store(name).unwrap();
        grow_empty_fixture(&root, &actions, name, triple);
        let before = Enrollment::read(&actions, 2);
        if name == "ordered" {
            // An enrolled strict router can reopen without contacting owners.
            let mut service = root.start(router(&actions), READY).unwrap();
            assert_eq!(service.ready.address.port(), 19000);
            stop(&mut service);
        } else {
            assert_refused(
                &root,
                router(&actions),
                "cluster groups differ from committed membership",
            );
        }
        assert_eq!(Enrollment::read(&actions, 2), before);
    }
}

fn grow_empty_fixture(root: &TestRoot, actions: &Path, name: &str, triple: &str) {
    let paths: Vec<_> = (0..9)
        .map(|i| root.store(&format!("{name}-owner-{i}")).unwrap())
        .collect();
    // Bootstrap two empty groups without guest addresses. Only the real
    // stopped grow command publishes generation two and its placement receipt.
    let body = "forge-static-v1\n[[19101,19102,19103],[19104,19105,19106]]\n";
    let layout = format!("{body}{:x}\n", Sha256::digest(body.as_bytes()));
    fs::write(actions.join("placement.v1"), &layout).unwrap();
    let mut members = b"forge-members-v1\0".to_vec();
    members.extend_from_slice(&1u64.to_le_bytes());
    for path in &paths[..6] {
        let mut owner = Store::open(path, 16 << 20, 1024, 4096).unwrap();
        members.extend_from_slice(&owner.ensure_member_id().unwrap());
    }
    let checksum = Sha256::new()
        .chain_update(&layout)
        .chain_update(&members)
        .finalize();
    members.extend_from_slice(&checksum);
    fs::write(actions.join("members.v1"), &members).unwrap();
    Store::open(actions, 16 << 20, 1024, 4096)
        .unwrap()
        .accept_placement(1, Sha256::digest(&members).into())
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
        .env_clear()
        .arg("grow")
        .arg(actions)
        .args(["2", triple])
        .args(paths)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}
