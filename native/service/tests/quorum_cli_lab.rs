//! Exercise guest quorum preflight through the service binary. Rejection
//! cases require a local diagnostic and run without metadata or owner peers.
#![cfg(all(target_os = "linux", feature = "guest-lab"))]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

use sha2::{Digest, Sha256};
use std::{
    fs, net::Ipv4Addr, os::unix::fs::MetadataExt, path::Path, process::Command, time::Duration,
};
use support::TestRoot;
use tokio::net::TcpSocket;

const START: Duration = Duration::from_secs(5);
const VOTERS: [u16; 3] = [19201, 19202, 19203];
const OWNERS: [u16; 3] = [19101, 19102, 19103];
const SECOND_GROUP: [u16; 3] = [19104, 19105, 19106];
const ACKS: &str = "FORGE_MIRROR_ACKS";
const ACK_RANGE: &str = "quorum routers require two or three mirror acknowledgements";
const ACK_MISMATCH: &str = "FORGE_MIRROR_ACKS must match the immutable catalog configuration";
const OPERATORS: [(&str, usize); 6] = [
    ("status", 0),
    ("health", 0),
    ("prepare", 3),
    ("grow", 3),
    ("abort", 4),
    ("resume", 4),
];

fn service(mode: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg(mode);
    command
}

fn init(path: &Path) -> Command {
    let mut command = service("guest-quorum-init");
    command.arg(path);
    command
}

fn router(path: &Path, port: &str) -> Command {
    let mut command = service("guest-quorum-router");
    command.arg(path).arg(port);
    command
}

fn with_acks(mut command: Command, acks: Option<&str>) -> Command {
    if let Some(acks) = acks {
        command.env(ACKS, acks);
    }
    command
}

fn reject(root: &TestRoot, command: Command, reason: &str) {
    let invocation = format!("{command:?}");
    let Err(error) = root.start(command, START) else {
        panic!("{invocation} reached readiness during local validation");
    };
    assert!(error.cleanup_error.is_none(), "{invocation}: {error}");
    let exit = error
        .exit
        .as_ref()
        .unwrap_or_else(|| panic!("{invocation}: {error}"));
    assert_eq!(exit.status.code(), Some(1), "{invocation}: {error}");
    assert!(exit.stdout.is_empty(), "{invocation}: {error}");
    assert!(
        exit.stderr.contains(reason),
        "{invocation}: expected {reason:?}, got {error}"
    );
    assert!(
        !exit.stderr.contains("metadata quorum unavailable"),
        "{invocation} got as far as metadata discovery: {error}"
    );
}

fn body(voters: [u16; 3], groups: &[[u16; 3]]) -> Vec<u8> {
    // Independent encoding of the v1 fixture. No service bootstrap or
    // production codec is used to generate the file under test.
    let mut bytes = b"forge-catalog-config-v1\0".to_vec();
    bytes.extend(41u64.to_le_bytes());
    bytes.extend(1u64.to_le_bytes());
    for (port, id) in voters.into_iter().zip([11u64, 12, 13]) {
        bytes.extend(id.to_le_bytes());
        bytes.extend(port.to_le_bytes());
    }
    bytes.push(groups.len() as u8);
    for (index, port) in groups.iter().flatten().enumerate() {
        bytes.extend(port.to_le_bytes());
        bytes.extend([index as u8 + 101; 32]);
    }
    bytes
}

fn sealed(mut bytes: Vec<u8>) -> Vec<u8> {
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}

fn profile(voters: [u16; 3], two_copy: bool) -> Vec<u8> {
    let mut bytes = body(voters, &[OWNERS]);
    if two_copy {
        let magic = b"forge-catalog-config-2a\0";
        bytes[..magic.len()].copy_from_slice(magic);
    }
    sealed(bytes)
}

fn operator_command(path: &Path, operator: &str, tail: usize) -> Command {
    let mut command = service(&format!("guest-quorum-{operator}"));
    command
        .arg(path)
        .args(&["1", "1", "19104,19105,19106", "42"][..tail]);
    command
}

fn absent(path: &Path) {
    assert_eq!(
        path.symlink_metadata().unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
}

fn reject_with_file(root: &TestRoot, path: &Path, bytes: &[u8], command: Command, reason: &str) {
    fs::write(path, bytes).unwrap();
    let before = fs::metadata(path).unwrap();
    reject(root, command, reason);
    let after = fs::metadata(path).unwrap();
    assert_eq!(
        (after.dev(), after.ino(), after.mode()),
        (before.dev(), before.ino(), before.mode())
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn explicitly_guest_scoped_commands_reject_bad_arity_and_listener_ports() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    let config = path.to_str().unwrap();
    for (mode, args) in [
        ("guest-quorum-init", &[][..]),
        ("guest-quorum-init", &[config, "19201,19202,19203"][..]),
        (
            "guest-quorum-init",
            &[config, "19201,19202,19203", "19101,19102,19103"][..],
        ),
        ("guest-quorum-router", &[][..]),
        ("guest-quorum-router", &[config][..]),
        ("guest-quorum-router", &[config, "19000", "1"][..]),
        ("guest-quorum-pool", &[config][..]),
        ("guest-quorum-pool", &[config, "0"][..]),
        ("guest-quorum-pool", &[config, "19001"][..]),
        ("guest-quorum-pool-worker", &[config, "19000"][..]),
    ] {
        let mut child = service(mode);
        child.args(args);
        reject(&root, child, "invalid guest command");
        absent(&path);
    }
    for (port, reason) in [
        ("", "Empty"),
        ("localhost", "InvalidDigit"),
        ("-1", "InvalidDigit"),
        ("65536", "PosOverflow"),
    ] {
        reject(&root, router(&path, port), reason);
        absent(&path);
    }
}

#[test]
fn guest_pool_refuses_non_guest_bootstrap_before_listening() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    let bytes = profile([19202, 19201, 19203], true);
    let mut child = service("guest-quorum-pool");
    child.arg(&path).arg("19000");
    reject_with_file(
        &root,
        &path,
        &bytes,
        with_acks(child, Some("2")),
        "expected one guest owner triple and three fixed guest voters",
    );
}

#[test]
fn guest_pool_keeps_its_two_ack_requirement() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    let mut child = service("guest-quorum-pool");
    child.arg(&path).arg("19000");
    reject_with_file(
        &root,
        &path,
        &profile(VOTERS, false),
        with_acks(child, Some("3")),
        "FORGE_MIRROR_ACKS=3 requires a standard local quorum-pool",
    );
}

#[test]
fn guest_operator_aliases_reserve_their_arity_without_creating_a_store() {
    let root = TestRoot::new().unwrap();
    let args = ["catalog.conf", "1", "1", "19101,19102,19103", "42"];
    for (index, (operator, tail)) in OPERATORS.into_iter().enumerate() {
        let mode = format!("guest-quorum-{operator}");
        let fallback = root.store(&mode).unwrap();
        let diagnostic = format!("missing or invalid quorum-{operator} arguments");
        let refuse = |args: &[&str], reason: &str| {
            let mut child = service(&mode);
            child.args(args);
            reject(&root, child, reason);
            assert_eq!(fs::read_dir(&fallback).unwrap().count(), 0);
            assert_eq!(fs::read_dir(root.path()).unwrap().count(), index + 1);
        };

        refuse(&[], &diagnostic);
        if tail > 0 {
            refuse(&args[..tail], &diagnostic);
            refuse(&["0"], &diagnostic);
        } else {
            // The status and health forms take a file path, including "0".
            refuse(&["0"], "No such file or directory");
        }
        let correct = &args[..=tail];
        let extra = [correct, &["extra"]].concat();
        refuse(&extra, &diagnostic);
        refuse(correct, "No such file or directory");
    }
}

#[test]
fn quorum_health_rejects_bad_arguments_and_config_without_serving() {
    let root = TestRoot::new().unwrap();
    reject(
        &root,
        service("unknown-command"),
        " | guest-quorum-health CONFIG",
    );
    let config = root.path().join("health.conf");
    for mode in ["quorum-health", "guest-quorum-health"] {
        // A numeric CONFIG could otherwise be interpreted as PORT for
        // the existing directory named after the verb.
        let fallback = root.store(mode).unwrap();
        let command = |args: &[&str]| {
            let mut child = service(mode);
            child.args(args);
            child
        };
        let arity = "missing or invalid quorum-health arguments";
        reject(&root, command(&[]), arity);
        reject(&root, command(&["health.conf", "0"]), arity);
        reject(&root, command(&["0"]), "No such file or directory");
        reject(
            &root,
            command(&["health.conf"]),
            "No such file or directory",
        );
        absent(&config);
        reject_with_file(
            &root,
            &config,
            b"",
            command(&["health.conf"]),
            "invalid catalog configuration length",
        );
        fs::remove_file(&config).unwrap();
        assert_eq!(fs::read_dir(&fallback).unwrap().count(), 0);
    }
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2);
}

#[test]
fn guest_operator_aliases_reject_a_sealed_non_guest_topology() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    // Reserve all ports without listening. If an alias erroneously uses
    // ordinary loopback routing, no other local listener can answer it.
    let sockets: [_; 12] = std::array::from_fn(|_| {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        socket
    });
    let [v1, v2, v3, a, b, c, d, e, f, x, y, z] =
        std::array::from_fn(|i| sockets[i].local_addr().unwrap().port());
    let mut voters = [v1, v2, v3];
    voters.sort_unstable_by(|left, right| right.cmp(left));
    let fixture = sealed(body(voters, &[[a, b, c], [d, e, f]]));
    let target = format!("{x},{y},{z}");
    for (operator, tail) in OPERATORS {
        let mut child = service(&format!("guest-quorum-{operator}"));
        child.arg(&path).args(&["1", "1", &target, "42"][..tail]);
        reject_with_file(
            &root,
            &path,
            &fixture,
            child,
            "expected one guest owner triple and three fixed guest voters",
        );
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }
}

#[test]
fn guest_router_requires_the_fixed_ordered_voter_and_owner_layout() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    for (voters, groups) in [
        ([19201, 19202, 19204], &[OWNERS][..]),
        ([19202, 19201, 19203], &[OWNERS][..]),
        (VOTERS, &[[19102, 19101, 19103]][..]),
        (VOTERS, &[SECOND_GROUP][..]),
        (VOTERS, &[OWNERS, SECOND_GROUP][..]),
    ] {
        reject_with_file(
            &root,
            &path,
            &sealed(body(voters, groups)),
            router(&path, "19000"),
            "expected one guest owner triple and three fixed guest voters",
        );
    }

    let valid = sealed(body(VOTERS, &[OWNERS]));
    for port in VOTERS {
        reject_with_file(
            &root,
            &path,
            &valid,
            router(&path, &port.to_string()),
            "catalog ports must be distinct, nonzero and separate from owners and listener",
        );
    }
    for port in OWNERS {
        reject_with_file(
            &root,
            &path,
            &valid,
            router(&path, &port.to_string()),
            "replica ports must be distinct, nonzero and external to the router",
        );
    }
}

#[test]
fn malformed_local_configuration_is_rejected_before_contact() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    reject(&root, router(&path, "19000"), "No such file or directory");
    absent(&path);

    let good_body = body(VOTERS, &[OWNERS]);
    let valid = sealed(good_body.clone());
    let mut unknown = good_body.clone();
    unknown[0] ^= 1;
    for (bytes, reason) in [
        (vec![], "invalid catalog configuration length"),
        (
            valid[..valid.len() - 1].to_vec(),
            "invalid catalog configuration checksum",
        ),
        (
            sealed(good_body[..good_body.len() - 1].to_vec()),
            "invalid catalog owner record count",
        ),
        (sealed(unknown), "unsupported catalog configuration format"),
    ] {
        reject_with_file(&root, &path, &bytes, router(&path, "19000"), reason);
        reject_with_file(
            &root,
            &path,
            &bytes,
            init(&path),
            "catalog configuration already exists",
        );
    }
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
}

#[test]
fn inherited_policy_is_validated_by_both_guest_quorum_commands() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    for (name, value, reason) in [
        ("FORGE_MIRROR_ACKS", "1", ACK_RANGE),
        ("FORGE_MIRROR_ACKS", "4", ACK_RANGE),
        ("FORGE_MIRROR_ACKS", "bad", "InvalidDigit"),
        (
            "FORGE_CLUSTER_PARALLEL",
            "0",
            "FORGE_CLUSTER_PARALLEL is unsupported on quorum routers",
        ),
        (
            "FORGE_CLUSTER_READ_FALLBACK",
            "1",
            "FORGE_CLUSTER_READ_FALLBACK is unsupported on quorum routers",
        ),
        (
            "FORGE_EDGE_REPAIR",
            "1",
            "FORGE_EDGE_REPAIR is unsupported on quorum routers",
        ),
        (
            "FORGE_REQUIRE_EXISTING_STORE",
            "1",
            "FORGE_REQUIRE_EXISTING_STORE is unsupported on quorum routers",
        ),
        (
            "FORGE_LOCAL_VERIFY",
            "1",
            "FORGE_LOCAL_VERIFY is unsupported for this quorum role",
        ),
        (
            "FORGE_LOCAL_VERIFY",
            "2",
            "FORGE_LOCAL_VERIFY must be 0 or 1",
        ),
    ] {
        for mut command in [init(&path), router(&path, "19000")] {
            command.env(name, value);
            reject(&root, command, reason);
            absent(&path);
        }
    }
    let mut child = router(&path, "19000");
    child
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_LOCAL_VERIFY", "0");
    reject(&root, child, "No such file or directory");
    absent(&path);

    let mut child = init(&path);
    child
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_LOCAL_VERIFY", "0");
    reject_with_file(
        &root,
        &path,
        b"existing",
        child,
        "catalog configuration already exists",
    );
}

#[test]
fn only_copy_workers_accept_local_verification_among_quorum_operators() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("absent.conf");
    let args = ["1", "1", "19104,19105,19106", "42"];
    for prefix in ["", "guest-"] {
        for (operator, tail) in OPERATORS {
            let mode = format!("{prefix}quorum-{operator}");
            let worker = matches!(operator, "grow" | "resume");
            for (setting, reason) in [
                ("0", "No such file or directory"),
                (
                    "1",
                    if worker {
                        "No such file or directory"
                    } else {
                        "FORGE_LOCAL_VERIFY is unsupported for this quorum role"
                    },
                ),
                ("2", "FORGE_LOCAL_VERIFY must be 0 or 1"),
                ("invalid", "InvalidDigit"),
            ] {
                let mut child = service(&mode);
                child
                    .arg(&path)
                    .args(&args[..tail])
                    .env("FORGE_LOCAL_VERIFY", setting);
                reject(&root, child, reason);
                absent(&path);
                assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
            }
            if worker {
                let mut child = service(&mode);
                child
                    .arg(&path)
                    .args(&args[..tail])
                    .env("FORGE_LOCAL_VERIFY", "1")
                    .env("FORGE_MIRROR_ACKS", "2");
                reject(&root, child, "No such file or directory");
                absent(&path);
            }
        }
    }
}
#[test]
fn guest_router_and_operators_enforce_the_stored_ack_profile() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("catalog.conf");
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let port = socket.local_addr().unwrap().port().to_string();
    for two_copy in [false, true] {
        let bytes = profile(VOTERS, two_copy);
        let mismatches: &[_] = if two_copy {
            &[None, Some("3")]
        } else {
            &[Some("2")]
        };
        for (acks, reason) in mismatches
            .iter()
            .copied()
            .map(|acks| (acks, ACK_MISMATCH))
            .chain([(Some("1"), ACK_RANGE), (Some("4"), ACK_RANGE)])
        {
            let operators =
                OPERATORS.map(|(operator, tail)| operator_command(&path, operator, tail));
            for child in [router(&path, &port)].into_iter().chain(operators) {
                reject_with_file(&root, &path, &bytes, with_acks(child, acks), reason);
                assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
            }
        }
        let matching: &[_] = if two_copy {
            &[Some("2")]
        } else {
            &[None, Some("3")]
        };
        for &acks in matching {
            // The bound socket stops the router after local admission.
            // Operators use a non-guest voter order to stop before discovery.
            reject_with_file(
                &root,
                &path,
                &bytes,
                with_acks(router(&path, &port), acks),
                "AddrInUse",
            );
            reject_with_file(
                &root,
                &path,
                &bytes,
                with_acks(init(&path), acks),
                "catalog configuration already exists",
            );
            let wrong_topology = profile([VOTERS[1], VOTERS[0], VOTERS[2]], two_copy);
            for (operator, tail) in OPERATORS {
                reject_with_file(
                    &root,
                    &path,
                    &wrong_topology,
                    with_acks(operator_command(&path, operator, tail), acks),
                    "expected one guest owner triple and three fixed guest voters",
                );
            }
        }
    }
}

#[test]
fn standard_owner_in_guest_build_still_binds_ipv4_loopback() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("ordinary-owner").unwrap();
    // This is an ordinary owner command. The process binds a disposable
    // loopback port and announces readiness without dialing any peers.
    let mut owner = root.start(root.owner(&dir, 0), START).unwrap();
    assert_eq!(*owner.ready.address.ip(), Ipv4Addr::LOCALHOST);
    assert!(owner.ready.inventory.is_none());
    let exit = owner.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}
