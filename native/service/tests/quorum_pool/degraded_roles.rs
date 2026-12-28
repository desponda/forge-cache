//! Startup validation for the optional shared-large ActionCache write policy.
#[path = "../support/catalog_rpc.rs"]
#[allow(dead_code)]
mod catalog_wire;
#[path = "compact_repair_roles.rs"]
mod compact_repair_roles;

use super::{TestRoot, refusal, service, triple};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr, fs, io::ErrorKind, net::TcpListener, os::unix::ffi::OsStrExt, path::Path,
    process::Command,
};

const SETTING: &str = "FORGE_LARGE_ACTION_ACKS";
const ROLE: &str = "FORGE_LARGE_ACTION_ACKS requires a local quorum router or pool";
const VALUE: &str = "FORGE_LARGE_ACTION_ACKS must be 2 or 3";
const PROFILE: &str = "FORGE_LARGE_ACTION_ACKS requires a shared large catalog";
const SERVING: [&str; 2] = ["quorum-router", "quorum-pool"];

fn serving(verb: &str, config: &Path, port: u16) -> Command {
    let mut command = service(verb);
    command
        .arg(config)
        .arg(port.to_string())
        .env("FORGE_MIRROR_ACKS", "2");
    command
}

fn reject(root: &TestRoot, command: &mut Command, reason: &str) {
    let diagnostic = refusal(command.current_dir(root.path()));
    assert!(diagnostic.contains(reason), "{command:?}: {diagnostic}");
}

fn listeners<const N: usize>() -> [TcpListener; N] {
    std::array::from_fn(|_| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    })
}

fn assert_no_contacts(listeners: &[TcpListener]) {
    for listener in listeners {
        let rejected = listener
            .accept()
            .expect_err("CLI contacted a reserved endpoint");
        assert_eq!(rejected.kind(), ErrorKind::WouldBlock);
    }
}

#[test]
fn refuses_malformed_ack_values_before_catalog_io() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("absent.conf");
    let invalid = [
        "", "0", "1", "4", "+2", "02", " 2", "3 ", "٢", "2,3", "true",
    ];
    for verb in SERVING {
        for value in invalid
            .into_iter()
            .map(OsStr::new)
            .chain([OsStr::from_bytes(b"2\xff")])
        {
            reject(
                &root,
                serving(verb, &config, 19079).env(SETTING, value),
                VALUE,
            );
            assert!(root.path().read_dir().unwrap().next().is_none());
        }
    }
}

#[test]
fn strict_pool_checks_enrollment_before_binding_or_contacting_voters() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("catalog.conf");
    let sockets = listeners::<7>();
    let [a, b, c, d, e, f, port] = sockets.each_ref().map(|s| s.local_addr().unwrap().port());
    let mut bytes = catalog_wire::configuration([a, b, c], [d, e, f], [[1; 32], [2; 32], [3; 32]]);
    fs::write(&config, &bytes).unwrap();
    let pool = || serving("quorum-pool", &config, port);
    let acks = "FORGE_MIRROR_ACKS";
    let mismatch = "FORGE_MIRROR_ACKS must match the immutable catalog configuration";
    reject(
        &root,
        pool().env_remove(acks),
        "quorum-pool requires explicit FORGE_MIRROR_ACKS",
    );
    reject(&root, &mut pool(), mismatch);
    reject(&root, pool().env(acks, "3").env(SETTING, "2"), PROFILE);
    reject(
        &root,
        pool()
            .env(acks, "3")
            .env("FORGE_CLUSTER_SPOOL_DIR", root.path()),
        "standard quorum-pool cannot use a scratch directory",
    );
    // The valid v1 policy reaches the deliberately occupied listener.
    let busy = rustix::io::Errno::ADDRINUSE.raw_os_error();
    reject(&root, pool().env(acks, "3"), &format!("(os error {busy})"));
    for (magic, reason) in [
        (b"forge-catalog-config-2a\0", mismatch),
        (b"forge-catalog-config-2L\0", mismatch),
        (
            b"forge-catalog-config-1S\0",
            "FORGE_MIRROR_ACKS=3 requires a standard local quorum-pool",
        ),
    ] {
        bytes.truncate(bytes.len() - 32);
        bytes[..magic.len()].copy_from_slice(magic);
        bytes.extend(Sha256::digest(&bytes));
        fs::write(&config, &bytes).unwrap();
        reject(&root, pool().env(acks, "3"), reason);
    }
    assert_no_contacts(&sockets);
}

#[test]
fn checks_the_catalog_profile_before_voter_io() {
    let root = TestRoot::new().unwrap();
    let listeners = listeners::<7>();
    let [a, b, c, d, e, f, port] = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let mut bytes = catalog_wire::configuration([a, b, c], [d, e, f], [[1; 32], [2; 32], [3; 32]]);
    for (magic, name) in [
        (b"forge-catalog-config-2a\0", "standard.conf"),
        (b"forge-catalog-config-2L\0", "large.conf"),
    ] {
        // Reuse the fixture's immutable roster and seal the explicit profile magic.
        bytes.truncate(bytes.len() - 32);
        bytes[..magic.len()].copy_from_slice(magic);
        bytes.extend(Sha256::digest(&bytes));
        let config = root.path().join(name);
        fs::write(&config, &bytes).unwrap();

        for verb in SERVING {
            if name == "standard.conf" {
                for value in ["2", "3"] {
                    reject(
                        &root,
                        serving(verb, &config, port).env(SETTING, value),
                        PROFILE,
                    );
                }
            } else {
                // Deliberately omit scratch so these valid settings get only
                // as far as the next local startup check, without any voters.
                for value in [None, Some("2"), Some("3")] {
                    let mut command = serving(verb, &config, port);
                    if let Some(value) = value {
                        command.env(SETTING, value);
                    }
                    reject(&root, &mut command, "FORGE_CLUSTER_SPOOL_DIR");
                }
            }
            assert_eq!(fs::read(&config).unwrap(), bytes);
            assert_no_contacts(&listeners);
        }
    }
    assert_eq!(root.path().read_dir().unwrap().count(), 2);
}

#[test]
fn explicit_strict_and_degraded_values_refuse_unsupported_roles() {
    let root = TestRoot::new().unwrap();
    let state = root.store("state").unwrap();
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let config = state.join("absent.conf");
    let dir = state.to_str().unwrap();
    let file = config.to_str().unwrap();
    let listeners = listeners::<6>();
    let [a, b, c, d, e, f] = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let voters = triple([a, b, c]);
    let owners = triple([d, e, f]);
    let owner = d.to_string();
    let old = "a".repeat(64);
    let new = "b".repeat(64);
    let commands: &[(&str, &[&str])] = &[
        ("prepare-member", &["--large", dir]),
        ("frontend", &[&owner, "0"]),
        ("cluster", &[dir, "0", &owners]),
        ("cluster-current", &[dir, "0"]),
        ("cluster-edge", &[dir, "0", &owner]),
        ("quorum-init-large", &[file, &voters, &owners]),
        ("quorum-status", &[file]),
        ("quorum-prepare", &[file, "1", "1", &owners]),
        ("quorum-grow", &[file, "1", "1", &owners]),
        ("quorum-resume", &[file, "1", "1", &owners, "1"]),
        ("quorum-replace", &[file, "1", &owner, &old, &new]),
        ("quorum-rebuild", &[file, "1", &owner, &new, "1"]),
        ("maintenance", &["compact", dir]),
        ("guest-quorum-router", &[file, "19000"]),
        ("guest-quorum-pool", &[file, "19000"]),
        (
            "guest-quorum-grow",
            &["--large", file, "1", "1", "19104,19105,19106"],
        ),
    ];
    for value in ["2", "3"] {
        for &(verb, args) in commands {
            let mut command = service(verb);
            command.args(args).env(SETTING, value);
            if verb == "cluster" {
                command.env("FORGE_CLUSTER_SPOOL_DIR", &spool);
            }
            if verb == "cluster" || verb.contains("quorum-") {
                command.env("FORGE_MIRROR_ACKS", "2");
            }
            reject(&root, &mut command, ROLE);
        }
        for large in ["0", "1"] {
            let mut command = root.owner(&state, 0);
            command.env("FORGE_LARGE_BLOBS", large).env(SETTING, value);
            reject(&root, &mut command, ROLE);
        }
        assert!(state.read_dir().unwrap().next().is_none());
        assert!(spool.read_dir().unwrap().next().is_none());
        assert_eq!(root.path().read_dir().unwrap().count(), 2);
        assert_no_contacts(&listeners);
    }
}
