//! Role, profile and option checks without starting voters or owners.
use super::{
    SERVING, TestRoot, assert_no_contacts, catalog_wire, listeners, reject, service, serving,
    triple,
};
use sha2::{Digest, Sha256};
use std::{ffi::OsStr, fs, os::unix::ffi::OsStrExt};

const SETTING: &str = "FORGE_LARGE_REPAIR_VERIFY";
const VERIFY: &str = "FORGE_LOCAL_VERIFY";

#[test]
fn compact_repair_settings_fail_before_opening_the_bootstrap() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("absent.conf");
    for verb in SERVING {
        for value in ["", "2", "true", "01", "+1", "1 ", "١"]
            .into_iter()
            .map(OsStr::new)
            .chain([OsStr::from_bytes(b"1\xff")])
        {
            reject(
                &root,
                serving(verb, &config, 19079)
                    .env(SETTING, value)
                    .env(VERIFY, "1"),
                "FORGE_LARGE_REPAIR_VERIFY must be 0 or 1",
            );
        }
        reject(
            &root,
            serving(verb, &config, 19079).env(SETTING, "1"),
            "FORGE_LARGE_REPAIR_VERIFY requires FORGE_LOCAL_VERIFY=1",
        );
        reject(
            &root,
            serving(verb, &config, 19079)
                .env(SETTING, "1")
                .env(VERIFY, "0"),
            "FORGE_LARGE_REPAIR_VERIFY requires FORGE_LOCAL_VERIFY=1",
        );
        reject(
            &root,
            serving(verb, &config, 19079)
                .env(SETTING, "1")
                .env(VERIFY, "1")
                .env("FORGE_MIRROR_ACKS", "3"),
            "requires FORGE_MIRROR_ACKS=2",
        );
    }
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[test]
fn only_large_two_ack_catalogs_can_enable_compact_repair() {
    let root = TestRoot::new().unwrap();
    let endpoints = listeners::<7>();
    let [a, b, c, d, e, f, port] = endpoints.each_ref().map(|l| l.local_addr().unwrap().port());
    let mut bytes = catalog_wire::configuration([a, b, c], [d, e, f], [[1; 32], [2; 32], [3; 32]]);
    for (name, magic) in [
        ("standard.conf", b"forge-catalog-config-2a\0"),
        ("large.conf", b"forge-catalog-config-2L\0"),
    ] {
        let config = root.path().join(name);
        bytes.truncate(bytes.len() - 32);
        bytes[..magic.len()].copy_from_slice(magic);
        bytes.extend(Sha256::digest(&bytes));
        fs::write(&config, &bytes).unwrap();
        for verb in SERVING {
            let large = name == "large.conf";
            // Exercise the next profile check without relying on the host's
            // localized bind error or contacting a voter.
            let next_check = if !large && verb == "quorum-pool" {
                "standard quorum-pool cannot use a scratch directory"
            } else {
                "FORGE_CLUSTER_SPOOL_DIR"
            };
            for (setting, verifier) in [(None, "1"), (Some("0"), "0"), (Some("1"), "1")] {
                let mut command = serving(verb, &config, port);
                command.env(VERIFY, verifier);
                if !large {
                    command.env("FORGE_CLUSTER_SPOOL_DIR", root.path());
                }
                if let Some(value) = setting {
                    command.env(SETTING, value);
                }
                let expected = if setting == Some("1") && !large {
                    "FORGE_LARGE_REPAIR_VERIFY requires a shared large two-ack catalog"
                } else {
                    next_check
                };
                reject(&root, &mut command, expected);
                assert_no_contacts(&endpoints);
                assert_eq!(fs::read(&config).unwrap(), bytes);
            }
        }
    }
    assert_eq!(root.path().read_dir().unwrap().count(), 2);
}

#[test]
fn compact_repair_rejects_explicit_values_on_other_roles() {
    let root = TestRoot::new().unwrap();
    let state = root.store("state").unwrap();
    let dir = state.to_str().unwrap();
    let config = state.join("absent.conf");
    let file = config.to_str().unwrap();
    let endpoints = listeners::<6>();
    let [a, b, c, d, e, f] = endpoints.each_ref().map(|l| l.local_addr().unwrap().port());
    let voters = triple([a, b, c]);
    let owners = triple([d, e, f]);
    let commands: &[(&str, &[&str])] = &[
        ("cluster", &[dir, "0", &owners]),
        ("cluster-current", &[dir, "0"]),
        ("prepare-member", &["--large", dir]),
        ("quorum-init-large", &[file, &voters, &owners]),
        ("quorum-status", &[file]),
        ("quorum-grow", &[file, "1", "1", &owners]),
        ("guest-quorum-router", &[file, "19000"]),
        ("guest-quorum-pool", &[file, "19000"]),
        (
            "guest-quorum-pool-worker",
            &["1", file, "19000", "1", "pin"],
        ),
    ];
    let role = "FORGE_LARGE_REPAIR_VERIFY requires a local quorum router or pool";
    for value in ["0", "1"] {
        for &(verb, args) in commands {
            reject(&root, service(verb).args(args).env(SETTING, value), role);
        }
        reject(
            &root,
            root.owner(&state, 0)
                .env("FORGE_LARGE_BLOBS", "1")
                .env(SETTING, value),
            role,
        );
        assert!(state.read_dir().unwrap().next().is_none());
        assert_no_contacts(&endpoints);
    }
}
