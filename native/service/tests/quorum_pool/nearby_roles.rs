//! Loopback CLI validation before catalog or storage initialization.
use super::{TestRoot, refusal, service, triple};
use std::{net::TcpListener, path::Path, process::Command};

const SETTING: &str = "FORGE_NEAR_OWNER_IDS";
const ROLE: &str = "FORGE_NEAR_OWNER_IDS requires a local quorum router or pool";
const MALFORMED: &str =
    "FORGE_NEAR_OWNER_IDS must list 1 to 24 distinct lowercase nonzero owner IDs";

fn reject(root: &TestRoot, state: &Path, cmd: &mut Command, value: &str, reason: &str) {
    cmd.current_dir(root.path()).env(SETTING, value);
    let diagnostic = refusal(cmd);
    assert!(diagnostic.contains(reason), "{cmd:?}: {diagnostic}");
    let contents = state.read_dir().unwrap().next();
    assert!(contents.is_none(), "{cmd:?} wrote state");
    let files = root.path().read_dir().unwrap().count();
    assert_eq!(files, 1, "{cmd:?} wrote files");
}

#[test]
fn nearby_roles_validate_the_list_before_opening_config() {
    let root = TestRoot::new().unwrap();
    let state = root.store("state").unwrap();
    let config = state.join("catalog.conf");
    let ids: [String; 25] = std::array::from_fn(|i| format!("{:064x}", i + 1));
    let id = &ids[0];
    let cases = [
        String::new(),
        format!(",{id}"),
        format!("{id},"),
        format!("{id},,{}", ids[1]),
        format!("{id}, {}", ids[1]),
        "a".repeat(63),
        "0".repeat(64),
        "A".repeat(64),
        "z".repeat(64),
        "é".repeat(32), // 64 bytes and no ASCII hex digits.
        format!("{id},{id}"),
        ids.join(","),
    ];
    for verb in ["quorum-router", "quorum-pool"] {
        let command = || {
            let mut cmd = service(verb);
            cmd.arg(&config).arg("19079").env("FORGE_MIRROR_ACKS", "2");
            cmd
        };
        for value in &cases {
            reject(&root, &state, &mut command(), value, MALFORMED);
        }
        let valid = ids[..24].join(",");
        let missing = "No such file or directory";
        reject(&root, &state, &mut command(), &valid, missing);
    }
}

#[test]
fn nearby_roles_reject_nonserving_commands_before_touching_state() {
    let root = TestRoot::new().unwrap();
    let state = root.store("state").unwrap();
    let config = state.join("catalog.conf");
    let dir = state.to_str().unwrap();
    let file = config.to_str().unwrap();
    let id = "a".repeat(64);
    let successor = "b".repeat(64);
    let reservations: [_; 6] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let [a, b, c, d, e, f] = reservations
        .each_ref()
        .map(|s| s.local_addr().unwrap().port());
    let voters = triple([a, b, c]);
    let owners = triple([d, e, f]);
    let [owner, second, third] = [d, e, f].map(|port| port.to_string());
    let commands: &[(&str, &[&str])] = &[
        ("prepare-member", &[dir]),
        ("prepare-member", &["--large", dir]),
        ("frontend", &[&owner, "0"]),
        ("cluster", &[dir, "0", &owners]),
        ("cluster-current", &[dir, "0"]),
        ("cluster-edge", &[dir, "0", &owner]),
        ("cluster-live-edge", &[dir, "0", &owner]),
        ("local-cluster", &[dir, "0", &owner, &second, &third]),
        ("quorum-init", &[file, &voters, &owners]),
        ("quorum-init-large", &[file, &voters, &owners]),
        ("quorum-status", &[file]),
        ("quorum-inventory", &[file, "actions", "1", "-"]),
        ("quorum-prepare", &[file, "1", "1", &owners]),
        ("quorum-grow", &[file, "1", "1", &owners]),
        ("quorum-resume", &[file, "1", "1", &owners, "1"]),
        ("quorum-replace", &[file, "1", &owner, &id, &successor]),
        ("quorum-rebuild", &[file, "1", &owner, &id, "1"]),
        ("maintenance", &["compact", dir]),
        ("team-copy", &["capture", dir, "copy"]),
        ("explain", &[file, file]),
        ("economics", &[file]),
        ("guest-quorum-router", &[file, "19000"]),
        ("guest-quorum-pool", &[file, "19000"]),
    ];
    for &(verb, args) in commands {
        let mut cmd = service(verb);
        cmd.args(args);
        if verb.starts_with("quorum-") {
            cmd.env("FORGE_MIRROR_ACKS", "2");
        }
        reject(&root, &state, &mut cmd, &id, ROLE);
    }
    reject(&root, &state, &mut root.owner(&state, 0), &id, ROLE);
}
