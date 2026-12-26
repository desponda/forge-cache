//! Offline Linux acceptance for the stopped-team copy command.
#![cfg(target_os = "linux")]

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "team_copy/pressure.rs"]
mod pressure;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;

use cas_dir::Dir;
use rustix::process::{Resource, Rlimit, Signal, setrlimit};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt, symlink},
        process::{CommandExt, ExitStatusExt},
    },
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};

const SERVICE: &str = env!("CARGO_BIN_EXE_forge-service");
const WAIT: Duration = Duration::from_secs(8);
const LIMIT: usize = 16 * 1024;
const PAYLOAD: &str = "owner-2/payload.v1.seg";
const CHILD_SOURCE: &str = "FORGE_TEAM_COPY_TEST_SOURCE";
const CHILD_TARGET: &str = "FORGE_TEAM_COPY_TEST_TARGET";

fn private_scratch() -> Dir {
    let scratch = Dir::new();
    fs::set_permissions(&scratch.0, fs::Permissions::from_mode(0o700)).unwrap();
    scratch
}

fn directory(path: &Path) {
    fs::create_dir_all(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn fixture(source: &Path, owners: usize) {
    directory(source);
    file(&source.join("bootstrap.complete"), b"forge-team-cache-v1\n");
    file(
        &source.join("quorum.conf"),
        b"synthetic immutable bootstrap\n",
    );
    for slot in 1..=3 {
        let member = source.join(format!("voter-{slot}/member"));
        directory(member.parent().unwrap());
        directory(&member);
        directory(&member.join("snap"));
        directory(&member.join("wal"));
        directory(&member.join("snap/empty"));
        file(
            &member.join("snap/db"),
            format!("voter db {slot}").as_bytes(),
        );
        file(
            &member.join("wal/0001.wal"),
            format!("voter log {slot}").as_bytes(),
        );
        file(&member.join("snap/private"), b"etcd-private sidecar");
    }
    for slot in 1..=owners {
        let owner = source.join(format!("owner-{slot}"));
        directory(&owner);
        file(
            &owner.join("index.v1.redb"),
            format!("owner index {slot}").as_bytes(),
        );
        file(&owner.join("payload.v1.seg"), b"");
    }
    file(
        &source.join("owner-2.reuse-gaps"),
        b"forge-team-reuse-gaps-v1\n",
    );
    if owners == 6 {
        directory(&source.join("extra.claimed"));
        file(
            &source.join("extra.complete"),
            b"forge-team-cache-extra-v1\n",
        );
        file(
            &source.join("owner-6.reuse-gaps"),
            b"forge-team-reuse-gaps-v1\n",
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Entry {
    mode: u32,
    bytes: Option<Vec<u8>>,
}

fn tree(root: &Path) -> BTreeMap<PathBuf, Entry> {
    fn walk(root: &Path, path: &Path, entries: &mut BTreeMap<PathBuf, Entry>) {
        let info = fs::symlink_metadata(path).unwrap();
        let bytes = if info.is_file() {
            assert_eq!(info.nlink(), 1, "{path:?}");
            assert!(info.len() <= 1 << 20, "fixture byte cap");
            Some(fs::read(path).unwrap())
        } else {
            assert!(info.is_dir(), "{path:?}");
            for child in fs::read_dir(path).unwrap() {
                walk(root, &child.unwrap().path(), entries);
            }
            None
        };
        let mode = info.permissions().mode() & 0o7777;
        assert_eq!(
            mode,
            if bytes.is_some() { 0o600 } else { 0o700 },
            "{path:?}"
        );
        entries.insert(
            path.strip_prefix(root).unwrap().to_owned(),
            Entry { mode, bytes },
        );
    }
    let mut entries = BTreeMap::new();
    walk(root, root, &mut entries);
    entries
}

fn names(path: &Path) -> BTreeSet<OsString> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect()
}

fn command(op: &str, source: &Path) -> Command {
    let mut cmd = Command::new(SERVICE);
    cmd.env_clear().arg("team-copy").arg(op).arg(source);
    cmd
}

fn invoke(cmd: &mut Command) -> Output {
    process::output(cmd, WAIT, LIMIT).unwrap_or_else(|error| panic!("{cmd:?}: {error}"))
}

fn refusal(cmd: &mut Command) {
    let output = invoke(cmd);
    assert!(
        output.status.code().is_some_and(|code| code != 0),
        "{cmd:?}: {output:?}"
    );
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        !stderr.is_empty() && !stderr.contains("usage: forge-service DIR PORT"),
        "{cmd:?}: {stderr}"
    );
}

fn receipt(
    cmd: &mut Command,
    operation: &str,
    owners: usize,
    entries: &BTreeMap<PathBuf, Entry>,
) -> String {
    let output = invoke(cmd);
    assert!(output.status.success(), "{cmd:?}: {output:?}");
    assert_eq!(
        std::str::from_utf8(&output.stdout).unwrap().lines().count(),
        1
    );
    let row: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(row["schema"], "forge-team-copy-v1");
    assert_eq!(row["operation"], operation);
    assert_eq!(row["owners"], owners);
    let file_sizes: Vec<_> = entries
        .values()
        .filter_map(|entry| entry.bytes.as_ref().map(Vec::len))
        .collect();
    assert_eq!(row["files"], file_sizes.len());
    assert_eq!(
        row["logical_bytes"],
        file_sizes.iter().sum::<usize>().to_string()
    );
    let hash = row["sha256"].as_str().unwrap();
    assert_eq!(hash.len(), 64);
    assert!(
        hash.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    hash.to_owned()
}

#[test]
fn team_copy_round_trips_private_three_and_six_owner_trees() {
    for owners in [3, 6] {
        let scratch = private_scratch();
        let source = scratch.0.join("original");
        let snapshot = scratch.0.join("snapshot");
        let restored = scratch.0.join("restored");
        let unrelated = scratch.0.join("unrelated");
        file(&unrelated, b"untouched");
        fixture(&source, owners);
        let mut payload = File::options()
            .write(true)
            .open(source.join(PAYLOAD))
            .unwrap();
        payload.write_all(b"start").unwrap();
        payload.seek(SeekFrom::Start(512 << 10)).unwrap();
        payload.write_all(b"end").unwrap();
        let allocation = payload.metadata().unwrap().blocks();
        drop(payload);
        let expected = tree(&source);

        let hash = receipt(
            command("capture", &source).arg(&snapshot),
            "capture",
            owners,
            &expected,
        );
        assert_eq!(tree(&snapshot), expected);
        assert_eq!(
            receipt(
                command("verify", &snapshot).arg(&hash),
                "verify",
                owners,
                &expected
            ),
            hash
        );
        assert_eq!(
            receipt(
                command("restore", &snapshot).arg(&hash).arg(&restored),
                "restore",
                owners,
                &expected
            ),
            hash
        );
        assert_eq!(tree(&restored), expected);
        assert_eq!(tree(&source), expected);
        assert_eq!(tree(&snapshot), expected);
        for copy in [&snapshot, &restored] {
            let metadata = fs::metadata(copy.join(PAYLOAD)).unwrap();
            // Some fixture filesystems report dense source allocation.
            if allocation * 512 < metadata.len() / 2 {
                assert!(metadata.blocks() * 512 < metadata.len() / 2, "{copy:?}");
            }
        }
        assert_eq!(fs::read(&unrelated).unwrap(), b"untouched");
        assert_eq!(
            names(&scratch.0),
            ["original", "snapshot", "restored", "unrelated"]
                .map(OsString::from)
                .into()
        );
    }
}

#[test]
fn team_copy_refuses_stale_receipts_held_locks_and_overwrites() {
    let scratch = private_scratch();
    let source = scratch.0.join("source");
    let snapshot = scratch.0.join("snapshot");
    let target = scratch.0.join("unused");
    let existing = scratch.0.join("existing");
    fixture(&source, 3);
    directory(&existing);
    let expected = tree(&source);
    let hash = receipt(
        command("capture", &source).arg(&snapshot),
        "capture",
        3,
        &expected,
    );
    let sibling_names = names(&scratch.0);

    refusal(command("capture", &source).arg(&existing));
    refusal(command("restore", &source).arg(&hash).arg(&existing));
    assert!(names(&existing).is_empty());
    refusal(command("capture", &source).arg(source.join("nested-copy")));
    assert_eq!(tree(&source), expected);

    for locked in [&source, &source.join("bootstrap.complete")] {
        // The root lock is also shared by a concurrent inspection. The
        // bootstrap-marker lock models a cooperating installed service.
        let lock = File::open(locked).unwrap();
        lock.try_lock_shared().unwrap();
        refusal(command("capture", &source).arg(&target));
        refusal(command("verify", &source).arg(&hash));
        refusal(command("restore", &source).arg(&hash).arg(&target));
        assert_eq!(names(&scratch.0), sibling_names);
        assert_eq!(tree(&source), expected);
    }

    let changed_path = source.join("quorum.conf");
    let mut changed = fs::read(&changed_path).unwrap();
    changed[0] ^= 1;
    file(&changed_path, &changed);
    let changed_tree = tree(&source);
    refusal(command("verify", &source).arg(&hash));
    refusal(command("restore", &source).arg(&hash).arg(&target));
    refusal(
        command("restore", &snapshot)
            .arg(hash.to_ascii_uppercase())
            .arg(&target),
    );
    assert_eq!(
        names(&scratch.0),
        sibling_names,
        "refusal materialized a sibling"
    );
    assert_eq!(tree(&source), changed_tree);
    assert_eq!(tree(&snapshot), expected);
}

#[test]
fn team_copy_rejects_invalid_shape_before_materialization() {
    let scratch = private_scratch();
    let target = scratch.0.join("unused");
    // Use the digest of a valid matching fixture so restore cannot pass
    // merely because the expected digest argument is syntactically invalid.
    let control = scratch.0.join("control");
    fixture(&control, 3);
    let expected = tree(&control);
    let hash = receipt(
        command("capture", &control).arg(scratch.0.join("control-copy")),
        "capture",
        3,
        &expected,
    );
    type Fault = (&'static str, fn(&Path));
    let faults: &[Fault] = &[
        ("empty source", |p| {
            fs::remove_dir_all(p).unwrap();
            directory(p);
        }),
        ("marker without LF", |p| {
            file(&p.join("bootstrap.complete"), b"forge-team-cache-v1\0")
        }),
        ("unknown top-level entry", |p| {
            directory(&p.join("retired-owner"))
        }),
        ("unknown owner entry", |p| {
            file(&p.join("owner-1/sidecar"), b"unknown")
        }),
        ("missing owner", |p| {
            fs::remove_dir_all(p.join("owner-3")).unwrap()
        }),
        ("unclaimed extra owner", |p| directory(&p.join("owner-4"))),
        ("partial extra triple", |p| {
            directory(&p.join("extra.claimed"))
        }),
        ("empty WAL", |p| {
            file(&p.join("voter-1/member/wal/0001.wal"), b"")
        }),
        ("public file", |p| {
            fs::set_permissions(p.join("quorum.conf"), fs::Permissions::from_mode(0o644)).unwrap()
        }),
        ("public directory", |p| {
            fs::set_permissions(p.join("owner-2"), fs::Permissions::from_mode(0o755)).unwrap()
        }),
        ("hard-linked file", |p| {
            fs::hard_link(p.join("quorum.conf"), p.join("voter-1/member/snap/alias")).unwrap()
        }),
        ("symlink in a voter tree", |p| {
            symlink("db", p.join("voter-1/member/snap/alias")).unwrap()
        }),
        ("invalid reuse marker", |p| {
            file(&p.join("owner-2.reuse-gaps"), b"forge-team-reuse-gaps-v1\0")
        }),
        ("overdeep voter tree", |p| {
            let mut nested = p.join("voter-1/member/snap");
            for component in ["a", "b", "c", "d", "e", "f", "g"] {
                nested.push(component);
                directory(&nested);
            }
        }),
    ];
    for (index, (label, damage)) in faults.iter().enumerate() {
        let source = scratch.0.join(format!("invalid-{index}"));
        fixture(&source, 3);
        damage(&source);
        let before = names(&scratch.0);
        refusal(command("capture", &source).arg(&target));
        refusal(command("restore", &source).arg(&hash).arg(&target));
        assert_eq!(
            names(&scratch.0),
            before,
            "materialized destination for {label}"
        );
    }
}

#[test]
fn team_copy_interrupted_payload_leaves_no_published_destination() {
    let scratch = private_scratch();
    let source = scratch.0.join("source");
    let target = scratch.0.join("interrupted");
    fixture(&source, 3);
    file(&source.join(PAYLOAD), &vec![0xf1; 512 << 10]);
    let expected = tree(&source);
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .env_clear()
        .env(CHILD_SOURCE, &source)
        .env(CHILD_TARGET, &target)
        .args(["--exact", "team_copy_file_limit_child", "--nocapture"]);
    let interrupted = invoke(&mut child);
    assert_eq!(
        interrupted.status.signal(),
        Some(Signal::XFSZ.as_raw_nonzero().get()),
        "{interrupted:?}"
    );
    assert!(!String::from_utf8_lossy(&interrupted.stdout).contains("forge-team-copy-v1"));
    assert!(!target.exists());
    assert_eq!(tree(&source), expected);

    receipt(
        command("capture", &source).arg(&target),
        "capture",
        3,
        &expected,
    );
    assert_eq!(tree(&target), expected);
}

#[test]
fn team_copy_file_limit_child() {
    let Some(source) = std::env::var_os(CHILD_SOURCE) else {
        return;
    };
    let target = std::env::var_os(CHILD_TARGET).unwrap();
    // The limit belongs to this disposable process only. The first write
    // beyond it terminates forge-service in the kernel during materialization.
    setrlimit(
        Resource::Fsize,
        Rlimit {
            current: Some(64 << 10),
            maximum: Some(64 << 10),
        },
    )
    .unwrap();
    panic!(
        "{}",
        command("capture", Path::new(&source)).arg(target).exec()
    );
}
