#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "maintenance_lifecycle/mapping.rs"]
mod mapping;
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use forge_service::store::Store;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs, io,
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Child, Command, ExitStatus, Output, Stdio},
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};
use support::TestRoot;

const READY: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(5);
const CLI_TIMEOUT: Duration = Duration::from_secs(15);
const SIGKILL: i32 = 9;
const MAX_BYTES: u64 = 16 << 20;
const MAX_OBJECTS: u64 = 1024;
const MAX_PARTS: u64 = 4096;
const ANCHOR: &[u8] = b"anchor";
const PORTABLE: &[u8] = b"portable";
const TAIL: &[u8] = b"tail only";

fn open(dir: &Path) -> Store {
    Store::open(dir, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap()
}

fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    command
}

fn wait_for_exit(child: &mut Child, timeout: Duration) -> io::Result<ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "offline command timed out",
            ));
        }
        thread::sleep(remaining.min(Duration::from_millis(5)));
    }
}

fn output(command: &mut Command) -> Output {
    // These direct, finite CLI commands produce only a small report. Pipe
    // buffering bounds even unexpected output while waiting for exit.
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("start {command:?}: {error}"));
    if let Err(error) = wait_for_exit(&mut child, CLI_TIMEOUT) {
        let _ = child.kill();
        if wait_for_exit(&mut child, EXIT).is_err() {
            // Keep the reaper off the test thread if the kernel delays exit.
            thread::spawn(move || {
                let _ = child.wait();
            });
        }
        panic!("{command:?}: {error}");
    }
    child.wait_with_output().unwrap()
}

fn successful(result: Output) -> Vec<u8> {
    assert!(result.status.success(), "{result:?}");
    result.stdout
}

fn refused(result: Output) -> String {
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(result.stdout.is_empty(), "{result:?}");
    String::from_utf8(result.stderr).unwrap()
}

fn locked(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    error.contains("wouldblock")
        || error.contains("would block")
        || error.contains("temporarily unavailable")
}

fn segment(dir: &Path) -> Vec<u8> {
    fs::read(dir.join("payload.v1.seg")).unwrap()
}

fn group_arg([a, b, c]: [u16; 3]) -> String {
    format!("{a},{b},{c}")
}

fn topology(actions: &Path, generation: u64, groups: &[[u16; 3]], buckets: u32) {
    let output = successful(output(cli().arg("inspect-cluster").arg(actions)));
    let mut expected = format!("generation={generation}\n");
    for (index, &group) in groups.iter().enumerate() {
        use std::fmt::Write;
        writeln!(
            expected,
            "group={index} ports={} weight=1 buckets={buckets}",
            group_arg(group)
        )
        .unwrap();
    }
    assert_eq!(output, expected.as_bytes());
}

fn verify_enrolled_owners(actions: &Path, generation: u64, groups: &[[u16; 3]]) {
    let stdout = successful(output(cli().arg("cluster-health").arg(actions)));
    let health: Value = serde_json::from_slice(&stdout).unwrap();
    assert_eq!(health["generation"], generation);
    let reported = health["groups"].as_array().unwrap();
    assert_eq!(reported.len(), groups.len());
    for (index, (&ports, group)) in groups.iter().zip(reported).enumerate() {
        assert_eq!(group["group"], index);
        assert_eq!(group["ports"], serde_json::json!(ports));
        assert_eq!(group["status"], "full");
        assert_eq!(group["responding_members"], 3);
        let owners = group["owners"].as_array().unwrap();
        assert_eq!(owners.len(), ports.len());
        for (owner, port) in owners.iter().zip(ports) {
            assert_eq!(owner["port"], port);
            assert_eq!(owner["status"], "ok");
        }
    }
}

#[test]
fn a_live_owner_excludes_maintenance_and_reopens_after_a_crash() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let mut store = open(&dir);
    let identity = store.ensure_member_id().unwrap();
    for bytes in [ANCHOR, TAIL] {
        store.put(digest(bytes), bytes).unwrap();
    }
    drop(store);
    let before = segment(&dir);
    assert_eq!(before, [ANCHOR, TAIL].concat());

    let mut owner = root.start(root.owner(&dir, 0), READY).unwrap();
    let port = owner.ready.address.port();
    assert!(owner.ready.inventory.is_none());
    let mut contender = root.owner(&dir, 0);
    contender.env("FORGE_RETENTION", "fifo");
    let error = root
        .start(contender, READY)
        .err()
        .expect("second owner started");
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(locked(&exit.stderr), "{exit:?}");

    let victim = format!("{:x}", Sha256::digest(TAIL));
    let mut evict = cli();
    evict.args(["maintenance", "evict"]).arg(&dir).arg(victim);
    let error = refused(output(&mut evict));
    assert!(locked(&error), "{error}");
    assert_eq!(segment(&dir), before);

    assert_eq!(owner.crash(EXIT).unwrap().status.signal(), Some(SIGKILL));
    let store = open(&dir);
    assert_eq!(
        store
            .get(digest(TAIL), TAIL.len() as u64)
            .unwrap()
            .as_deref(),
        Some(TAIL)
    );
    drop(store);
    assert_eq!(
        successful(output(&mut evict)),
        format!("evicted=1 invalidations=0 reclaimed_bytes={}\n", TAIL.len()).into_bytes()
    );
    assert_eq!(segment(&dir), ANCHOR);

    let mut reopened = root.start(root.owner(&dir, port), READY).unwrap();
    assert_eq!(reopened.ready.address.port(), port);
    assert_eq!(reopened.terminate(EXIT).unwrap().status.code(), Some(0));
    let store = open(&dir);
    assert_eq!(store.member_id().unwrap(), Some(identity));
    assert_eq!(store.inventory_summary().unwrap().objects, 1);
    assert_eq!(
        store
            .get(digest(ANCHOR), ANCHOR.len() as u64)
            .unwrap()
            .as_deref(),
        Some(ANCHOR)
    );
    assert!(
        store
            .get(digest(TAIL), TAIL.len() as u64)
            .unwrap()
            .is_none()
    );
}

#[test]
fn growth_refuses_live_processes_and_duplicate_cutover_publishes_once() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let old = ["old-a", "old-b", "old-c"].map(|name| root.store(name).unwrap());
    let new = ["new-a", "new-b", "new-c"].map(|name| root.store(name).unwrap());

    // Independent SplitMix64 rank vectors for a 1 -> 1:1 append. Bucket
    // 49017 stays on the original shard and bucket 59137 moves to the new one.
    assert_eq!(
        u16::from_le_bytes(digest(ANCHOR)[..2].try_into().unwrap()),
        49017
    );
    assert_eq!(
        u16::from_le_bytes(digest(PORTABLE)[..2].try_into().unwrap()),
        59137
    );
    let old_ids = old.each_ref().map(|dir| {
        let mut store = open(dir);
        for bytes in [ANCHOR, PORTABLE] {
            store.put(digest(bytes), bytes).unwrap();
        }
        store.ensure_member_id().unwrap()
    });

    let mut owners = old
        .each_ref()
        .map(|dir| root.start(root.owner(dir, 0), READY).unwrap());
    let old_ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut router = root
        .start(root.router(&actions, 0, &[old_ports]), READY)
        .unwrap();
    let router_port = router.ready.address.port();
    topology(&actions, 1, &[old_ports], 65536);
    verify_enrolled_owners(&actions, 1, &[old_ports]);

    // Hold the future ports while reserving the complete triple and while
    // growth runs. Growth's offline operation must never bind these ports.
    let reservations: [_; 3] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let new_ports = reservations
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let grow = || {
        let mut command = cli();
        command
            .arg("grow")
            .arg(&actions)
            .args(["1", &group_arg(new_ports)])
            .args(&old)
            .args(&new);
        command
    };
    let placement = actions.join("placement.v1");
    let members = actions.join("members.v1");
    let original_placement = fs::read(&placement).unwrap();
    let original_members = fs::read(&members).unwrap();
    let original_segments = old.each_ref().map(|dir| segment(dir));
    let unchanged = || {
        assert_eq!(fs::read(&placement).unwrap(), original_placement);
        assert_eq!(fs::read(&members).unwrap(), original_members);
        assert_eq!(old.each_ref().map(|dir| segment(dir)), original_segments);
        assert!(
            new.iter()
                .all(|dir| fs::read_dir(dir).unwrap().next().is_none())
        );
        assert!(!actions.join("members.pending").exists());
    };

    // Isolate the action-store fence: only the router still owns its store.
    for owner in &mut owners {
        assert_eq!(owner.terminate(EXIT).unwrap().status.code(), Some(0));
    }
    assert_eq!(
        successful(output(cli().arg("plan-growth").arg(&actions).arg("1"))),
        b"generation=1 weights=[1, 1] moved_buckets=32768 total_buckets=65536 from_groups=[32768]\n"
    );
    let error = refused(output(&mut grow()));
    assert!(locked(&error), "{error}");
    unchanged();
    assert_eq!(router.crash(EXIT).unwrap().status.signal(), Some(SIGKILL));

    // Then check growth's owner fence independently of the router.
    let mut owner = root
        .start(root.owner(&old[0], old_ports[0]), READY)
        .unwrap();
    let error = refused(output(&mut grow()));
    assert!(locked(&error), "{error}");
    unchanged();
    assert_eq!(owner.crash(EXIT).unwrap().status.signal(), Some(SIGKILL));
    topology(&actions, 1, &[old_ports], 65536);

    let start = Barrier::new(2);
    let contender = || {
        let mut command = grow();
        start.wait();
        output(&mut command)
    };
    let [first, second] = thread::scope(|scope| {
        let first = scope.spawn(contender);
        let second = scope.spawn(contender);
        [first.join().unwrap(), second.join().unwrap()]
    });
    let (winner, loser) = if first.status.success() {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(
        successful(winner),
        b"generation=2 scanned_entries=6 moved_objects=1 logical_bytes=8 copies=3 caught_up=1\n"
    );
    let error = refused(loser);
    assert!(
        locked(&error) || error.contains("expected all current directories"),
        "{error}"
    );

    let groups = [old_ports, new_ports];
    topology(&actions, 2, &groups, 32768);
    let committed_members = fs::read(&members).unwrap();
    assert_ne!(committed_members, original_members);
    assert_eq!(fs::read(&placement).unwrap(), original_placement);
    assert!(!actions.join("members.pending").exists());
    for (i, dir) in old.iter().enumerate() {
        assert_eq!(segment(dir), original_segments[i]);
        let store = open(dir);
        assert_eq!(store.member_id().unwrap(), Some(old_ids[i]));
        assert_eq!(store.inventory_summary().unwrap().objects, 2);
        for bytes in [ANCHOR, PORTABLE] {
            assert_eq!(
                store
                    .get(digest(bytes), bytes.len() as u64)
                    .unwrap()
                    .as_deref(),
                Some(bytes)
            );
        }
    }
    let mut ids = HashSet::from(old_ids);
    for dir in &new {
        assert_eq!(segment(dir), PORTABLE);
        let store = open(dir);
        assert!(ids.insert(store.member_id().unwrap().unwrap()));
        assert_eq!(store.inventory_summary().unwrap().objects, 1);
        assert_eq!(
            store
                .get(digest(PORTABLE), PORTABLE.len() as u64)
                .unwrap()
                .as_deref(),
            Some(PORTABLE)
        );
        assert!(
            store
                .get(digest(ANCHOR), ANCHOR.len() as u64)
                .unwrap()
                .is_none()
        );
    }

    for (i, dir) in old.iter().enumerate() {
        owners[i] = root.start(root.owner(dir, old_ports[i]), READY).unwrap();
    }
    let mut added = Vec::new();
    for ((dir, port), listener) in new.iter().zip(new_ports).zip(reservations) {
        drop(listener);
        added.push(root.start(root.owner(dir, port), READY).unwrap());
    }
    let stale = root
        .start(root.router(&actions, router_port, &[old_ports]), READY)
        .err()
        .expect("router accepted the historical topology");
    assert!(stale.cleanup_error.is_none(), "{stale}");
    let exit = stale.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stderr
            .contains("cluster groups differ from committed membership"),
        "{exit:?}"
    );

    let mut recovered = root
        .start(root.router(&actions, router_port, &groups), READY)
        .unwrap();
    assert_eq!(recovered.ready.address.port(), router_port);
    verify_enrolled_owners(&actions, 2, &groups);
    assert_eq!(recovered.terminate(EXIT).unwrap().status.code(), Some(0));
    for owner in owners.iter_mut().chain(&mut added) {
        assert_eq!(owner.terminate(EXIT).unwrap().status.code(), Some(0));
    }
    assert_eq!(fs::read(members).unwrap(), committed_members);
    topology(&actions, 2, &groups, 32768);
}
