#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod support;

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::os::unix::process::ExitStatusExt;
use std::{
    fs,
    io::ErrorKind,
    net::{Ipv4Addr, TcpListener, TcpStream},
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use support::{Service, StartError, TestRoot};

const READY: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(5);
const SHORT_WAIT: Duration = Duration::from_millis(100);
const SIGKILL: i32 = 9;

fn startup_failure(result: Result<Service, StartError>) -> StartError {
    result.err().expect("unexpected successful startup")
}

fn open(dir: &Path) -> Store {
    Store::open(dir, 16 << 20, 1024, 4096).unwrap()
}

fn assert_listens(service: &Service) {
    assert_eq!(*service.ready.address.ip(), Ipv4Addr::LOCALHOST);
    TcpStream::connect_timeout(&service.ready.address.into(), EXIT).unwrap();
}

#[test]
fn owner_and_router_restart_on_the_original_stores_and_ports() {
    let root = TestRoot::new().unwrap();
    let dirs = [
        root.store("a").unwrap(),
        root.store("b").unwrap(),
        root.store("c").unwrap(),
    ];
    let actions = root.store("actions").unwrap();
    let data = b"fixture object acknowledged by the local store";
    let key = Sha256::digest(data).into();
    open(&dirs[0]).put(key, data).unwrap();
    let mut owners = dirs
        .each_ref()
        .map(|dir| root.start(root.owner(dir, 0), READY).unwrap());
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    assert_listens(&owners[0]);
    let mut router = root
        .start(root.router(&actions, 0, &[ports]), READY)
        .unwrap();
    let router_port = router.ready.address.port();
    assert_listens(&router);
    let members = fs::read(actions.join("members.v1")).unwrap();

    let exit = router.terminate(EXIT).unwrap();
    assert_eq!(exit.status.code(), Some(0), "{exit:?}");
    assert!(exit.stderr.contains("draining gRPC requests"), "{exit:?}");
    let crashed = owners[0].crash(EXIT).unwrap();
    assert_eq!(crashed.status.signal(), Some(SIGKILL), "{crashed:?}");

    let store = open(&dirs[0]);
    let identity = store.member_id().unwrap().unwrap();
    assert_eq!(store.get(key, data.len() as u64).unwrap().unwrap(), data);
    drop(store);
    owners[0] = root.start(root.owner(&dirs[0], ports[0]), READY).unwrap();
    let mut router = root
        .start(root.router(&actions, router_port, &[ports]), READY)
        .unwrap();
    assert_eq!(router.ready.address.port(), router_port);
    assert_listens(&router);
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), members);
    assert_eq!(router.terminate(EXIT).unwrap().status.code(), Some(0));
    for owner in &mut owners {
        assert_eq!(owner.terminate(EXIT).unwrap().status.code(), Some(0));
    }
    let store = open(&dirs[0]);
    assert_eq!(store.member_id().unwrap(), Some(identity));
    assert_eq!(store.get(key, data.len() as u64).unwrap().unwrap(), data);
}

#[test]
fn failed_owner_bind_reports_exit_and_releases_the_store() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let error = startup_failure(root.start(root.owner(&dir, port), READY));
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(exit.stderr.contains("AddrInUse"), "{exit:?}");

    // Startup opened the index before trying to bind. Reopen it and reuse
    // the owner directory and port immediately after the failed launch.
    assert!(open(&dir).member_id().unwrap().is_some());
    drop(listener);
    let mut command = root.owner(&dir, port);
    command.env("FORGE_INVENTORY_PORT", "0");
    let mut service = root.start(command, READY).unwrap();
    assert_eq!(service.ready.address.port(), port);
    let inventory = service.ready.inventory.unwrap();
    assert_eq!(*inventory.ip(), Ipv4Addr::LOCALHOST);
    TcpStream::connect_timeout(&inventory.into(), EXIT).unwrap();
    assert_eq!(service.terminate(EXIT).unwrap().status.code(), Some(0));
}

#[test]
fn timeout_and_invalid_readiness_kill_and_reap_the_child() {
    let root = TestRoot::new().unwrap();
    let mut silent = Command::new("/bin/sleep");
    silent.arg("30");
    let timed_out = startup_failure(root.start(silent, SHORT_WAIT));
    assert_eq!(timed_out.error.kind(), ErrorKind::TimedOut);
    assert!(timed_out.cleanup_error.is_none(), "{timed_out}");
    assert_eq!(timed_out.exit.unwrap().status.signal(), Some(SIGKILL));

    let mut malformed = Command::new("/bin/sh");
    malformed.args(["-c", "printf '0.0.0.0:1234\n'; exec /bin/sleep 30"]);
    let invalid = startup_failure(root.start(malformed, READY));
    assert_eq!(invalid.error.kind(), ErrorKind::InvalidData, "{invalid}");
    assert!(invalid.cleanup_error.is_none(), "{invalid}");
    let exit = invalid.exit.unwrap();
    assert_eq!(exit.status.signal(), Some(SIGKILL));
    assert_eq!(exit.stdout, "0.0.0.0:1234\n");

    let mut overlong = Command::new("/bin/sh");
    overlong.args(["-c", "printf '%0256d' 0; exec /bin/sleep 30"]);
    let oversized = startup_failure(root.start(overlong, READY));
    assert_eq!(
        oversized.error.kind(),
        ErrorKind::InvalidData,
        "{oversized}"
    );
    assert!(oversized.cleanup_error.is_none(), "{oversized}");
    assert_eq!(oversized.exit.unwrap().status.signal(), Some(SIGKILL));
}

#[test]
fn spawn_failure_has_no_child_status() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("empty").unwrap();
    let error = startup_failure(root.start(Command::new(dir.join("absent")), READY));
    assert_eq!(error.error.kind(), ErrorKind::NotFound, "{error}");
    assert!(error.exit.is_none());
    assert!(error.cleanup_error.is_none());
}

#[test]
fn early_exit_captures_a_bounded_stderr_tail() {
    let root = TestRoot::new().unwrap();
    let mut command = Command::new("/bin/sh");
    command.args([
        "-c",
        r#"i=0; while [ "$i" -lt 4096 ]; do printf '%064d\n' "$i" >&2; i=$((i+1)); done; printf 'last diagnostic\n' >&2; exit 23"#,
    ]);
    let failure = startup_failure(root.start(command, READY));
    assert!(failure.cleanup_error.is_none(), "{failure}");
    let exit = failure.exit.unwrap();
    assert_eq!(exit.status.code(), Some(23));
    assert!(exit.stdout.is_empty());
    assert_eq!(exit.stderr.len(), 8192);
    assert!(exit.stderr.ends_with("last diagnostic\n"));
}

#[test]
fn graceful_timeout_leaves_the_child_available_for_explicit_crash() {
    let root = TestRoot::new().unwrap();
    let mut command = Command::new("/bin/sh");
    command.args([
        "-c",
        "trap '' TERM; printf '127.0.0.1:1\n'; exec /bin/sleep 30",
    ]);
    let mut service = root.start(command, READY).unwrap();
    let began = Instant::now();
    assert_eq!(
        service.terminate(SHORT_WAIT).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    assert!(began.elapsed() < EXIT);
    assert_eq!(service.crash(EXIT).unwrap().status.signal(), Some(SIGKILL));
}

#[test]
fn dropping_a_ready_owner_reaps_it_and_releases_its_locks() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let service = root.start(root.owner(&dir, 0), READY).unwrap();
    let port = service.ready.address.port();
    drop(service);
    assert!(open(&dir).member_id().unwrap().is_some());
    let mut restarted = root.start(root.owner(&dir, port), READY).unwrap();
    assert_eq!(restarted.ready.address.port(), port);
    assert_eq!(restarted.terminate(EXIT).unwrap().status.code(), Some(0));
}
