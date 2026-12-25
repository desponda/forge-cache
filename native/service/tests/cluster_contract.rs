//! Process and wire assertions unique to the legacy static-cluster runner.
#![cfg(target_os = "linux")]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod cli_process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[path = "cluster_contract/growth.rs"]
mod growth;
#[path = "cluster_contract/mirrors.rs"]
mod mirrors;
#[path = "cluster_contract/startup.rs"]
mod startup;
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use std::{
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::{Code, Status};
use wire_client::{Blob, Client};

const RPC: Duration = Duration::from_secs(8);
const START: Duration = Duration::from_secs(10);
const CLI: Duration = Duration::from_secs(30);
const LOG: usize = 4096;
// Limit the target to one process topology even with concurrent libtest workers.
static CASE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static STOPPED: AtomicBool = AtomicBool::new(false);

// libtest normally exits immediately on a signal, skipping child guards.
// Keep the interrupt listeners active while queued as well as while serving.
// The current case owns its children and reaps them on unwind.
async fn run_case(scenario: impl Future<Output = ()>) {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt()).unwrap();
    let mut terminate = signal(SignalKind::terminate()).unwrap();
    let stop = || -> ! {
        STOPPED.store(true, Ordering::SeqCst);
        panic!("cluster fixture interrupted");
    };
    // Hold the lock through publication of STOPPED. Otherwise a queued
    // libtest thread could launch the next topology during cancellation.
    let _guard = tokio::select! {
        biased;
        _ = interrupt.recv() => stop(),
        _ = terminate.recv() => stop(),
        guard = CASE.lock() => guard,
    };
    assert!(!STOPPED.load(Ordering::SeqCst), "fixture interrupted");
    tokio::select! {
        biased;
        _ = interrupt.recv() => stop(),
        _ = terminate.recv() => stop(),
        () = async { scenario.await; tokio::task::yield_now().await; } => (),
    }
}

fn command(root: &TestRoot) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .current_dir(root.path())
        .env("FORGE_MAX_BYTES", (16 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "1024")
        .env("FORGE_MAX_PARTS", "4096");
    cmd
}

fn output(cmd: &mut Command) -> Output {
    cli_process::output(cmd, CLI, LOG).expect("bounded maintenance process")
}

fn success(result: Output) -> String {
    assert!(result.status.success(), "{result:?}");
    assert!(result.stderr.is_empty(), "{result:?}");
    String::from_utf8(result.stdout).unwrap()
}

fn refused(result: Output, why: &str) -> String {
    assert_eq!(result.status.code(), Some(1), "{why}: {result:?}");
    assert!(result.stdout.is_empty(), "{why}: {result:?}");
    let stderr = String::from_utf8(result.stderr).unwrap();
    assert!(!stderr.is_empty(), "{why}");
    stderr
}

fn refusal<T: std::fmt::Debug>(result: Result<T, Status>, expected: Code) {
    let error = result.unwrap_err();
    assert_eq!(error.code(), expected, "{error}");
}

fn start(root: &TestRoot, cmd: Command) -> Service {
    root.start(cmd, START).expect("process readiness")
}

fn stop(mut node: Service) {
    let exit = node.crash(START).expect("kill and reap test service");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

fn port(node: &Service) -> u16 {
    node.ready.address.port()
}

fn dirs<const N: usize>(root: &TestRoot, label: &str) -> [PathBuf; N] {
    std::array::from_fn(|i| root.store(&format!("{label}-{i}")).unwrap())
}

fn triple([a, b, c]: [u16; 3]) -> String {
    format!("{a},{b},{c}")
}

fn reserve() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap()
}

fn bind_port(listener: &TcpListener) -> u16 {
    listener.local_addr().unwrap().port()
}

fn router(root: &TestRoot, actions: &Path, port: u16, groups: &[[u16; 3]]) -> Service {
    start(root, root.router(actions, port, groups))
}
