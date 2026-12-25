#![cfg(target_os = "linux")]
#![deny(unsafe_code)]
//! Real two-ack router pressure. Two owners can publish exact bytes before
//! the last owner rejects the write. Repair debt requires an acknowledgement.

#[path = "../examples/forge-verify/process.rs"]
// Reuse the existing bounded capture helper with direct-child cleanup.
#[allow(dead_code, unsafe_code)]
mod process;
#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[path = "cluster_pressure/scenario.rs"]
mod scenario;
#[allow(dead_code)]
mod support;
#[path = "cluster_pressure/wire_client.rs"]
mod wire_client;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use rpc::Blob;
use serde_json::json;
use std::{
    os::unix::process::ExitStatusExt,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use support::{Service, TestRoot};
use tonic::Code;
use wire_client::Client;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const CASE: Duration = Duration::from_secs(65);
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const RPC: Duration = Duration::from_secs(9);
const CHUNK: usize = 256 << 10;
const PREFIX: usize = 9 * CHUNK;
const FILE_LIMIT: usize = PREFIX + CHUNK / 2;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    Quota,
    FileSize,
}

impl Fault {
    fn name(self) -> &'static str {
        match self {
            Self::Quota => "quota",
            Self::FileSize => "fsize",
        }
    }

    fn status(self) -> Code {
        match self {
            Self::Quota => Code::ResourceExhausted,
            Self::FileSize => Code::Internal,
        }
    }
}

fn limits(command: &mut Command, bytes: usize) {
    command
        .env("FORGE_MAX_BYTES", bytes.to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "128");
}

fn file_limited(dir: &Path, port: u16) -> Command {
    // Probe shell units against Linux's byte-valued limits. Both limits and
    // the ignored signal belong only to the child that execs the owner.
    const SCRIPT: &str = r#"
        ulimit -S -f 2
        while read -r a b c bytes rest; do
            if [ "$a $b $c" = "Max file size" ]; then
                case "$bytes" in 1024|2048) ;; *) exit 125 ;; esac
                units=$((2 * $1 / bytes))
                [ "$((units * bytes / 2))" -eq "$1" ]
                ulimit -S -f "$units"
                ulimit -H -f "$units"
                while read -r d e f soft hard rest; do
                    if [ "$d $e $f" = "Max file size" ]; then
                        [ "$soft" -eq "$1" ] && [ "$hard" -eq "$1" ] || exit 125
                        trap '' "$2"
                        shift 2
                        exec "$@" </dev/null
                    fi
                done </proc/self/limits
                exit 125
            fi
        done </proc/self/limits
        exit 125
    "#;
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args(["-ec", SCRIPT, "cluster-pressure"])
        .arg(FILE_LIMIT.to_string())
        .arg(rustix::process::Signal::XFSZ.as_raw().to_string())
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg(dir)
        .arg(port.to_string());
    command
}

struct Peer {
    child: Service,
    rpc: Client,
}

impl Peer {
    fn start(root: &TestRoot, command: Command, port: u16, deadline: Instant) -> Self {
        let child = root
            .start_until(command, START, deadline)
            .expect("start pressure fixture process");
        assert!(child.ready.inventory.is_none());
        if port != 0 {
            assert_eq!(child.ready.address.port(), port);
        }
        let rpc = Client::new(child.ready.address);
        Self { child, rpc }
    }

    fn owner(
        root: &TestRoot,
        dir: &Path,
        port: u16,
        fault: Option<Fault>,
        deadline: Instant,
    ) -> Self {
        let mut command = if fault == Some(Fault::FileSize) {
            file_limited(dir, port)
        } else {
            root.owner(dir, port)
        };
        limits(
            &mut command,
            if fault == Some(Fault::Quota) {
                PREFIX
            } else {
                8 << 20
            },
        );
        Self::start(root, command, port, deadline)
    }

    fn router(
        root: &TestRoot,
        actions: &Path,
        port: u16,
        groups: &[[u16; 3]],
        deadline: Instant,
    ) -> Self {
        let mut command = root.router(actions, port, groups);
        limits(&mut command, 8 << 20);
        command.env("FORGE_MIRROR_ACKS", "2");
        Self::start(root, command, port, deadline)
    }

    fn port(&self) -> u16 {
        self.child.ready.address.port()
    }

    fn crash(self, deadline: Instant) -> u16 {
        let port = self.port();
        let Self { mut child, rpc } = self;
        drop(rpc);
        let exit = child
            .crash(STOP.min(deadline.saturating_duration_since(Instant::now())))
            .expect("kill and reap pressure fixture process");
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        port
    }
}

async fn run(faults: &[Fault]) {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt()).unwrap();
    let mut terminate = signal(SignalKind::terminate()).unwrap();
    for &fault in faults {
        let deadline = Instant::now() + CASE;
        tokio::select! {
            result = tokio::time::timeout_at(deadline.into(), scenario::exercise(fault, deadline)) => {
                result.unwrap_or_else(|_| panic!("{} case exceeded its 65-second budget", fault.name()));
            }
            _ = interrupt.recv() => panic!("{} case interrupted", fault.name()),
            _ = terminate.recv() => panic!("{} case terminated", fault.name()),
        }
    }
    println!(
        "{}",
        json!({"fixture": "cluster-pressure", "completedCases": faults.iter().map(|fault| fault.name()).collect::<Vec<_>>() })
    );
}

#[tokio::test]
async fn cluster_pressure() {
    run(&[Fault::Quota, Fault::FileSize]).await;
}

#[tokio::test]
#[ignore = "explicit quota-only invocation"]
async fn quota_only() {
    run(&[Fault::Quota]).await;
}
