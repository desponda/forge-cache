use super::{RETIRED, Service, TestRoot, process};
use forge_service::store::{ReplacementIntent, ReplacementPhase, ReplacementPlan, Store};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::Ipv4Addr,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use tokio::net::TcpSocket;

const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(5);
const CONTROL: Duration = Duration::from_secs(60);
const MAGIC: &[u8] = b"forge-members-v1\0";
const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";

pub(super) fn owner(root: &TestRoot, path: &Path, port: u16, existing: bool) -> Service {
    let mut command = root.owner(path, port);
    command.env("FORGE_PREFILL_SOURCE", "1");
    if existing {
        command.env(STRICT, "1");
    }
    let owner = root
        .start(command, START)
        .expect("inventory-capable owner starts");
    if port != 0 {
        assert_eq!(owner.ready.address.port(), port);
    }
    owner
}

pub(super) fn authority(
    root: &TestRoot,
    path: &Path,
    port: u16,
    ports: [u16; 3],
    existing: bool,
) -> Service {
    let mut command = root.router(path, port, &[ports]);
    command.env("FORGE_MIRROR_ACKS", "2");
    if existing {
        command.env(STRICT, "1");
    }
    let router = root
        .start(command, START)
        .expect("two-ack local authority starts");
    if port != 0 {
        assert_eq!(router.ready.address.port(), port);
    }
    router
}

pub(super) fn frontend(root: &TestRoot, upstream: u16) -> Service {
    let mut command = service();
    command.arg("frontend").arg(upstream.to_string()).arg("0");
    root.start(command, START)
        .expect("forwarding frontend starts")
}

pub(super) fn reserve(port: u16) -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    // Reserve the retired port across the masked restart without listening.
    socket.set_reuseaddr(false).unwrap();
    socket
}

// These process waits are synchronous. Keep another runtime worker
// available to drive live client connections through HTTP/2 shutdown.
#[track_caller]
pub(super) fn stop(mut node: Service) {
    let exit = node.terminate(STOP).expect("reap fixture child");
    assert!(exit.status.success(), "{exit:?}");
}

pub(super) fn open(path: &Path) -> Store {
    Store::open_existing(path, 16 << 20, 1024, 4096).unwrap()
}

pub(super) fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn service() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

#[derive(Clone, Copy)]
pub(super) struct Operation<'a> {
    pub generation: u64,
    pub attempt: u64,
    pub port: u16,
    pub candidate: [u8; 32],
    pub path: &'a Path,
}

impl Operation<'_> {
    pub(super) fn run(&self, phase: &str) -> Output {
        let mut command = service();
        command
            .arg("replace-live")
            .arg(self.path)
            .arg(phase)
            .arg(self.generation.to_string())
            .arg(self.attempt.to_string())
            .arg(self.port.to_string())
            .arg(format!(
                "{:x}",
                sha2::digest::Output::<Sha256>::from(self.candidate)
            ));
        process::output(&mut command, CONTROL, 8192).expect("bounded replacement CLI")
    }

    pub(super) fn succeed(&self, phase: &str) {
        let outcome = self.run(phase);
        assert!(
            outcome.status.success(),
            "replace-live {phase} returned {}\n{}\n{}",
            outcome.status,
            String::from_utf8_lossy(&outcome.stdout),
            String::from_utf8_lossy(&outcome.stderr),
        );
    }

    pub(super) fn check_plan(&self, plan: ReplacementPlan, predecessor: &Inspect) {
        assert_eq!(plan.current, predecessor.receipt());
        assert_eq!(plan.next.0, self.generation + 1);
        assert_eq!(
            (plan.group, usize::from(plan.slot), plan.port),
            (0, RETIRED, self.port)
        );
        assert_eq!(plan.members, predecessor.pins);
        assert_eq!(plan.candidate, self.candidate);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Inspect {
    pub generation: u64,
    pub pins: [[u8; 32]; 3],
    layout: Vec<u8>,
    fingerprint: [u8; 32],
}

impl Inspect {
    pub(super) fn load(path: &Path) -> Self {
        let layout = fs::read(path.join("placement.v1")).unwrap();
        let membership = fs::read(path.join("members.v1")).unwrap();
        let pins_at = MAGIC.len() + 8;
        let seal_at = pins_at + 3 * 32;
        assert_eq!(membership.len(), seal_at + 32);
        assert!(membership.starts_with(MAGIC));
        let seal: [u8; 32] = Sha256::new()
            .chain_update(&layout)
            .chain_update(&membership[..seal_at])
            .finalize()
            .into();
        assert_eq!(&membership[seal_at..], &seal);
        Self {
            generation: u64::from_le_bytes(membership[MAGIC.len()..pins_at].try_into().unwrap()),
            pins: std::array::from_fn(|slot| {
                membership[pins_at + slot * 32..pins_at + (slot + 1) * 32]
                    .try_into()
                    .unwrap()
            }),
            layout,
            fingerprint: hash(&membership),
        }
    }

    pub(super) fn receipt(&self) -> (u64, [u8; 32]) {
        (self.generation, self.fingerprint)
    }

    pub(super) fn assert_successor(&self, before: &Self, candidate: [u8; 32]) {
        let mut pins = before.pins;
        pins[RETIRED] = candidate;
        assert_eq!(self.generation, before.generation + 1);
        assert_eq!(self.layout, before.layout);
        assert_eq!(self.pins, pins);
    }
}

pub(super) fn assert_committed(path: &Path, published: &Inspect, expected: ReplacementIntent) {
    assert_eq!(&Inspect::load(path), published);
    let db = open(path);
    let state = db.replacement_state().unwrap();
    assert!(state.active.is_none());
    let committed = state.last.expect("persisted replacement outcome");
    assert_eq!(committed.intent, expected);
    assert_eq!(committed.phase, ReplacementPhase::Committed);
    assert_eq!(committed.intent.plan.next, published.receipt());
    assert_eq!(db.placement_receipt().unwrap(), Some(published.receipt()));
}
