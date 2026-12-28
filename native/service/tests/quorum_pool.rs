//! Linux same-socket quorum pool acceptance with real local voters and owners.
//! To run the full drill, set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to absolute
//! paths of trusted local binaries, then run on Linux from the repository root:
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml
//!   --test quorum_pool -- --ignored --exact
//!   quorum_pool_rolling_loss_preserves_the_listener_and_exact_receipts
#![cfg(target_os = "linux")]

#[path = "support/restart_ports.rs"]
mod restart_ports;

#[path = "quorum_pool/action_proofs.rs"]
mod action_proofs;
#[path = "quorum_pool/catalog.rs"]
mod catalog;
#[path = "quorum_pool/child.rs"]
mod child;
#[path = "quorum_pool/deferred.rs"]
mod deferred;
#[path = "quorum_pool/deferred_cut.rs"]
mod deferred_cut;
#[path = "quorum_pool/degraded_roles.rs"]
mod degraded_roles;
#[path = "quorum_pool/large_turnover.rs"]
mod large_turnover;
#[path = "quorum_large_loss/voters.rs"]
mod large_voters;
#[path = "quorum_pool/large_workers.rs"]
mod large_workers;
#[path = "quorum_pool/nearby.rs"]
mod nearby;
#[path = "quorum_pool/nearby_roles.rs"]
mod nearby_roles;
#[path = "replace_recovery/gate.rs"]
mod owner_gate;
#[path = "quorum_pool/owner_verify.rs"]
mod owner_verify;
#[path = "quorum_pool/wire.rs"]
mod pool_wire;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;
#[path = "quorum_pool/ram.rs"]
mod ram;
#[path = "quorum_pool/rebuild_many.rs"]
mod rebuild_many;
#[path = "quorum_pool/reclaim.rs"]
mod reclaim;
#[path = "quorum_pool/reclaim_refusal.rs"]
mod reclaim_refusal;
#[path = "quorum_pool/referenced.rs"]
mod referenced;
#[path = "quorum_pool/replace.rs"]
mod replace;
#[path = "quorum_pool/retire_action.rs"]
mod retire_action;
#[path = "quorum_pool/retired_disk.rs"]
mod retired_disk;
#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[path = "quorum_pool/strict.rs"]
mod strict;
#[allow(dead_code)]
mod support;
#[path = "quorum_pool/turnover.rs"]
mod turnover;
#[path = "quorum_pool/turnover_actions.rs"]
mod turnover_actions;
#[path = "quorum_pool/turnover_capacity.rs"]
mod turnover_capacity;
#[path = "quorum_pool/turnover_growth.rs"]
mod turnover_growth;
#[path = "quorum_pool/turnover_loop.rs"]
mod turnover_loop;
#[path = "quorum_pool/turnover_plan.rs"]
mod turnover_plan;
#[path = "quorum_pool/turnover_ram.rs"]
mod turnover_ram;
#[path = "quorum_pool/turnover_receipt_edges.rs"]
mod turnover_receipt_edges;
#[path = "quorum_pool/turnover_reuse.rs"]
mod turnover_reuse;
#[path = "quorum_pool/turnover_windows.rs"]
mod turnover_windows;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use child::{Managed, Process, until};
use pool_wire::{Item, connect, verify};
use rustix::process::Signal;
use std::{
    collections::BTreeSet,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};
use support::TestRoot;
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const CALL: Duration = Duration::from_secs(5);
const CAPTURE: usize = 8192;

fn service(verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb);
    command
}

fn pool(config: &Path, port: u16) -> Command {
    let mut command = service("quorum-pool");
    command
        .arg(config)
        .arg(port.to_string())
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_FRONTEND_RAM_BYTES", "1048576");
    command
}

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn refusal(command: &mut Command) -> String {
    let Output {
        status,
        stdout,
        stderr,
    } = process::output(command, START, CAPTURE).expect("bounded CLI rejection");
    assert_eq!(
        status.code(),
        Some(1),
        "{status}: {}",
        String::from_utf8_lossy(&stderr)
    );
    assert!(stdout.is_empty(), "rejected command printed readiness");
    String::from_utf8(stderr).unwrap()
}

#[test]
fn quorum_pool_refuses_zero_port_and_invalid_bootstrap() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("invalid.conf");
    std::fs::write(&config, b"invalid bootstrap").unwrap();
    let zero = refusal(&mut pool(&config, 0));
    let diagnostic = zero.to_ascii_lowercase();
    assert!(
        diagnostic.contains("port") && !diagnostic.contains("usage:"),
        "expected pool-specific port refusal, got {zero:?}"
    );
    let bad = refusal(&mut pool(&config, 19079));
    let diagnostic = bad.to_ascii_lowercase();
    assert!(
        diagnostic.contains("config") || diagnostic.contains("bootstrap"),
        "expected bootstrap refusal, got {bad:?}"
    );
    assert!(!diagnostic.contains("usage:"), "{bad}");
}

#[test]
fn quorum_pool_worker_requires_an_inherited_listener() {
    let root = TestRoot::new().unwrap();
    let error = refusal(
        service("quorum-pool-worker")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(std::process::id().to_string())
            .arg(root.path().join("unused.conf"))
            .args(["19079", "1", &"0".repeat(64)]),
    );
    // The bounded CLI helper supplies /dev/null on stdin.
    assert!(error.contains("inherited quorum-pool listener"), "{error}");
}

struct LivePool {
    process: Managed,
    socket: PathBuf,
    addr: SocketAddrV4,
}

impl LivePool {
    async fn start(root: &Path, config: &Path, addr: SocketAddrV4) -> Self {
        Self::launch(root, &mut pool(config, addr.port()), addr).await
    }

    async fn launch(root: &Path, command: &mut Command, addr: SocketAddrV4) -> Self {
        let process = Managed::start(root, "pool", command);
        let ready = format!("{addr}\n");
        until(START, "pool readiness", || {
            process.alive();
            let (stdout, _) = process.output();
            if !stdout.contains('\n') {
                return None;
            }
            assert_eq!(stdout, ready);
            Some(())
        })
        .await;
        let socket = child::listener(addr.port());
        // At readiness, both direct workers must already hold the same socket.
        let workers = child::workers(process.pid(), &socket);
        assert_eq!(
            workers.len(),
            2,
            "expected two listener holders at readiness"
        );
        Self {
            process,
            socket,
            addr,
        }
    }

    fn workers(&self) -> BTreeSet<u32> {
        child::workers(self.process.pid(), &self.socket)
    }

    fn assert_survivor(&self, survivor: &Process, phase: &str) {
        let parent = self.process.pid();
        let holds = survivor.holds_listener(parent, &self.socket);
        if !matches!(holds, Ok(true)) {
            let evidence = survivor.listener_diagnosis(parent, &self.socket);
            let before = self.process.output();
            // Collect an exit report if the supervisor is in its bounded
            // shutdown path. The original failed observation still fails.
            std::thread::sleep(Duration::from_millis(100));
            let after = self.process.output();
            panic!(
                "{phase}: original survivor {} stopped holding the listener ({holds:?}); {evidence}; pool before={before:?}, after={after:?}",
                survivor.pid,
            );
        }
    }

    async fn loss(&self, victim: &Process, survivor: &Process) -> Process {
        let parent = Process::open(self.process.pid()).unwrap();
        parent.send(Signal::STOP);
        until(CALL, "paused pool supervisor", || {
            child::stopped(parent.pid).then_some(())
        })
        .await;
        assert_eq!(self.workers(), BTreeSet::from([victim.pid, survivor.pid]));
        self.assert_survivor(survivor, "supervisor stopped before worker kill");
        assert!(victim.holds_listener(parent.pid, &self.socket).unwrap());
        victim.send(Signal::KILL);
        until(CALL, "killed worker to stop serving", || {
            (child::exited(victim.pid) && victim.has_exited().unwrap()).then_some(())
        })
        .await;
        self.assert_survivor(survivor, "worker killed while supervisor stopped");
        // The stopped supervisor has not reaped the victim. The pidfd
        // must already distinguish it from its still-serving sibling.
        assert!(victim.has_exited().unwrap());
        assert!(!victim.holds_listener(parent.pid, &self.socket).unwrap());
        assert_eq!(self.workers(), BTreeSet::from([survivor.pid]));
        parent
    }

    async fn replacement(&self, victim: &Process, survivor: &Process) -> Process {
        let mut reported_omission = false;
        until(START, "a new worker on the same listener", || {
            self.assert_survivor(survivor, "waiting for worker replacement");
            self.process.alive();
            let pids = self.workers();
            if !pids.contains(&survivor.pid) && !reported_omission {
                eprintln!(
                    "worker census {pids:?} omitted live listener holder {}",
                    survivor.pid
                );
                reported_omission = true;
            }
            // The kernel child list can omit a sibling when another child is
            // reaped during enumeration. Require a full census before accepting
            // the replacement, and independently reject any real survivor loss.
            let pid = replacement_in(&pids, victim.pid, survivor.pid)?;
            if !child::missing(victim.pid) {
                return None;
            }
            let new = match Process::open(pid) {
                Ok(process) => process,
                Err(error)
                    if error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()) =>
                {
                    return None;
                }
                Err(error) => panic!("opening replacement {pid}: {error}"),
            };
            new.holds_listener(self.process.pid(), &self.socket)
                .unwrap()
                .then_some(new)
        })
        .await
    }
}

fn replacement_in(pids: &BTreeSet<u32>, victim: u32, survivor: u32) -> Option<u32> {
    assert!(pids.len() <= 2, "unexpected listener holders: {pids:?}");
    if pids.len() != 2 || !pids.contains(&survivor) || pids.contains(&victim) {
        return None;
    }
    pids.iter().copied().find(|&pid| pid != survivor)
}

#[test]
fn replacement_requires_a_complete_worker_census() {
    let (victim, survivor, replacement) = (10, 11, 12);
    for incomplete in [
        BTreeSet::new(),
        BTreeSet::from([replacement]),
        BTreeSet::from([victim, survivor]),
        BTreeSet::from([replacement, 13]),
    ] {
        assert_eq!(replacement_in(&incomplete, victim, survivor), None);
    }
    assert_eq!(
        replacement_in(&BTreeSet::from([survivor, replacement]), victim, survivor),
        Some(replacement)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn quorum_pool_rolling_loss_preserves_the_listener_and_exact_receipts() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn quorum_pool_keeps_replacement_when_sibling_dies_before_readiness_is_consumed() -> Result<()>
{
    tokio::time::timeout(Duration::from_secs(90), unconsumed_readiness()).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted Bazel 7.6.1, etcd and etcdctl on Linux"]
async fn bazel_deferred_owner_loss() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = catalog::Catalog::start(&root).await;
    let SocketAddr::V4(addr) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()? else {
        unreachable!()
    };
    // A router RAM hit could conceal an unreadable replica.
    let mut command = pool(&catalog.config, addr.port());
    command.env_remove("FORGE_FRONTEND_RAM_BYTES");
    let live = LivePool::launch(root.path(), &mut command, addr).await;
    let result = deferred::run(&root, &mut catalog, addr).await;
    live.process.stop().await;
    catalog.stop().await;
    result
}

async fn unconsumed_readiness() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let SocketAddr::V4(addr) = reserved.local_addr()? else {
        unreachable!()
    };
    drop(reserved);
    let pool = LivePool::start(root.path(), &catalog.config, addr).await;
    let initial: Vec<_> = pool.workers().into_iter().collect();
    assert_eq!(initial.len(), 2);
    let (victim, old) = (Process::open(initial[0])?, Process::open(initial[1])?);
    let warm = Item::new(31);
    pool_wire::seed(&connect(addr).await?, &warm).await?;

    // Withhold real catalog replies until the replacement has inherited
    // the listener and the supervisor is stopped again. Each voter is an
    // owned direct child identified by its enrolled listening socket.
    let voters = catalog.endpoints.map(|port| {
        let holders = child::workers(std::process::id(), &child::listener(port));
        assert_eq!(holders.len(), 1, "expected one local voter for port {port}");
        Process::open(*holders.first().unwrap()).unwrap()
    });
    let parent = pool.loss(&victim, &old).await;
    let mut parked = Vec::new();
    for voter in &voters {
        parked.push(voter.pause(CALL).await);
    }
    parent.send(Signal::CONT);
    let new = pool.replacement(&victim, &old).await;
    let parent_pause = parent.pause(CALL).await;
    let ready = format!("pid={} ready", new.pid);
    assert!(
        !pool.process.output().1.contains(&ready),
        "replacement readiness was consumed before the gate"
    );

    // The fresh connection can only be served by the replacement. Keep
    // the supervisor stopped so its side of the readiness pipe stays unread.
    let old_pause = old.pause(CALL).await;
    drop(parked);
    let client = connect(addr).await?;
    verify(&client, &warm).await?;
    pool.assert_survivor(
        &new,
        "replacement served a fresh client before sibling kill",
    );
    assert!(child::stopped(parent.pid));
    assert!(child::stopped(old.pid));
    assert!(
        !pool.process.output().1.contains(&ready),
        "supervisor consumed readiness while stopped"
    );
    old.send(Signal::KILL);
    until(
        CALL,
        "old sibling killed before supervisor consumes readiness",
        || (child::exited(old.pid) && old.has_exited().unwrap()).then_some(()),
    )
    .await;
    drop(old_pause);
    verify(&client, &warm).await?;
    pool.assert_survivor(
        &new,
        "ready replacement with old sibling dead and supervisor stopped",
    );
    eprintln!(
        "pool interruption gate: old sibling {} dead, replacement {} served exact bytes, supervisor {} still stopped",
        old.pid, new.pid, parent.pid
    );
    drop(parent_pause);

    let next = pool.replacement(&old, &new).await;
    pool.assert_survivor(&new, "replacement survived supervisor resumption");
    assert_eq!(pool.workers(), BTreeSet::from([new.pid, next.pid]));
    let fresh = connect(addr).await?;
    let after = Item::new(32);
    pool_wire::seed(&fresh, &after).await?;
    verify(&fresh, &after).await?;
    verify(&client, &warm).await?;
    drop((fresh, client));
    pool.process.stop().await;
    until(CALL, "both replacement workers reaped", || {
        [new.pid, next.pid]
            .into_iter()
            .all(child::missing)
            .then_some(())
    })
    .await;
    assert_eq!(pool.process.output().0, format!("{addr}\n"));
    drop(pool);
    catalog.stop().await;
    Ok(())
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let SocketAddr::V4(addr) = socket.local_addr()? else {
        unreachable!()
    };
    let contested = refusal(&mut pool(&catalog.config, addr.port()));
    let address_in_use = rustix::io::Errno::ADDRINUSE.raw_os_error();
    assert!(
        contested.contains(&format!("(os error {address_in_use})")),
        "{contested}"
    );
    assert!(TcpStream::connect_timeout(&addr.into(), CALL).is_ok());
    drop(socket);

    let pool = LivePool::start(root.path(), &catalog.config, addr).await;
    let start: Vec<_> = pool.workers().into_iter().collect();
    let (first, second) = (Process::open(start[0])?, Process::open(start[1])?);
    let [warm, midway, final_item] = [0, 1, 2].map(Item::new);
    {
        let client = connect(addr).await?;
        pool_wire::seed(&client, &warm).await?;
        verify(&client, &warm).await?;
        verify(&client, &warm).await?;
    }

    let parent = pool.loss(&first, &second).await;
    let established = connect(pool.addr).await?;
    verify(&established, &warm).await?;
    pool_wire::seed(&established, &midway).await?;
    verify(&established, &midway).await?;
    assert!(child::stopped(parent.pid));
    assert_eq!(pool.workers(), BTreeSet::from([second.pid]));
    parent.send(Signal::CONT);
    let first_replacement = pool.replacement(&first, &second).await;
    // The inherited descriptor alone cannot prove a worker is serving yet.
    // Give the replacement one verified RPC with the old survivor stopped.
    let survivor = &second;
    survivor.send(Signal::STOP);
    until(CALL, "old survivor paused", || {
        child::stopped(second.pid).then_some(())
    })
    .await;
    verify(&connect(pool.addr).await?, &midway).await?;
    survivor.send(Signal::CONT);

    let parent = pool.loss(&second, &first_replacement).await;
    {
        pool_wire::verify_after_disconnect(&established, &midway).await?;
        let client = connect(addr).await?;
        for item in [&warm, &midway] {
            verify(&client, item).await?;
        }
        pool_wire::seed(&client, &final_item).await?;
        verify(&client, &final_item).await?;
    }
    parent.send(Signal::CONT);
    let second_replacement = pool.replacement(&second, &first_replacement).await;
    for owner in &catalog.owners {
        let direct = connect(owner.ready.address).await?;
        for item in [&warm, &midway, &final_item] {
            pool_wire::cas(&direct, item).await?;
        }
    }

    // Keep a healthy worker as a witness while a respawn is refused.
    let original = catalog::perturb(&catalog.config);
    let parent = pool.loss(&second_replacement, &first_replacement).await;
    let witness = connect(pool.addr).await?;
    verify(&witness, &final_item).await?;
    parent.send(Signal::CONT);
    // Wait for an observed response to the changed file before repairing it.
    until(START, "bootstrap change diagnostic", || {
        let (_, stderr) = pool.process.output();
        let rejected = stderr.lines().any(|line| {
            let text = line.to_ascii_lowercase();
            (text.contains("bootstrap") || text.contains("config"))
                && ["chang", "mismatch", "differs"]
                    .iter()
                    .any(|word| text.contains(word))
        });
        pool.assert_survivor(&first_replacement, "rejecting changed bootstrap");
        (rejected && pool.workers() == BTreeSet::from([first_replacement.pid])).then_some(())
    })
    .await;
    verify(&witness, &midway).await?;
    verify(&connect(addr).await?, &final_item).await?;
    catalog::replace(&catalog.config, &original);

    let recovered = pool
        .replacement(&second_replacement, &first_replacement)
        .await;
    let live = [first_replacement.pid, recovered.pid];
    drop(witness);
    pool.process.stop().await;
    assert_eq!(pool.process.output().0, format!("{addr}\n"));
    until(CALL, "pool workers reaped", || {
        live.iter().all(|&pid| child::missing(pid)).then_some(())
    })
    .await;
    assert!(
        TcpStream::connect_timeout(&addr.into(), CALL).is_err(),
        "pool listener survived shutdown"
    );
    drop(pool);
    catalog.stop().await;
    Ok(())
}
