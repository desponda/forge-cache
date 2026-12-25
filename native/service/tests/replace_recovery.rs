//! Optional Linux process-loss witnesses for online replacement.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "replace_live/fixture.rs"]
mod fixture;
#[path = "replace_recovery/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "replace_recovery/publication.rs"]
mod publication;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use fixture::{Inspect, Operation, authority, hash, open, owner, reserve, stop};
use forge_service::store::{ReplacementIntent, ReplacementPhase, ReplacementRecord};
use std::{
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Output,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpSocket, time::timeout};
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const RPC: Duration = Duration::from_secs(8);
const RETIRED: usize = 1;
const START: Duration = Duration::from_secs(10);
const ATTEMPT: u64 = 1;

struct Lab {
    root: TestRoot,
    actions: PathBuf,
    retired: PathBuf,
    survivor_paths: [PathBuf; 2],
    survivors: Vec<Service>,
    candidate: PathBuf,
    candidate_pin: [u8; 32],
    ports: [u16; 3],
    router_port: u16,
    predecessor: Inspect,
}

impl Lab {
    async fn begin(seed: &[&Blob]) -> (Self, Service, TcpSocket, Vec<u8>) {
        let root = TestRoot::new().unwrap();
        let actions = root.store("actions").unwrap();
        let retired = root.store("retired").unwrap();
        let survivor_paths = ["left", "right"].map(|name| root.store(name).unwrap());
        let candidate = root.store("candidate").unwrap();
        stop(owner(&root, &candidate, 0, false));
        let candidate_pin = open(&candidate).member_id().unwrap().unwrap();
        let survivors: Vec<_> = survivor_paths
            .iter()
            .map(|dir| owner(&root, dir, 0, false))
            .collect();
        let old = owner(&root, &retired, 0, false);
        let ports = [&survivors[0], &old, &survivors[1]].map(|node| node.ready.address.port());
        let router = authority(&root, &actions, 0, ports, false);
        let router_port = router.ready.address.port();
        Client::new(&router).put(seed).await;
        let predecessor = Inspect::load(&actions);
        assert_eq!(predecessor.generation, 1);
        assert!(!predecessor.pins.contains(&candidate_pin));
        stop(router);
        let router = authority(&root, &actions, router_port, ports, true);
        stop(old);
        let vacancy = reserve(ports[RETIRED]);
        let lab = Self {
            root,
            actions,
            retired,
            survivor_paths,
            survivors,
            candidate,
            candidate_pin,
            ports,
            router_port,
            predecessor,
        };
        lab.operation().succeed("begin");
        let envelope = membership(&lab.actions);
        assert!(envelope.starts_with(b"forge-members-replacement-v1\0"));
        (lab, router, vacancy, envelope)
    }

    fn operation(&self) -> Operation<'_> {
        Operation {
            generation: self.predecessor.generation,
            attempt: ATTEMPT,
            port: self.ports[RETIRED],
            candidate: self.candidate_pin,
            path: &self.actions,
        }
    }

    fn restart(&self) -> Service {
        authority(
            &self.root,
            &self.actions,
            self.router_port,
            self.ports,
            true,
        )
    }

    fn masked(&self, envelope: &[u8], debt: &[&Blob]) -> ReplacementRecord {
        assert_eq!(membership(&self.actions), envelope);
        let store = open(&self.actions);
        let state = store.replacement_state().unwrap();
        let active = state.active.expect("durable predecessor mask");
        self.operation()
            .check_plan(active.intent.plan, &self.predecessor);
        assert_eq!(active.intent.id, ATTEMPT);
        assert!(state.last.is_none());
        assert_eq!(
            store.placement_receipt().unwrap(),
            Some(self.predecessor.receipt())
        );
        let mut expected: Vec<_> = debt
            .iter()
            .map(|item| (hash(&item.data), item.data.len() as u64))
            .collect();
        expected.sort_unstable();
        assert_eq!(store.pending_repairs(None).unwrap(), expected);
        active
    }
}

fn membership(path: &Path) -> Vec<u8> {
    fs::read(path.join("members.v1")).unwrap()
}

fn crash(mut router: Service) {
    let exit = router
        .crash(Duration::from_secs(5))
        .expect("reap killed authority");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

fn refused(output: Output) {
    assert!(
        output.status.code().is_some_and(|code| code != 0),
        "{output:?}"
    );
    assert!(output.stdout.trim_ascii().is_empty(), "{output:?}");
    assert!(!output.stderr.trim_ascii().is_empty(), "{output:?}");
}

async fn assert_survivors(lab: &Lab, items: &[&Blob]) {
    for survivor in &lab.survivors {
        Client::new(survivor)
            .read(items, &vec![Code::Ok; items.len()])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux loopback process-loss drill"]
async fn replacement_recovery_keeps_the_mask_then_the_published_successor() {
    let seed = Blob::new(b"present on the three original owners before replacement");
    let (mut lab, router, vacancy, envelope) = Lab::begin(&[&seed]).await;
    let retired_before = fs::read(lab.retired.join("payload.v1.seg")).unwrap();
    let masked = Blob::new(b"acknowledged with two survivors after the first authority death");
    let action_key = digest(b"masked recovery action");
    let action = action_result(&[&seed], Some(&masked));

    crash(router);
    let active = lab.masked(&envelope, &[]);
    assert_eq!(active.phase, ReplacementPhase::Copying);
    let router = lab.restart();
    let client = Client::new(&router);
    client.read(&[&seed], &[Code::Ok]).await;
    assert_eq!(
        client.upload(&masked).await.unwrap(),
        masked.data.len() as i64
    );
    client.complete(&masked).await;
    assert_eq!(client.update(&action_key, &action).await.unwrap(), action);
    assert_survivors(&lab, &[&seed, &masked]).await;

    // A live original-identity owner is still not the candidate named in
    // this exact operation. It may contain the pre-mask seed.
    drop(vacancy);
    let old = owner(&lab.root, &lab.retired, lab.ports[RETIRED], true);
    refused(lab.operation().run("resume"));
    assert_eq!(membership(&lab.actions), envelope);
    Client::new(&old)
        .read(&[&seed, &masked], &[Code::Ok, Code::NotFound])
        .await;
    stop(old);
    assert_eq!(
        fs::read(lab.retired.join("payload.v1.seg")).unwrap(),
        retired_before
    );
    crash(router);
    // Publishing the action while masked obligates the new member to
    // receive both dependencies, including the original owner's seed.
    assert_eq!(
        lab.masked(&envelope, &[&seed, &masked]).intent,
        active.intent
    );

    let candidate = owner(&lab.root, &lab.candidate, lab.ports[RETIRED], true);
    Client::new(&candidate)
        .read(&[&seed, &masked], &[Code::NotFound; 2])
        .await;
    let router = lab.restart();
    lab.operation().succeed("resume");
    let published = Inspect::load(&lab.actions);
    published.assert_successor(&lab.predecessor, lab.candidate_pin);
    let client = Client::new(&router);
    let after = Blob::new(b"acknowledged after publication and before the last authority kill");
    client.put(&[&after]).await;
    client.complete(&after).await;
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    let ledger = [&seed, &masked, &after];
    Client::new(&candidate).read(&ledger, &[Code::Ok; 3]).await;
    crash(router);
    fixture::assert_committed(&lab.actions, &published, active.intent);

    stop(candidate);
    for survivor in std::mem::take(&mut lab.survivors) {
        stop(survivor);
    }
    let paths = [
        &lab.survivor_paths[0],
        &lab.candidate,
        &lab.survivor_paths[1],
    ];
    let owners =
        std::array::from_fn::<_, 3, _>(|slot| owner(&lab.root, paths[slot], lab.ports[slot], true));
    let router = authority(&lab.root, &lab.actions, lab.router_port, lab.ports, true);
    let client = Client::new(&router);
    client.read(&ledger, &[Code::Ok; 3]).await;
    client.stream(&after, 7, 12, Code::Ok).await;
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    lab.operation().succeed("resume");
    assert_eq!(Inspect::load(&lab.actions), published);
    for owner in owners {
        Client::new(&owner).read(&ledger, &[Code::Ok; 3]).await;
        stop(owner);
    }
    stop(router);
    fixture::assert_committed(&lab.actions, &published, active.intent);
}

fn capped_candidate(lab: &Lab, port: u16) -> Service {
    let mut command = lab.root.owner(&lab.candidate, port);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_MAX_OBJECTS", "1");
    lab.root
        .start(command, START)
        .expect("start candidate with one-object quota")
}

fn spawn_resume(lab: &Lab) -> tokio::task::JoinHandle<Output> {
    let path = lab.actions.clone();
    let Operation {
        generation,
        attempt,
        port,
        candidate,
        ..
    } = lab.operation();
    tokio::task::spawn_blocking(move || {
        Operation {
            path: &path,
            generation,
            attempt,
            port,
            candidate,
        }
        .run("resume")
    })
}

fn assert_partial(lab: &Lab, first: &Blob, second: &Blob, pin: ReplacementIntent) {
    let store = open(&lab.candidate);
    assert_eq!(store.member_id().unwrap(), Some(pin.plan.candidate));
    assert!(
        store
            .contains(hash(&first.data), first.data.len() as u64)
            .unwrap()
    );
    assert!(
        !store
            .contains(hash(&second.data), second.data.len() as u64)
            .unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux loopback process-loss and candidate quota drill"]
async fn replacement_recovery_partial_copy_and_quota_refusal_keep_predecessor() {
    let mut payloads = [Blob::new(&[1; 4096]), Blob::new(&[2; 4096])];
    payloads.sort_by_key(|item| hash(&item.data));
    let [first, second] = &payloads;
    let items = [first, second];
    let (lab, router, vacancy, envelope) = Lab::begin(&items).await;
    let backing = capped_candidate(&lab, 0);
    // The gate accepts connections. Permit the real candidate to rebind
    // promptly after the gate's listener and old connections close.
    vacancy.set_reuseaddr(true).unwrap();
    let mut proxy = gate::hold_second_write(vacancy.listen(16).unwrap(), backing.ready.address);
    let resume = spawn_resume(&lab);
    let hold = timeout(START, &mut proxy.arrived)
        .await
        .expect("second candidate write deadline")
        .expect("second candidate write reached the gate");
    assert!(
        !resume.is_finished(),
        "resume exited with a candidate write still held"
    );
    crash(router);
    drop(hold);
    refused(resume.await.unwrap());
    Client::new(&backing)
        .read(&items, &[Code::Ok, Code::NotFound])
        .await;
    proxy.close().await;
    stop(backing);
    let active = lab.masked(&envelope, &[]);
    assert_eq!(active.phase, ReplacementPhase::Copying);
    assert_partial(&lab, first, second, active.intent);
    let candidate_bytes = fs::read(lab.candidate.join("payload.v1.seg")).unwrap();

    let router = lab.restart();
    let candidate = capped_candidate(&lab, lab.ports[RETIRED]);
    for _ in 0..2 {
        refused(lab.operation().run("resume"));
        assert_eq!(membership(&lab.actions), envelope);
        Client::new(&candidate)
            .read(&items, &[Code::Ok, Code::NotFound])
            .await;
        Client::new(&router).read(&items, &[Code::Ok; 2]).await;
        assert_survivors(&lab, &items).await;
    }
    crash(router);
    let current = lab.masked(&envelope, &[]);
    assert_eq!(current.intent, active.intent);
    assert!(matches!(
        current.phase,
        ReplacementPhase::Copying | ReplacementPhase::Abandoned
    ));
    stop(candidate);
    assert_partial(&lab, first, second, active.intent);
    assert_eq!(
        fs::read(lab.candidate.join("payload.v1.seg")).unwrap(),
        candidate_bytes
    );
    for survivor in lab.survivors {
        stop(survivor);
    }
}
