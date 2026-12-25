//! Prove that a live predecessor cannot supply an extra acknowledgement
//! during strict recovery of a copying replacement intent.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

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
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use forge_service::store::{ReplacementIntent, ReplacementPhase, ReplacementPlan, Store};
use sha2::{Digest, Sha256};
use std::{fs, net::Ipv4Addr, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::net::TcpSocket;
use tonic::{Code, Status};
use wire_client::{Blob, Client};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const EXIT: Duration = Duration::from_secs(5);
const MAGIC: &[u8] = b"forge-members-v1\0";
const RETIRED: usize = 1;

fn owner(root: &TestRoot, path: &Path, port: u16, strict: bool) -> Service {
    let mut command = root.owner(path, port);
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let owner = root.start(command, START).unwrap();
    if port != 0 {
        assert_eq!(owner.ready.address.port(), port);
    }
    owner
}

fn authority(root: &TestRoot, path: &Path, ports: [u16; 3], strict: bool) -> Service {
    let mut command = root.router(path, 0, &[ports]);
    command.env("FORGE_MIRROR_ACKS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).unwrap()
}

fn reserved_port(port: u16) -> TcpSocket {
    // Reserve across TIME_WAIT without opening a listener that could be
    // mistaken for a serving owner.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket.set_reuseaddr(false).unwrap();
    socket
}

fn kill(mut service: Service) {
    assert_eq!(service.crash(EXIT).unwrap().status.signal(), Some(9));
}

fn stop(mut service: Service) {
    assert!(service.terminate(EXIT).unwrap().status.success());
}

fn open(path: &Path) -> Store {
    Store::open_existing(path, 16 << 20, 1024, 4096).unwrap()
}

fn hash(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn begin(
    path: &Path,
    membership: &[u8],
    layout: &[u8],
    retired_port: u16,
    candidate: [u8; 32],
) -> ReplacementIntent {
    let pins_at = MAGIC.len() + 8;
    let seal_at = pins_at + 96;
    assert_eq!(membership.len(), seal_at + 32);
    assert_eq!(&membership[..MAGIC.len()], MAGIC);
    assert_eq!(&membership[MAGIC.len()..pins_at], &1u64.to_le_bytes());
    let seal = |body: &[u8]| -> [u8; 32] {
        Sha256::new()
            .chain_update(layout)
            .chain_update(body)
            .finalize()
            .into()
    };
    assert_eq!(&membership[seal_at..], &seal(&membership[..seal_at]));
    let members = std::array::from_fn(|member| {
        membership[pins_at + member * 32..pins_at + (member + 1) * 32]
            .try_into()
            .unwrap()
    });
    let mut next = membership.to_vec();
    next[MAGIC.len()..pins_at].copy_from_slice(&2u64.to_le_bytes());
    let retired_at = pins_at + RETIRED * 32;
    next[retired_at..retired_at + 32].copy_from_slice(&candidate);
    let next_seal = seal(&next[..seal_at]);
    next[seal_at..].copy_from_slice(&next_seal);
    let intent = ReplacementIntent {
        id: 1,
        plan: ReplacementPlan {
            current: (1, hash(membership)),
            next: (2, hash(&next)),
            group: 0,
            slot: RETIRED as u8,
            port: retired_port,
            members,
            candidate,
        },
    };
    let fence = fs::File::open(path.join("placement.v1")).unwrap();
    fence.try_lock().unwrap();
    let mut store = open(path);
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some(intent.plan.current)
    );
    assert_eq!(
        store.begin_replacement(intent).unwrap().phase,
        ReplacementPhase::Copying
    );
    intent
}

fn assert_debt(path: &Path, intent: ReplacementIntent, blobs: [&Blob; 2]) {
    let store = open(path);
    let state = store.replacement_state().unwrap();
    let active = state.active.unwrap();
    assert_eq!(active.intent, intent);
    assert_eq!(active.phase, ReplacementPhase::Copying);
    assert!(state.last.is_none());
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some(intent.plan.current)
    );
    let mut expected = blobs.map(|blob| (hash(&blob.data), blob.data.len() as u64));
    expected.sort_unstable();
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

fn unavailable(error: Status) {
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
}

#[tokio::test]
async fn replacement_traffic_fences_live_retired_owner_through_survivor_loss_and_cold_reopen() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let paths = ["left", "retired", "right"].map(|name| root.store(name).unwrap());
    let [left, retired, right] = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = [&left, &retired, &right].map(|owner| owner.ready.address.port());
    let router = authority(&root, &actions, ports, false);
    let seed = Blob::new(b"published while all original owners accepted traffic");
    Client::new(&router).put(&[&seed]).await;
    let layout = fs::read(actions.join("placement.v1")).unwrap();
    let membership = fs::read(actions.join("members.v1")).unwrap();
    let retired_path = paths[RETIRED].join("payload.v1.seg");
    assert_eq!(fs::read(&retired_path).unwrap(), seed.data);
    kill(router);

    // This test stops at Copying. It creates an actual replacement identity
    // and stages the checked intent offline, without publishing its successor.
    let candidate = root.store("candidate").unwrap();
    let candidate = Store::open(&candidate, 16 << 20, 1024, 4096)
        .unwrap()
        .ensure_member_id()
        .unwrap();
    let intent = begin(&actions, &membership, &layout, ports[RETIRED], candidate);

    let router = authority(&root, &actions, ports, true);
    let client = Client::new(&router);
    let a = Blob::new(b"acknowledged via batch during copy");
    let b = Blob::new(b"acknowledged via ByteStream during copy");
    let rejected = Blob::new(b"must not be acknowledged with just one eligible survivor");
    let old = Client::new(&retired);
    old.stream(&seed, 0, 0, Code::Ok).await;
    client.put(&[&a]).await;
    assert_eq!(client.upload(&b).await.unwrap(), b.data.len() as i64);
    client.complete(&a).await;
    client.complete(&b).await;
    for survivor in [&left, &right] {
        Client::new(survivor)
            .read(&[&seed, &a, &b], &[Code::Ok; 3])
            .await;
    }
    old.missing(&[&seed, &a, &b], &[&a, &b]).await;
    assert_eq!(fs::read(&retired_path).unwrap(), seed.data);

    // There are still two live sockets, but only one eligible replica.
    // Failed uploads are allowed to leave bytes on that eligible owner.
    kill(left);
    let _left_vacancy = reserved_port(ports[0]);
    unavailable(client.write(&[&rejected], &[Code::Ok]).await.unwrap_err());
    unavailable(client.upload(&rejected).await.unwrap_err());
    unavailable(client.query(&b).await.unwrap_err());
    client.read(&[&a, &b], &[Code::Ok; 2]).await;
    client.stream(&b, 1, 9, Code::Ok).await;
    old.read(
        &[&seed, &a, &b, &rejected],
        &[Code::Ok, Code::NotFound, Code::NotFound, Code::NotFound],
    )
    .await;
    assert_eq!(fs::read(&retired_path).unwrap(), seed.data);
    drop(client);
    kill(router);
    assert_debt(&actions, intent, [&a, &b]);

    // Both the authority and the sole eligible owner must recover from
    // their durable volumes. The predecessor is still answering.
    kill(right);
    let right = owner(&root, &paths[2], ports[2], true);
    let router = authority(&root, &actions, ports, true);
    let client = Client::new(&router);
    client.read(&[&seed, &a, &b], &[Code::Ok; 3]).await;
    client.stream(&a, 0, 0, Code::Ok).await;
    client.stream(&b, 0, 0, Code::Ok).await;
    old.missing(&[&seed, &a, &b, &rejected], &[&a, &b, &rejected])
        .await;
    assert_eq!(fs::read(&retired_path).unwrap(), seed.data);
    drop(client);
    drop(old);
    stop(router);
    assert_debt(&actions, intent, [&a, &b]);
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), membership);
    assert_eq!(fs::read(actions.join("placement.v1")).unwrap(), layout);

    let offline = open(&paths[0]);
    for blob in [&seed, &a, &b] {
        let bytes = &blob.data;
        assert_eq!(
            offline
                .get(hash(bytes), bytes.len() as u64)
                .unwrap()
                .as_deref(),
            Some(bytes.as_slice()),
        );
    }
    stop(right);
    stop(retired);
    assert_eq!(fs::read(retired_path).unwrap(), seed.data);
}
