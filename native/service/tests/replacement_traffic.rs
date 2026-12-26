//! Prove that a live predecessor cannot supply an extra acknowledgement
//! during strict recovery of a copying replacement intent.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "replace_live/fixture.rs"]
mod fixture;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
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

use fixture::{Inspect, Operation, authority, hash, open, owner, reserve, stop};
use forge_service::store::{ReplacementIntent, ReplacementPhase};
use std::{fs, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tonic::{Code, Status};
use wire_client::{Blob, Client};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const EXIT: Duration = Duration::from_secs(5);
const RETIRED: usize = 1;

fn kill(mut service: Service) {
    assert_eq!(service.crash(EXIT).unwrap().status.signal(), Some(9));
}

fn assert_debt(path: &Path, intent: ReplacementIntent, blobs: &[&Blob]) {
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
    let mut expected: Vec<_> = blobs
        .iter()
        .map(|blob| (hash(&blob.data), blob.data.len() as u64))
        .collect();
    expected.sort_unstable();
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

fn refuse_missing_envelope(root: &TestRoot, actions: &Path, port: u16, ports: [u16; 3]) {
    let mut command = root.router(actions, port, &[ports]);
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let error = match root.start(command, START) {
        Ok(router) => {
            stop(router);
            panic!("started with an active replacement and bare predecessor membership");
        }
        Err(error) => error,
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("refusal must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr
            .contains("active replacement predecessor lacks the authority membership envelope"),
        "{exit:?}"
    );
}

fn unavailable(error: Status) {
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_traffic_fences_live_retired_owner_through_survivor_loss_and_cold_reopen() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let paths = ["left", "retired", "right"].map(|name| root.store(name).unwrap());
    let [left, retired, right] = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = [&left, &retired, &right].map(|owner| owner.ready.address.port());
    let router = authority(&root, &actions, 0, ports, false);
    let port = router.ready.address.port();
    let seed = Blob::new(b"published while all original owners accepted traffic");
    Client::new(&router).put(&[&seed]).await;
    let layout = fs::read(actions.join("placement.v1")).unwrap();
    let member_file = actions.join("members.v1");
    let membership = fs::read(&member_file).unwrap();
    let predecessor = Inspect::load(&actions);
    let retired_path = paths[RETIRED].join("payload.v1.seg");
    assert_eq!(fs::read(&retired_path).unwrap(), seed.data);
    stop(router);
    let router = authority(&root, &actions, port, ports, true);

    let candidate = root.store("candidate").unwrap();
    stop(owner(&root, &candidate, 0, false));
    let candidate = open(&candidate).member_id().unwrap().unwrap();
    assert!(!predecessor.pins.contains(&candidate));
    stop(retired);
    let vacancy = reserve(ports[RETIRED]);
    let change = Operation {
        path: &actions,
        generation: predecessor.generation,
        attempt: 1,
        port: ports[RETIRED],
        candidate,
    };
    change.succeed("begin");
    let envelope = fs::read(&member_file).unwrap();
    assert!(envelope.starts_with(b"forge-members-replacement-v1\0"));
    kill(router);

    let intent = open(&actions)
        .replacement_state()
        .unwrap()
        .active
        .unwrap()
        .intent;
    assert_eq!(intent.id, change.attempt);
    change.check_plan(intent.plan, &predecessor);
    assert_debt(&actions, intent, &[]);
    drop(vacancy);
    let retired = owner(&root, &paths[RETIRED], ports[RETIRED], true);

    // Replay the unsupported split between the persisted intent and the
    // original membership. Only the stopped private fixture is modified.
    fs::write(&member_file, &membership).unwrap();
    refuse_missing_envelope(&root, &actions, port, ports);
    assert_eq!(fs::read(&member_file).unwrap(), membership);
    assert_eq!(fs::read(actions.join("placement.v1")).unwrap(), layout);
    assert_debt(&actions, intent, &[]);
    fs::write(&member_file, &envelope).unwrap();

    let router = authority(&root, &actions, port, ports, true);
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
    let _left_vacancy = reserve(ports[0]);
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
    assert_debt(&actions, intent, &[&a, &b]);

    // Both the authority and the sole eligible owner must recover from
    // their durable volumes. The predecessor is still answering.
    kill(right);
    let right = owner(&root, &paths[2], ports[2], true);
    let router = authority(&root, &actions, port, ports, true);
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
    assert_debt(&actions, intent, &[&a, &b]);
    assert_eq!(fs::read(&member_file).unwrap(), envelope);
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
