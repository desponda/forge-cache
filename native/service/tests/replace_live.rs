//! Manual evidence for same-port online mirror replacement on local storage.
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
#[path = "replace_live/fixture.rs"]
mod fixture;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use fixture::{Inspect, Operation, authority, frontend, owner, reserve, stop};
use forge_service::store::ReplacementPhase;
use std::{fs, time::Duration};
use support::{Service, TestRoot};
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const RPC: Duration = Duration::from_secs(8);
const RETIRED: usize = 1;
const GENERATION: u64 = 1;
const ATTEMPT: u64 = 1;

fn data(tag: u8) -> Blob {
    // Related builds share two identical 32 KiB regions. An independent
    // digest and full byte comparison still distinguish every version.
    let mut data = vec![0xb7; 64 << 10];
    data.extend([tag; 29]);
    Blob::new(&data)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux loopback replacement and cold-reopen drill"]
async fn replace_live_preserves_acknowledged_cas_and_actions() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let paths = ["left", "retired", "right"].map(|name| root.store(name).unwrap());
    let candidate_path = root.store("candidate").unwrap();
    let [left, retired, right] = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = [&left, &retired, &right].map(|node| node.ready.address.port());
    let initial = authority(&root, &actions, 0, ports, false);
    let router_port = initial.ready.address.port();
    let initial_client = Client::new(&initial);
    let seed = data(1);
    let old_log = data(2);
    let unchanged_key = digest(b"stable action");
    let changing_key = digest(b"mutable action fixture");
    let stable = action_result(&[&seed], None);
    let initial_result = action_result(&[&seed], Some(&old_log));
    initial_client.put(&[&seed, &old_log]).await;
    assert_eq!(
        initial_client
            .update(&unchanged_key, &stable)
            .await
            .unwrap(),
        stable
    );
    assert_eq!(
        initial_client
            .update(&changing_key, &initial_result)
            .await
            .unwrap(),
        initial_result
    );
    let initial_members = Inspect::load(&actions);
    assert_eq!(initial_members.generation, GENERATION);
    stop(initial);

    // Provision the candidate with the ordinary owner entry point, then
    // close it before the control plane is given its exact persisted pin.
    stop(owner(&root, &candidate_path, 0, false));
    let candidate_id = fixture::open(&candidate_path).member_id().unwrap().unwrap();
    assert!(!initial_members.pins.contains(&candidate_id));

    let mut router = authority(&root, &actions, router_port, ports, true);
    let proxy = frontend(&root, router_port);
    // Keep the same frontend client through both authority reopens and the
    // publication. Every assertion below reads through this real wire path.
    let client = Client::new(&proxy);
    client.ready_for(&[&seed, &old_log], &[]).await;
    assert_eq!(client.action(&changing_key).await.unwrap(), initial_result);
    stop(retired);
    let vacancy = reserve(ports[RETIRED]);
    let retired_payload = fs::read(paths[RETIRED].join("payload.v1.seg")).unwrap();

    let change = Operation {
        path: &actions,
        generation: GENERATION,
        attempt: ATTEMPT,
        port: ports[RETIRED],
        candidate: candidate_id,
    };
    change.succeed("begin");

    let staged = data(3);
    let staged_log = data(4);
    let staged_result = action_result(&[&staged], Some(&staged_log));
    // Replay a known digest alongside newly acknowledged bytes. The two
    // survivors must both hold them before the candidate is ever bound.
    client.put(&[&seed, &staged, &staged]).await;
    for _ in 0..2 {
        assert_eq!(
            client.upload(&staged_log).await.unwrap(),
            staged_log.data.len() as i64
        );
    }
    client.complete(&staged).await;
    client.complete(&staged_log).await;
    assert_eq!(
        client.update(&changing_key, &staged_result).await.unwrap(),
        staged_result
    );
    let recovered = [&seed, &old_log, &staged, &staged_log];
    for survivor in [&left, &right] {
        Client::new(survivor).read(&recovered, &[Code::Ok; 4]).await;
    }

    stop(router);
    let expected_intent = {
        let db = fixture::open(&actions);
        let state = db.replacement_state().unwrap();
        let active = state.active.expect("begin persisted a replacement");
        assert_eq!(active.phase, ReplacementPhase::Copying);
        assert_eq!(active.intent.id, ATTEMPT);
        assert!(state.last.is_none());
        change.check_plan(active.intent.plan, &initial_members);
        assert_eq!(
            db.placement_receipt().unwrap(),
            Some(active.intent.plan.current)
        );
        let mut expected = [&seed, &staged, &staged_log]
            .map(|item| (fixture::hash(&item.data), item.data.len() as u64));
        expected.sort_unstable();
        assert_eq!(db.pending_repairs(None).unwrap(), expected);
        active.intent
    };
    // Strictly reopen the masked predecessor while its port is still
    // reserved and unavailable. The forwarded action remains readable.
    router = authority(&root, &actions, router_port, ports, true);
    client.ready_for(&recovered, &[]).await;
    assert_eq!(client.action(&changing_key).await.unwrap(), staged_result);

    drop(vacancy);
    let candidate = owner(&root, &candidate_path, ports[RETIRED], true);
    Client::new(&candidate)
        .read(&recovered, &[Code::NotFound; 4])
        .await;
    change.succeed("resume");

    let published = Inspect::load(&actions);
    published.assert_successor(&initial_members, candidate_id);
    client.read(&recovered, &[Code::Ok; 4]).await;
    assert_eq!(client.action(&unchanged_key).await.unwrap(), stable);
    assert_eq!(client.action(&changing_key).await.unwrap(), staged_result);

    let fresh = data(5);
    let final_result = action_result(&[&seed, &fresh], Some(&staged_log));
    client.put(&[&seed, &fresh]).await;
    client.complete(&fresh).await;
    assert_eq!(
        client.update(&changing_key, &final_result).await.unwrap(),
        final_result
    );

    // An exact replay resolves the committed attempt. A different candidate
    // using that same predecessor and attempt may not publish another one.
    change.succeed("resume");
    let stale = Operation {
        candidate: initial_members.pins[RETIRED],
        ..change
    };
    let rejection = stale.run("resume");
    assert!(
        rejection.status.code().is_some_and(|code| code != 0),
        "{rejection:?}"
    );
    assert!(!rejection.stderr.trim_ascii().is_empty(), "{rejection:?}");
    assert_eq!(Inspect::load(&actions), published);

    let ledger = [&seed, &old_log, &staged, &staged_log, &fresh];
    for node in [&left, &candidate, &right] {
        Client::new(node).read(&ledger, &[Code::Ok; 5]).await;
    }
    stop(router);
    for node in [left, candidate, right] {
        stop(node);
    }
    fixture::assert_committed(&actions, &published, expected_intent);
    let successor_paths = [&paths[0], &candidate_path, &paths[2]];
    let reopened = std::array::from_fn::<_, 3, _>(|slot| {
        owner(&root, successor_paths[slot], ports[slot], true)
    });
    router = authority(&root, &actions, router_port, ports, true);
    client.ready_for(&ledger, &[]).await;
    client.read(&ledger, &[Code::Ok; 5]).await;
    client.stream(&fresh, 3, 41, Code::Ok).await;
    assert_eq!(client.action(&unchanged_key).await.unwrap(), stable);
    assert_eq!(client.action(&changing_key).await.unwrap(), final_result);
    for node in &reopened {
        Client::new(node).read(&ledger, &[Code::Ok; 5]).await;
    }
    stop(proxy);
    stop(router);
    for node in reopened {
        stop(node);
    }
    fixture::assert_committed(&actions, &published, expected_intent);
    for (slot, path) in successor_paths.into_iter().enumerate() {
        assert_eq!(
            fixture::open(path).member_id().unwrap(),
            Some(published.pins[slot])
        );
    }
    let retired = fixture::open(&paths[RETIRED]);
    assert_eq!(
        retired.member_id().unwrap(),
        Some(initial_members.pins[RETIRED])
    );
    assert_eq!(
        fs::read(paths[RETIRED].join("payload.v1.seg")).unwrap(),
        retired_payload
    );
    for item in [&staged, &staged_log, &fresh] {
        assert!(
            !retired
                .contains(fixture::hash(&item.data), item.data.len() as u64)
                .unwrap()
        );
    }
}
