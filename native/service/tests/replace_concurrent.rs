//! A real replacement must acknowledge new writes before its copy can finish.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "replace_live/fixture.rs"]
mod fixture;
#[path = "replace_recovery/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "replace_live/retirement.rs"]
mod retirement;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use fixture::{Inspect, Operation, authority, hash, open, owner, reserve, stop};
use forge_service::store::{ReplacementIntent, ReplacementPlan};
use std::{fs, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const RETIRED: usize = 1;
const ATTEMPT: u64 = 1;
const RPC: Duration = Duration::from_secs(8);
const START: Duration = Duration::from_secs(10);
const HELD: Duration = Duration::from_secs(4);
const FIXTURE: Duration = Duration::from_secs(100);

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let paths = ["left", "retired", "right"].map(|name| root.store(name).unwrap());
    let target = root.store("candidate").unwrap();
    stop(owner(&root, &target, 0, false));
    let candidate_id = open(&target).member_id().unwrap().unwrap();

    let [left, retired, right] = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = [&left, &retired, &right].map(|peer| peer.ready.address.port());
    let router = authority(&root, &actions, 0, ports, false);
    let router_port = router.ready.address.port();
    let client = Client::new(&router);

    // The late keys precede both seeds in digest order, and are absent
    // from the inventory page that has already dispatched its second copy.
    let mut objects =
        std::array::from_fn::<_, 4, _>(|i| Blob::new(&vec![i as u8 + 71; 4093 + i * 23]));
    objects.sort_unstable_by_key(|blob| hash(&blob.data));
    let [late_batch, late_stream, first_copy, held_copy] = &objects;
    assert!(
        objects
            .windows(2)
            .all(|pair| hash(&pair[0].data) < hash(&pair[1].data))
    );
    let seeds = [first_copy, held_copy];
    let late = [late_batch, late_stream];
    let ledger = [first_copy, held_copy, late_batch, late_stream];
    let action_key = digest(b"action replaced while the replacement copy is held");
    let old_action = action_result(&[first_copy], None);
    let new_action = action_result(&[late_batch], Some(late_stream));
    client.put(&seeds).await;
    assert_eq!(
        client.update(&action_key, &old_action).await.unwrap(),
        old_action
    );

    let predecessor = Inspect::load(&actions);
    assert_eq!(predecessor.generation, 1);
    assert!(!predecessor.pins.contains(&candidate_id));
    stop(retired);
    let vacancy = reserve(ports[RETIRED]);
    let retired_payload = fs::read(paths[RETIRED].join("payload.v1.seg")).unwrap();
    let operation = Operation {
        generation: predecessor.generation,
        attempt: ATTEMPT,
        port: ports[RETIRED],
        candidate: candidate_id,
        path: &actions,
    };
    operation.succeed("begin");
    let masked = fs::read(actions.join("members.v1")).unwrap();
    assert!(masked.starts_with(b"forge-members-replacement-v1\0"));

    // Keep the same candidate identity and logical port. The proxy holds
    // exactly the second copy before dispatch, letting later RPCs through
    // to the same real candidate process on another loopback port.
    let backing = owner(&root, &target, 0, true);
    let direct = Client::new(&backing);
    direct.read(&ledger, &[Code::NotFound; 4]).await;
    vacancy.set_reuseaddr(true).unwrap();
    let mut gate = gate::hold_second_write(vacancy.listen(16).unwrap(), backing.ready.address);
    let path = actions.clone();
    let generation = operation.generation;
    let port = operation.port;
    let resume = tokio::task::spawn_blocking(move || {
        Operation {
            generation,
            attempt: ATTEMPT,
            port,
            candidate: candidate_id,
            path: &path,
        }
        .run("resume")
    });
    let release = timeout(START, &mut gate.arrived)
        .await
        .expect("second real copy dispatch deadline")
        .expect("replacement copy reached the candidate gate");

    timeout(HELD, async {
        direct.read(&seeds, &[Code::Ok, Code::NotFound]).await;
        direct.read(&late, &[Code::NotFound; 2]).await;
        // The two survivors have this seed, but an omitted masked slot
        // without a ticket cannot produce a complete upload status.
        assert_eq!(
            client.query(held_copy).await.unwrap_err().code(),
            Code::NotFound
        );
        assert!(
            !resume.is_finished(),
            "replacement returned before foreground mutations"
        );

        let batch = [late_batch];
        let ((), uploaded) = tokio::join!(client.put(&batch), client.upload(late_stream));
        assert_eq!(uploaded.unwrap(), late_stream.data.len() as i64);
        // While the retired slot is masked, each successful status requires
        // its own exact digest-and-size ticket. Check before the action can
        // record its dependencies again.
        tokio::join!(client.complete(late_batch), client.complete(late_stream));
        assert_eq!(
            client.update(&action_key, &new_action).await.unwrap(),
            new_action
        );

        // These observations precede release, so the baseline walker could
        // not have supplied either new key or completed its second seed.
        direct.read(&late, &[Code::Ok; 2]).await;
        direct.read(&[held_copy], &[Code::NotFound]).await;
        for survivor in [&left, &right] {
            Client::new(survivor).read(&late, &[Code::Ok; 2]).await;
        }
        assert_eq!(client.action(&action_key).await.unwrap(), new_action);
        assert_eq!(fs::read(actions.join("members.v1")).unwrap(), masked);
        assert!(
            !resume.is_finished(),
            "replacement completed with the copy still blocked"
        );
    })
    .await
    .expect("foreground mutations and readback completed while the copy was held");

    release
        .send(())
        .expect("release the still-blocked second copy");
    let outcome = timeout(Duration::from_secs(30), resume)
        .await
        .expect("replacement publication deadline")
        .unwrap();
    assert!(outcome.status.success(), "replacement failed: {outcome:?}");
    let proof = String::from_utf8(outcome.stdout).unwrap();
    let published = Inspect::load(&actions);
    published.assert_successor(&predecessor, candidate_id);
    retirement::proof(&proof, ATTEMPT, published.generation, late.len());
    let intent = ReplacementIntent {
        id: ATTEMPT,
        plan: ReplacementPlan {
            current: predecessor.receipt(),
            next: published.receipt(),
            group: 0,
            slot: RETIRED as u8,
            port,
            members: predecessor.pins,
            candidate: candidate_id,
        },
    };

    // Publication verifies the copies and switches generations. Retirement
    // belongs to the successor worker and may still be in flight at return.
    retirement::wait_for_retirement(&actions, published.generation, &late).await;
    drop((client, direct));
    stop(router);
    gate.close().await;
    [left, backing, right].into_iter().for_each(stop);
    fixture::assert_committed(&actions, &published, intent);
    assert!(open(&actions).pending_repairs(None).unwrap().is_empty());

    let successor_paths = [&paths[0], &target, &paths[2]];
    let owners = std::array::from_fn::<_, 3, _>(|slot| {
        owner(&root, successor_paths[slot], ports[slot], true)
    });
    let reopened = authority(&root, &actions, router_port, ports, true);
    let cold = Client::new(&reopened);
    cold.read(&ledger, &[Code::Ok; 4]).await;
    assert_eq!(cold.action(&action_key).await.unwrap(), new_action);
    for peer in &owners {
        Client::new(peer).read(&ledger, &[Code::Ok; 4]).await;
    }
    stop(reopened);
    owners.into_iter().for_each(stop);
    fixture::assert_committed(&actions, &published, intent);
    assert!(open(&actions).pending_repairs(None).unwrap().is_empty());
    assert_eq!(
        fs::read(paths[RETIRED].join("payload.v1.seg")).unwrap(),
        retired_payload
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_batch_stream_and_action_commit_during_replacement_copy() {
    timeout(FIXTURE, exercise())
        .await
        .expect("replacement overlap fixture deadline");
}
