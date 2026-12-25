#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Live two-ack progress, refusal and repair with connected, suspended owners.

#[path = "transport_stall/fixture.rs"]
mod fixture;
#[path = "transport_stall/rpc.rs"]
mod rpc;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use fixture::{Fixture, Owner};
use rpc::{Blob, Client, RPC, digest};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};
use tonic::Code;
use wire::build::bazel::remote::execution::v2::{ActionResult, OutputFile};

const RUN: Duration = Duration::from_secs(110);
const INITIAL_MIN: Duration = Duration::from_millis(4500);
const COOLDOWN_BUDGET: Duration = Duration::from_secs(4);
const REFUSAL_BUDGET: Duration = Duration::from_secs(13);
const REFUSAL_RPC: Duration = Duration::from_secs(15);
const REPAIR_BUDGET: Duration = Duration::from_secs(30);
const REPAIR_SAMPLE: Duration = Duration::from_millis(150);

fn check_cooldown(start: Instant, operation: &str) -> Duration {
    let elapsed = start.elapsed();
    assert!(
        elapsed < COOLDOWN_BUDGET,
        "{operation}: {elapsed:?} exceeded the shared cooldown budget"
    );
    elapsed
}

fn check_outputs(actual: &ActionResult, expected: &ActionResult) {
    assert_eq!(actual.output_files.len(), expected.output_files.len());
    for (actual, expected) in actual.output_files.iter().zip(&expected.output_files) {
        assert_eq!(
            (&actual.path, &actual.digest),
            (&expected.path, &expected.digest)
        );
    }
}

async fn exercise(router: &Client, owners: &[Owner; 3]) {
    let warm = Blob::new(b"healthy channel warmup".to_vec());
    let first = Blob::new(b"first write learns that a connected owner is stalled".to_vec());
    let fast = Blob::new(b"fresh unary write during known outage".to_vec());
    let stream = Blob::new(vec![97; 131_073]);
    let refused = Blob::new(b"fresh write while two owners are stopped".to_vec());
    let ledger = [&first, &fast, &stream];
    let resource = format!(
        "uploads/stalled-owner-fixture/blobs/{}/{}",
        stream.digest.hash, stream.digest.size_bytes
    );
    let action = digest(b"stalled-owner-fixture-action");
    let expected = ActionResult {
        output_files: ledger
            .iter()
            .enumerate()
            .map(|(i, blob)| OutputFile {
                path: format!("{i}.o"),
                digest: Some(blob.digest.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };

    assert_eq!(router.put(&warm, RPC).await.unwrap(), Code::Ok);
    for owner in owners {
        assert_eq!(owner.client.read(&[&warm]).await, [Code::Ok]);
    }

    let paused_first = owners[0].pause().await;
    let dispatch = Instant::now();
    assert_eq!(router.put(&first, RPC).await.unwrap(), Code::Ok);
    let initial = dispatch.elapsed();
    assert!(
        initial >= INITIAL_MIN,
        "first acknowledged write skipped the stalled-owner deadline: {initial:?}"
    );

    let started = Instant::now();
    assert_eq!(router.put(&fast, RPC).await.unwrap(), Code::Ok);
    check_cooldown(started, "batch update");
    assert_eq!(
        router.upload(&stream, &resource).await,
        stream.digest.size_bytes
    );
    check_cooldown(started, "ByteStream upload");
    check_outputs(&router.publish(&action, &expected).await, &expected);
    check_cooldown(started, "action publication");
    assert_eq!(router.missing(&ledger).await, []);
    check_cooldown(started, "presence");
    let status = router.upload_status(&resource).await;
    assert!(status.complete);
    assert_eq!(status.committed_size, stream.digest.size_bytes);
    let cooldown = check_cooldown(started, "upload completion status");

    for owner in &owners[1..] {
        assert_eq!(owner.client.read(&ledger).await, [Code::Ok; 3]);
    }

    let paused_second = owners[1].pause().await;
    let started = Instant::now();
    let code = router
        .put(&refused, REFUSAL_RPC)
        .await
        .unwrap_or_else(|error| error.code());
    assert!(
        matches!(code, Code::Unavailable | Code::DeadlineExceeded),
        "two stopped replicas: {code:?}"
    );
    assert!(
        started.elapsed() < REFUSAL_BUDGET,
        "two-owner refusal approached the client deadline"
    );
    paused_first.resume();
    paused_second.resume();

    timeout(REPAIR_BUDGET, async {
        loop {
            let (a, b, c) = tokio::join!(
                owners[0].client.read(&ledger),
                owners[1].client.read(&ledger),
                owners[2].client.read(&ledger),
            );
            if [a, b, c].iter().all(|copies| copies == &[Code::Ok; 3]) {
                break;
            }
            sleep(REPAIR_SAMPLE).await;
        }
    })
    .await
    .expect("automatic repair did not restore every acknowledged byte");
    check_outputs(&router.action(&action).await, &expected);

    println!(
        "{}",
        serde_json::json!({
            "fixture": "stalled-mirror-v1",
            "initialMs": initial.as_secs_f64() * 1000.0,
            "cooldownMs": cooldown.as_secs_f64() * 1000.0,
            "acknowledgedObjects": ledger.len(),
        })
    );
}

#[tokio::test(flavor = "current_thread")]
async fn connected_stall_uses_cooldown_refuses_second_failure_and_repairs() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt()).unwrap();
    let mut terminate = signal(SignalKind::terminate()).unwrap();
    let fixture = Fixture::new();
    let scenario = async {
        let owners = [
            fixture.owner("owner0").await,
            fixture.owner("owner1").await,
            fixture.owner("owner2").await,
        ];
        let (_router, client) = fixture
            .router(owners.each_ref().map(|owner| owner.port))
            .await;
        exercise(&client, &owners).await;
    };
    // Dropping the scenario resumes a paused owner before reaping children.
    tokio::select! {
        result = timeout(RUN, scenario) => result.expect("connected stall fixture deadline"),
        _ = interrupt.recv() => panic!("stall fixture interrupted"),
        _ = terminate.recv() => panic!("stall fixture terminated"),
    }
}
