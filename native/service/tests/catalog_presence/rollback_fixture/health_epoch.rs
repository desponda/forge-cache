//! Exercise operator health across both views of a prepared append.

use super::*;
use crate::support::Exit;
use serde_json::json;
use tokio::{sync::oneshot, task::JoinHandle};
use tonic::transport::Endpoint as TransportEndpoint;
use tower::{ServiceExt, service_fn};

const REPORT_LIMIT: u64 = 4096;
const BUCKETS: u64 = 1 << 16;

fn health(fixture: &Fixture) -> JoinHandle<(Exit, String)> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", fixture.acks.to_string())
        .arg("quorum-health")
        .arg(&fixture.config);
    let (reader, writer) = io::pipe().unwrap();
    let report = fixture.root.start_report(command, writer).unwrap();
    tokio::task::spawn_blocking(move || {
        let exit = report.wait(START).expect("quorum-health deadline");
        let mut stdout = String::new();
        reader
            .take(REPORT_LIMIT + 1)
            .read_to_string(&mut stdout)
            .unwrap();
        assert!(stdout.len() as u64 <= REPORT_LIMIT);
        (exit, stdout)
    })
}

fn group(
    actual: &Value,
    index: usize,
    ports: [u16; 3],
    buckets: u64,
    statuses: [&str; 3],
) -> Value {
    let owners: [Value; 3] = std::array::from_fn(|slot| {
        let elapsed = actual["owners"][slot]["elapsed_ms"]
            .as_u64()
            .expect("nonnegative integer probe duration");
        json!({ "port": ports[slot], "status": statuses[slot], "elapsed_ms": elapsed })
    });
    let responding = statuses.iter().filter(|&&status| status == "ok").count();
    json!({
        "group": index,
        "ports": ports,
        "weight": 1,
        "buckets": buckets,
        "owners": owners,
        "responding_members": responding,
        "status": if responding == 3 { "full" } else { "one_unavailable" },
    })
}

async fn expect_health(
    fixture: &Fixture,
    status: &Value,
    target: Option<[&str; 3]>,
    exit_code: i32,
) {
    let (exit, stdout) = health(fixture).await.unwrap();
    assert_eq!(exit.status.code(), Some(exit_code), "{exit:?}");
    let actual: Value = serde_json::from_str(&stdout).expect("exactly one JSON health report");
    assert_eq!(
        actual,
        json!({
            "schema": "forge-quorum-health-v1",
            "state": status["state"],
            "revision": status["revision"],
            "generation": 1,
            "acks": 2,
            "repairs": 0,
            "groups": [group(&actual["groups"][0], 0, fixture.groups[0], BUCKETS, ["ok"; 3])],
            "destination": target.map(|statuses| {
                group(&actual["destination"], 1, fixture.groups[1], BUCKETS / 2, statuses)
            }),
        })
    );
    assert_eq!(
        &fixture.status(),
        status,
        "health must leave the catalog unchanged"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_health_reports_active_and_prepared_pins_in_order() {
    let mut fixture = Fixture::start().await;
    let before = fixture.prepare();
    assert!(before["revision"].as_i64().unwrap() > 1);
    expect_health(&fixture, &before, Some(["ok"; 3]), 0).await;

    // Swap one pending volume at its enrolled address. A reachable owner
    // answering on the expected port is insufficient without the right pin.
    let slot = 1;
    let port = fixture.groups[1][slot];
    let original = pin(fixture.owners[3 + slot].as_ref().unwrap()).await;
    fixture.stop_target(slot);
    let dir = fixture.root.store("health-wrong-target").unwrap();
    let wrong = fixture
        .root
        .start(fixture.root.owner(&dir, port), START)
        .unwrap();
    assert_ne!(pin(&wrong).await, original);
    fixture.owners[3 + slot] = Some(wrong);
    expect_health(
        &fixture,
        &before,
        Some(["ok", "identity_mismatch", "ok"]),
        1,
    )
    .await;

    fixture.assert_seed_on_opposite_router().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_health_discards_report_when_prepared_revision_changes_during_probe() {
    let mut fixture = Fixture::start().await;
    let prepared = fixture.prepare();
    let original = pin(fixture.owners[3].as_ref().unwrap()).await;
    fixture.stop_target(0);
    let path = fixture.root.path().join("rollback-owner-3");

    // Keep the old endpoint reserved while reopening the same owner on
    // another loopback port. Relay its genuine pinned capabilities.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, fixture.groups[1][0]))
        .await
        .expect("bind enrolled destination address for the probe gate");
    let mut command = fixture.root.owner(&path, 0);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let owner = fixture
        .root
        .start(command, START)
        .expect("strict owner reopen");
    assert_eq!(pin(&owner).await, original);
    let endpoint = TransportEndpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(CALL);
    fixture.owners[3] = Some(owner);

    let expected = format!("{:x}", sha2::digest::Output::<Sha256>::from(original));
    let (arrived, probing) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let gate = Arc::new(Mutex::new(Some((arrived, held))));
    let relay = service_fn(move |request: http::Request<Body>| {
        let armed = if request.uri().path() == CAPS {
            gate.lock().unwrap().take()
        } else {
            None
        };
        let endpoint = endpoint.clone();
        let expected = expected.clone();
        async move {
            if armed.is_some() {
                assert_eq!(
                    request.headers()[REPLICA].to_str().unwrap(),
                    expected.as_str()
                );
            }
            let response = endpoint
                .connect_lazy()
                .oneshot(request)
                .await
                .unwrap_or_else(|_| Status::unavailable("fixture relay unavailable").into_http());
            if let Some((arrived, held)) = armed {
                assert_eq!(
                    response.headers()[REPLICA].to_str().unwrap(),
                    expected.as_str()
                );
                let _ = arrived.send(());
                timeout(CALL, held)
                    .await
                    .expect("release probe deadline")
                    .expect("release pinned probe");
            }
            Ok::<_, Infallible>(response)
        }
    });
    fixture.tasks.spawn(async move {
        Server::builder()
            .serve_with_incoming(relay, TcpListenerStream::new(listener))
            .await
            .expect("serve owner probe gate");
    });

    // Abort the sampled candidate after the health command has sent a
    // pinned probe and before it can consume the owner's successful reply.
    let mut result = health(&fixture);
    tokio::select! {
        early = &mut result => panic!("health exited before the pinned probe arrived: {early:?}"),
        ready = timeout(START, probing) => ready.expect("probe arrival deadline").expect("pinned owner probed"),
    }
    let revision = prepared["revision"].as_i64().unwrap().to_string();
    let [a, b, c] = fixture.groups[1];
    let triple = format!("{a},{b},{c}");
    let abort = fixture.command("quorum-abort", &["1", "1", &triple, &revision]);
    assert!(abort.contains("state=active generation=1"), "{abort}");
    assert!(
        abort.trim_end().ends_with(&format!("aborted={revision}")),
        "{abort}"
    );
    release
        .send(())
        .expect("probe remains held through CONFIG revision change");

    let (exit, stdout) = result.await.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(stdout.is_empty(), "health exposed a stale report: {stdout}");
    assert!(
        exit.stderr.contains("revision") || exit.stderr.contains("changed"),
        "expected CONFIG epoch refusal: {exit:?}"
    );
    let active = fixture.status();
    assert_eq!(active["state"], "active");
    assert_eq!(active["aborts"], 1);
    assert_eq!(active["destination"], Value::Null);
    assert!(active["revision"].as_i64().unwrap() > prepared["revision"].as_i64().unwrap());
    expect_health(&fixture, &active, None, 0).await;
    fixture.shutdown().await;
}
