//! Distinct disposable ActionResults and retries share one durable CAS object.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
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

use serde_json::Value;
use std::{path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;
use wire_client::{Blob, Client, action_result, digest};

const WAIT: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);
const ACTIONS: usize = 12;
const PAYLOAD: usize = 8 << 10;

fn cli(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

fn run(command: &mut Command) -> Vec<u8> {
    process::run_with_limit(command, WAIT, 8192).expect("bounded disposable CLI")
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    let service = root.start(command, WAIT).expect("strict owner readiness");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn router(root: &TestRoot, authority: &Path) -> Service {
    let mut command = cli("disposable-router", authority);
    command.arg("0");
    root.start(command, WAIT).expect("router readiness")
}

async fn stop(mut service: Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(WAIT))
        .await
        .unwrap()
        .expect("drain and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn assert_capacity(authority: &Path, phase: &str, occupied: Option<usize>) {
    // The public diagnostic acquires the stopped authority and obtains a
    // complete, pinned response from each live owner.
    let report: Value = serde_json::from_slice(&run(&mut cli("disposable-capacity", authority)))
        .expect("one capacity report");
    assert_eq!(report["schema"], "forge-disposable-capacity-v1");
    assert_eq!(report["copies"], 1);
    assert_eq!(report["observed_owners"], 2, "{phase}: {report}");
    assert_eq!(report["complete"], true, "{phase}: {report}");
    let owners = report["owners"].as_array().expect("owner rows");
    assert_eq!(owners.len(), 2);
    for (slot, row) in owners.iter().enumerate() {
        assert_eq!(row["slot"], slot);
        assert_eq!(row["status"], "ok", "{phase}, slot {slot}: {row}");
        let count = usize::from(occupied == Some(slot)).to_string();
        let bytes = if occupied == Some(slot) { PAYLOAD } else { 0 }.to_string();
        let capacity = &row["capacity"];
        // The 8 KiB object occupies one CDC part. Committed bytes and
        // logical quota usage come from the owner ledger.
        for (actual, expected) in [
            (&capacity["objects"]["used"], count.as_str()),
            (&capacity["parts"]["used"], count.as_str()),
            (&capacity["committed_end_bytes"], bytes.as_str()),
            (&capacity["bytes"]["used"], bytes.as_str()),
            (&capacity["action_result_bytes"], "0"),
            (&capacity["reserved_tail_bytes"], "0"),
        ] {
            assert_eq!(actual, expected, "{phase}, slot {slot}: {row}");
        }
    }
}

async fn retry_publication(router: &Service, (key, result): &(api::Digest, api::ActionResult)) {
    let [a, b, c] = std::array::from_fn(|_| Client::new(router));
    // Independent connections submit an identical explicit retry. Require
    // each response instead of treating a busy result as deduplication.
    let replies = tokio::join!(
        a.update(key, result),
        b.update(key, result),
        c.update(key, result)
    );
    for reply in [replies.0, replies.1, replies.2] {
        assert_eq!(reply.expect("identical action retry"), *result);
    }
}

async fn check_actions(
    client: &Client,
    actions: &[(api::Digest, api::ActionResult); ACTIONS],
    absent: &api::Digest,
) {
    for (key, result) in actions {
        assert_eq!(client.action(key).await.expect("exact action hit"), *result);
    }
    assert_eq!(
        client.action(absent).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_outputs_occupy_one_disposable_cas_object_across_restart() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let dirs = ["owner-a", "owner-b"].map(|name| root.store(name).unwrap());
    for dir in &dirs {
        run(&mut cli("prepare-member", dir));
    }
    let owners = dirs.each_ref().map(|dir| owner(&root, dir, 0));
    let ports = owners
        .each_ref()
        .map(|service| service.ready.address.port());
    run(cli("disposable-init", &authority).args(ports.map(|port| port.to_string())));
    assert_capacity(&authority, "empty", None);

    let shared = Blob::new(&[0xa7; PAYLOAD]);
    let hash = digest(&shared.data).hash;
    let leading = [0, 2].map(|i| u8::from_str_radix(&hash[i..i + 2], 16).unwrap());
    let slot = usize::from(u16::from_le_bytes(leading)) % owners.len();

    let initial = router(&root, &authority);
    let client = Client::new(&initial);
    client.put(&[&shared]).await;
    drop(client);
    stop(initial).await;
    assert_capacity(
        &authority,
        "single upload before action publication",
        Some(slot),
    );

    let actions = std::array::from_fn(|i| {
        let key = digest(format!("shared output consumer {i}").as_bytes());
        let mut result = action_result(&[&shared], Some(&shared));
        result.output_files[0].path = format!("consumer-{i}.bin");
        (key, result)
    });
    let absent = digest(b"unpublished shared output consumer");
    let live = router(&root, &authority);
    let client = Client::new(&live);
    for (key, result) in &actions {
        assert_eq!(
            client.update(key, result).await.expect("publish action"),
            *result
        );
    }
    retry_publication(&live, &actions[0]).await;
    assert_eq!(
        client.upload(&shared).await.expect("ByteStream retry"),
        PAYLOAD as i64
    );
    check_actions(&client, &actions, &absent).await;
    drop(client);
    stop(live).await;
    assert_capacity(&authority, "after publications and retries", Some(slot));

    for service in owners {
        stop(service).await;
    }
    let owners = std::array::from_fn::<_, 2, _>(|i| owner(&root, &dirs[i], ports[i]));
    assert_capacity(
        &authority,
        "strict owner reopen before client writes",
        Some(slot),
    );

    // Independently check which original owner has the named digest.
    for (i, service) in owners.iter().enumerate() {
        let expected = if i == slot { Code::Ok } else { Code::NotFound };
        Client::new(service).read(&[&shared], &[expected]).await;
    }

    let reopened = router(&root, &authority);
    let client = Client::new(&reopened);
    check_actions(&client, &actions, &absent).await;
    client.stream(&shared, 0, 0, Code::Ok).await;
    client.put(&[&shared]).await;
    retry_publication(&reopened, &actions[ACTIONS - 1]).await;
    drop(client);
    stop(reopened).await;
    assert_capacity(
        &authority,
        "after cold hits and further retries",
        Some(slot),
    );
    for service in owners {
        stop(service).await;
    }
}
