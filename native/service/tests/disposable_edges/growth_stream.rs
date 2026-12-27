//! Independent ByteStream placement and fallback across a live promotion.
use super::{Blob, Client, Code, START, TestRoot, command, digest, member_list, owner};
use super::{prepare, restart_ports, setup, stop, timeout};
use serde_json::Value;
use std::{fs, path::Path, process::Command, time::Duration};

const SIZE: usize = 96 << 10;
const OFFSET: usize = (64 << 10) - 13;
const RANGE: usize = 47;
const BUCKETS: u64 = 1 << 16;

fn blob(tag: u8, bucket: u16) -> Blob {
    let bytes: Vec<_> = (0..SIZE)
        .map(|index| (index * 31 + (index >> 8)) as u8 ^ tag)
        .collect();
    let hash = digest(&bytes).hash;
    let prefix = [0, 2].map(|index| u8::from_str_radix(&hash[index..index + 2], 16).unwrap());
    assert_eq!(u16::from_le_bytes(prefix), bucket);
    Blob::new(&bytes)
}

fn live_command(verb: &str, layout: &Path, state: &Path) -> Command {
    let mut child = command();
    child.arg(verb).arg(layout).arg(state);
    child
}

fn report(command: &mut Command) -> Value {
    let output = setup(command);
    assert_eq!(output.lines().count(), 1, "{output:?}");
    serde_json::from_str(&output).expect("one growth report")
}

fn absent_status(
    status: Result<super::wire::google::bytestream::QueryWriteStatusResponse, tonic::Status>,
) {
    assert_eq!(status.unwrap_err().code(), Code::NotFound);
}

async fn put(client: &Client, object: &Blob) {
    assert_eq!(
        client
            .upload(object)
            .await
            .expect("exact write acknowledgement"),
        object.data.len() as i64
    );
}

async fn partial(client: &Client, object: &Blob, code: Code) {
    client.stream(object, OFFSET, RANGE, code).await;
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("base.layout");
    let state = root.path().join("growth");
    let base_dir = root.store("base").unwrap();
    let candidate_dir = root.store("candidate").unwrap();
    let ac_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let ac_pins = ac_dirs.each_ref().map(|dir| prepare(dir));
    let base_pin = prepare(&base_dir);
    let candidate_pin = prepare(&candidate_dir);
    assert_ne!(base_pin, candidate_pin);

    // No action RPC is part of this exercise. Reserve both configured
    // action ports so none can accidentally alias another listener.
    let [base, candidate, action_a, action_b] = restart_ports::reserve().unwrap();
    let ac_ports = [&action_a, &action_b].map(|socket| socket.local_addr().unwrap().port());
    let base_port = restart_ports::release(base);
    let candidate_port = restart_ports::release(candidate);
    let base = owner(&root, &base_dir, base_port);
    let candidate = owner(&root, &candidate_dir, candidate_port);
    setup(
        command()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(format!("{base_port}={base_pin}"))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    let base_bytes = fs::read(&layout).unwrap();
    setup(&mut live_command("disposable-live-init", &layout, &state));
    let initial = report(&mut live_command("disposable-live-status", &layout, &state));
    assert_eq!(initial["phase"], "base");
    assert_eq!(initial["base_sha256"], digest(&base_bytes).hash);
    assert_eq!(initial["original_owners"], 1);
    assert!(initial["stage_sha256"].is_null());

    let edge = root
        .start(
            {
                let mut child = live_command("disposable-live-edge", &layout, &state);
                child.arg("0");
                child
            },
            START,
        )
        .expect("live disposable edge");
    let client = Client::new(&edge);
    let source = Client::new(&base);
    let target = Client::new(&candidate);

    // Golden buckets for the 1 -> 2 equal-weight append. An independent
    // sort of all 65,536 v1 ranks assigns 22373, 36010 and 4969 to
    // the newcomer, but keeps 49023 at the base. No service state
    // or routing code supplies the expected destinations.
    let prior = blob(2, 22373);
    let fresh = blob(3, 36010);
    let staged_only = blob(8, 4969);
    let misplaced = blob(4, 49023);

    put(&client, &prior).await;
    partial(&client, &prior, Code::Ok).await;
    client.complete(&prior).await;
    source.stream(&prior, 0, 0, Code::Ok).await;
    partial(&target, &prior, Code::NotFound).await;

    let prepared = report(
        live_command("disposable-live-prepare", &layout, &state)
            .arg(format!("{candidate_port}={candidate_pin}")),
    );
    assert_eq!(prepared["phase"], "prepared");
    assert_eq!(prepared["base_sha256"], initial["base_sha256"]);
    assert_eq!(prepared["original_owners"], 1);
    assert_eq!(prepared["target_owners"], 2);
    assert_eq!(prepared["total_buckets"], BUCKETS);
    assert_eq!(prepared["moved_buckets"], BUCKETS / 2);
    let stage = prepared["stage_sha256"]
        .as_str()
        .expect("stage fingerprint");
    assert_eq!(stage.len(), 64);
    assert!(
        stage
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    );

    partial(&client, &prior, Code::Ok).await;
    put(&client, &prior).await;
    partial(&target, &prior, Code::NotFound).await;
    put(&target, &staged_only).await;
    partial(&source, &staged_only, Code::NotFound).await;
    partial(&client, &staged_only, Code::Ok).await;
    put(&target, &misplaced).await;
    partial(&target, &misplaced, Code::Ok).await;
    partial(&client, &misplaced, Code::NotFound).await;
    absent_status(client.query(&misplaced).await);

    let active = report(live_command("disposable-live-activate", &layout, &state).arg(stage));
    let mut expected_active = prepared;
    expected_active["phase"] = Value::from("active");
    assert_eq!(active, expected_active);
    assert_eq!(
        report(&mut live_command("disposable-live-status", &layout, &state)),
        active
    );
    assert_eq!(fs::read(&layout).unwrap(), base_bytes);

    // The same edge and client stay up across promotion. Neither read
    // nor QueryWriteStatus may fabricate a copy at the primary.
    partial(&target, &prior, Code::NotFound).await;
    absent_status(target.query(&prior).await);
    partial(&client, &prior, Code::Ok).await;
    client.complete(&prior).await;
    partial(&target, &prior, Code::NotFound).await;
    partial(&client, &staged_only, Code::Ok).await;
    partial(&client, &misplaced, Code::NotFound).await;
    absent_status(client.query(&misplaced).await);
    absent_status(client.query(&fresh).await);

    put(&client, &fresh).await;
    partial(&client, &fresh, Code::Ok).await;
    client.complete(&fresh).await;
    partial(&source, &fresh, Code::NotFound).await;
    absent_status(source.query(&fresh).await);
    target.stream(&fresh, 0, 0, Code::Ok).await;
    target.complete(&fresh).await;

    drop((client, source, target));
    for service in [edge, base, candidate] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_bytestream_keeps_moved_fallback_and_writes_to_target() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("disposable ByteStream growth fixture deadline");
}
