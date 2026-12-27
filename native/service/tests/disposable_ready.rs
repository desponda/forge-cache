//! Check the capacity report and exit status before starting a disposable router.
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

use forge_service::store::{STORE_SEGMENT_FILE, Store};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::Code;
use wire_client::{Blob, Client};

const FORGE: &str = env!("CARGO_BIN_EXE_forge-service");
const WAIT: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const STRICT: &str = "--require-writable";
const CHUNK: usize = 256 << 10;
const PREFIX: usize = 9 * CHUNK;
const FILE_LIMIT: usize = PREFIX + CHUNK / 2;
const MAX_BYTES: u64 = 8 << 20;

fn cli(verb: &str) -> Command {
    let mut command = Command::new(FORGE);
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb);
    command
}

fn output(command: &mut Command) -> Output {
    process::output(command, WAIT, 8192).expect("bounded disposable CLI")
}

fn owner(root: &TestRoot, dir: &Path, port: u16, limited: bool) -> Service {
    let mut command = if limited {
        // Use the shell unit probe from cluster_pressure. Restrict only
        // this fixture child and check the exact byte limit before exec.
        let mut command = Command::new("/bin/sh");
        command.env_clear().args([
            "-ec",
            r#"
                ulimit -S -f 2
                while read -r a b c soft rest; do
                    if [ "$a $b $c" = "Max file size" ]; then
                        case "$soft" in 1024|2048) ;; *) exit 125 ;; esac
                        units=$((2 * $1 / soft))
                        [ "$((units * soft / 2))" -eq "$1" ]
                        ulimit -S -f "$units"
                        while read -r d e f actual rest; do
                            if [ "$d $e $f" = "Max file size" ]; then
                                [ "$actual" -eq "$1" ] || exit 125
                                trap '' XFSZ
                                shift
                                exec "$@"
                            fi
                        done </proc/self/limits
                        exit 125
                    fi
                done </proc/self/limits
                exit 125
            "#,
            "disposable-ready",
        ]);
        command
            .arg(FILE_LIMIT.to_string())
            .arg(FORGE)
            .arg(dir)
            .arg(port.to_string());
        command
    } else {
        root.owner(dir, port)
    };
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string());
    let owner = root.start(command, WAIT).expect("pinned owner ready");
    if port != 0 {
        assert_eq!(owner.ready.address.port(), port);
    }
    owner
}

fn report(output: Output, expect_success: bool) -> Value {
    assert!(output.status.code().is_some(), "{output:?}");
    assert_eq!(output.status.success(), expect_success, "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).expect("one capacity JSON report");
    assert_eq!(value["schema"], "forge-disposable-capacity-v1");
    assert_eq!(value["copies"], 1);
    assert_eq!(value["owners"].as_array().unwrap().len(), 2);
    assert_eq!(value["owners"][0]["slot"], 0);
    assert_eq!(value["owners"][1]["slot"], 1);
    value
}

fn stable_report(mut report: Value) -> Value {
    // Free space can change between independent filesystem observations.
    for owner in report["owners"].as_array_mut().unwrap() {
        if let Some(capacity) = owner["capacity"].as_object_mut() {
            for metric in [
                "payload_filesystem_available_bytes",
                "index_filesystem_available_bytes",
            ] {
                let value = capacity
                    .get_mut(metric)
                    .expect("filesystem observation field");
                assert!(
                    value.is_null() || value.as_str().is_some_and(|n| n.parse::<u64>().is_ok())
                );
                *value = Value::Null;
            }
        }
    }
    report
}

fn compare_modes(dir: &Path, writable: bool) -> Value {
    let plain = report(output(cli("disposable-capacity").arg(dir)), true);
    let strict = report(
        output(cli("disposable-capacity").arg(dir).arg(STRICT)),
        writable,
    );
    assert_eq!(stable_report(strict), stable_report(plain.clone()));
    plain
}

fn assert_writable(report: &Value) {
    assert_eq!(report["complete"], true);
    assert_eq!(report["observed_owners"], 2);
    for owner in report["owners"].as_array().unwrap() {
        assert_eq!(owner["status"], "ok");
        assert_eq!(owner["capacity"]["segment_writable"], true);
    }
}

fn bad_arguments(dir: &Path) {
    let dir = dir.to_str().unwrap();
    for args in [
        &[][..],
        &[STRICT],
        &[dir, "--require-writeable"],
        &[STRICT, dir],
        &[dir, STRICT, "extra"],
        &[dir, STRICT, STRICT],
    ] {
        let refused = output(cli("disposable-capacity").args(args));
        assert_eq!(refused.status.code(), Some(1), "{args:?}: {refused:?}");
        assert!(refused.stdout.is_empty(), "{args:?}: {refused:?}");
    }
}

// The child joins below are synchronous. Leave a runtime worker free to
// drain the client transport after dropping its last handle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_capacity_require_writable_distinguishes_ready_missing_and_fenced() {
    let root = TestRoot::new().unwrap();
    let action = root.store("authority").unwrap();
    let left = root.store("left").unwrap();
    let right = root.store("right").unwrap();
    for dir in [&left, &right] {
        let prepared = output(cli("prepare-member").arg(dir));
        assert!(prepared.status.success(), "{prepared:?}");
    }

    // Leave half a chunk before the child-only file limit. A new full
    // chunk must partially reach the segment and fail before index commit.
    let prefix: Vec<u8> = (1..=9)
        .flat_map(|tag| std::iter::repeat_n(tag, CHUNK))
        .collect();
    let canary = Blob::new(&prefix);
    let denied = Blob::new(&vec![23; CHUNK]);
    let mut store = Store::open(&right, MAX_BYTES, 64, 128).unwrap();
    store.put(Sha256::digest(&prefix).into(), &prefix).unwrap();
    drop(store);
    let segment = right.join(STORE_SEGMENT_FILE);
    assert_eq!(fs::metadata(&segment).unwrap().len(), PREFIX as u64);

    let mut left = owner(&root, &left, 0, false);
    let mut peer = owner(&root, &right, 0, false);
    let port = peer.ready.address.port();
    let initialized = output(
        cli("disposable-init")
            .arg(&action)
            .args([left.ready.address.port().to_string(), port.to_string()]),
    );
    assert!(initialized.status.success(), "{initialized:?}");
    assert_writable(&compare_modes(&action, true));
    bad_arguments(&action);

    assert!(peer.terminate(WAIT).unwrap().status.success());
    let missing = compare_modes(&action, false);
    assert_eq!(missing["complete"], false);
    assert_eq!(missing["observed_owners"], 1);
    assert_eq!(missing["owners"][0]["status"], "ok");
    assert!(matches!(
        missing["owners"][1]["status"].as_str(),
        Some("timeout" | "transport_error")
    ));
    assert_eq!(missing["owners"][1]["capacity"], Value::Null);
    assert_eq!(
        missing["totals"],
        json!({
            "indexed_chunk_bytes": null,
            "payload_allocated_bytes": null,
            "index_allocated_bytes": null
        })
    );

    peer = owner(&root, &right, port, true);
    assert_writable(&compare_modes(&action, true));
    let rpc = Client::new(&peer);
    let failure = rpc
        .upload(&denied)
        .await
        .expect_err("owner acknowledged a short append");
    assert_eq!(failure.code(), Code::Internal, "{failure}");
    assert_eq!(fs::metadata(&segment).unwrap().len(), FILE_LIMIT as u64);
    rpc.read(&[&canary, &denied], &[Code::Ok, Code::NotFound])
        .await;

    let fenced = compare_modes(&action, false);
    assert_eq!(fenced["complete"], true, "a fenced owner still answered");
    assert_eq!(fenced["observed_owners"], 2);
    assert_eq!(fenced["owners"][0]["status"], "ok");
    let row = &fenced["owners"][1];
    assert_eq!(row["status"], "write_fenced");
    assert_eq!(row["capacity"]["segment_writable"], false);
    assert_eq!(row["capacity"]["committed_end_bytes"], PREFIX.to_string());
    assert_eq!(fenced["totals"]["indexed_chunk_bytes"], PREFIX.to_string());

    drop(rpc);
    assert!(peer.terminate(WAIT).unwrap().status.success());
    assert!(left.terminate(WAIT).unwrap().status.success());
}
