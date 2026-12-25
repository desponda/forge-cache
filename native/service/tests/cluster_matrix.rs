#![cfg(target_os = "linux")]
//! Independent cross-owner ledger for the v1 two-/four-group outage matrix.

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod cli_process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[path = "cluster_matrix/case.rs"]
mod case;
#[path = "cluster_matrix/rpc.rs"]
mod rpc;

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use support::TestRoot;
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};
use tonic::{Code, Status};
use wire::build::bazel::remote::execution::v2 as api;

#[derive(Clone)]
struct Blob {
    group: usize,
    digest: api::Digest,
    data: Vec<u8>,
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

// The original 2/4-group assignment is determined by the first digest
// byte modulo width. This test never derives expected placement from Forge.
fn fixture(width: usize, group: usize, label: &str) -> Blob {
    for salt in 0..128 {
        let data = format!("forge-matrix-v1/{width}/{group}/{label}/{salt}").into_bytes();
        let digest = digest(&data);
        if usize::from(u8::from_str_radix(&digest.hash[..2], 16).unwrap()) % width == group {
            return Blob {
                group,
                digest,
                data,
            };
        }
    }
    panic!("fixture search budget exhausted");
}

fn mixed(items: &[Blob]) -> Vec<Blob> {
    std::iter::once(items.last().expect("nonempty mixed batch").clone())
        .chain(items.iter().cloned())
        .collect()
}

fn exact(result: rpc::Batch, codes: &[Code]) {
    assert_eq!(result.unwrap(), codes);
}

fn ok(result: rpc::Batch, count: usize) {
    assert_eq!(result.unwrap(), vec![Code::Ok; count]);
}

fn unavailable<T: std::fmt::Debug>(outcome: Result<T, Status>) -> Status {
    let status = outcome.unwrap_err();
    // A client-side wait limit does not establish a router refusal.
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    status
}

fn probe_missing(reply: rpc::Batch) -> bool {
    match reply {
        Ok(codes) => {
            assert!(
                codes
                    .iter()
                    .all(|code| matches!(code, Code::Ok | Code::NotFound))
            );
            codes.contains(&Code::NotFound)
        }
        Err(status) => {
            assert!(
                matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded),
                "{status}"
            );
            true
        }
    }
}

fn action_for(items: &[Blob], exit_code: i32) -> api::ActionResult {
    api::ActionResult {
        output_files: items
            .iter()
            .map(|item| api::OutputFile {
                path: format!("group-{}.o", item.group),
                digest: Some(item.digest.clone()),
                ..Default::default()
            })
            .collect(),
        stdout_digest: Some(items.last().unwrap().digest.clone()),
        exit_code,
        ..Default::default()
    }
}

async fn finish<T: 'static>(mut jobs: JoinSet<(usize, T)>) -> Vec<T> {
    let mut replies = Vec::new();
    let mut failure = None;
    while let Some(reply) = jobs.join_next().await {
        match reply {
            Ok(value) => replies.push(value),
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    if let Some(error) = failure {
        std::panic::resume_unwind(error.into_panic());
    }
    replies.sort_unstable_by_key(|(index, _)| *index);
    replies.into_iter().map(|(_, result)| result).collect()
}

fn matrix(width: usize) {
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut summary = json!({"workload": "forge-matrix-v1", "groups": width,
        "ownersPerGroup": 3, "cases": []});
    for acks in [3, 2] {
        let mut report = json!({"requiredAcks": acks});
        let mut fixture = case::Case::new(width, acks);
        let result = catch_unwind(AssertUnwindSafe(|| {
            runtime.block_on(async {
                let limit = rpc::deadline(fixture.until, Duration::MAX);
                use tokio::signal::unix::{SignalKind, signal};
                let mut interrupt =
                    signal(SignalKind::interrupt()).expect("install SIGINT handler");
                let mut terminate =
                    signal(SignalKind::terminate()).expect("install SIGTERM handler");
                tokio::select! {
                    result = timeout(limit, fixture.exercise(&mut report)) => {
                        result.expect("matrix case exceeded its time budget");
                    }
                    _ = interrupt.recv() => panic!("matrix interrupted by SIGINT"),
                    _ = terminate.recv() => panic!("matrix interrupted by SIGTERM"),
                }
            });
        }));
        let cleanup = runtime.block_on(fixture.cleanup());
        if let Err(ref failure) = result {
            let error = failure
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| failure.downcast_ref::<&str>().copied())
                .unwrap_or("matrix assertion panicked");
            report["error"] = json!(error);
        }
        if let Err(ref error) = cleanup {
            report["cleanupError"] = json!(error);
        }
        summary["cases"].as_array_mut().unwrap().push(report);
        if result.is_err() || cleanup.is_err() {
            println!("{summary}");
            cleanup.unwrap();
            resume_unwind(result.unwrap_err());
        }
    }
    println!("{summary}");
}

static MATRIX: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn four_group_matrix() {
    let _exclusive = MATRIX
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    matrix(4);
}

#[test]
fn two_group_matrix() {
    let _exclusive = MATRIX
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    matrix(2);
}
