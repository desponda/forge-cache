//! Run the maximum-size live handoff apart from other edge workloads.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[path = "disposable_edges/edge_process.rs"]
mod edge_process;
#[allow(dead_code)]
#[path = "disposable_edges/large_fixture.rs"]
mod large_fixture;
#[path = "disposable_edges/large_handoff.rs"]
mod large_handoff;
#[allow(dead_code)]
#[path = "disposable_edges/large_streams.rs"]
mod large_streams;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "support/restart_ports.rs"]
mod restart_ports;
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

use edge_process::*;
use std::{
    io::ErrorKind, os::unix::process::ExitStatusExt as _, path::Path, process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpStream, time::timeout};
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;
use wire_client::{Blob, Client, digest};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_large_handoff_at_128_mib_keeps_exact_closure_after_owner_loss() {
    timeout(
        Duration::from_secs(150),
        large_handoff::exercise(large_streams::LARGE_LIMIT, true),
    )
    .await
    .expect("bounded maximum-size large handoff fixture");
}
