//! Striped catalog integration against three real local voters.
//! On Linux set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute
//! paths and use disposable TMPDIR. From the checkout root run:
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml
//!   --test quorum_striped -- --ignored --test-threads=1
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../src/frontend/cluster/catalog/wire.rs"]
mod etcd;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code)]
#[path = "live_growth/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)] // Existing bounded CLI subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod reference;
#[allow(dead_code)]
#[path = "../examples/forge-verify/operator/rpc.rs"]
mod rpc;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "quorum_large_loss/voters.rs"]
mod voters;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

#[path = "quorum_striped/debt.rs"]
mod debt;
#[path = "quorum_striped/growth.rs"]
mod growth;
#[path = "quorum_striped/profile_guard.rs"]
mod profile_guard;
#[path = "quorum_striped/queued.rs"]
mod queued;
#[path = "quorum_striped/receipts.rs"]
mod receipts;
#[path = "quorum_striped/turnover.rs"]
mod turnover;

use serde_json::Value;
use std::{process::Command, time::Duration};
use support::{Service, TestRoot};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(8);
const CAPTURE: usize = 16 << 10;
const MAX_CONFIG: usize = 4096;
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const DEBT: &[u8] = b"/forge/v1/debt";

// Cargo previously ran the real-voter cases in separate test binaries.
// Preserve one disposable topology at a time with the combined target.
static CASE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn service(verb: &str, acks: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", acks)
        .arg(verb);
    command
}

fn positive(value: &Value) -> i64 {
    value
        .as_i64()
        .filter(|&n| n > 0)
        .expect("positive MVCC field")
}

fn stop(mut service: Service) -> Result<()> {
    let exit = service.terminate(START)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}
