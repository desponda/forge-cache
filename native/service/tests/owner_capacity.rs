#![cfg(target_os = "linux")]
//! Independent capacity and estimate checks through the native operator interfaces.

#[path = "owner_capacity/dashboard.rs"]
mod dashboard;
#[path = "owner_capacity/estimate.rs"]
mod estimate;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;
#[path = "owner_capacity/replacement.rs"]
mod replacement;
#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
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

use std::time::Duration;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(5);
