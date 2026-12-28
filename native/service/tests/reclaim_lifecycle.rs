#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Offline reclamation checked against independent placement and byte ledgers.

// The two shared process harnesses each own their temporary-directory guard.
#[allow(clippy::duplicate_mod)]
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[allow(dead_code)]
#[path = "support/growth_process.rs"]
mod growth_process;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[allow(dead_code)]
#[path = "../examples/forge-verify/operator/rpc.rs"]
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

#[path = "reclaim_lifecycle/batch.rs"]
mod batch;
#[path = "reclaim_lifecycle/fixture.rs"]
mod fixture;
#[cfg(debug_assertions)]
#[path = "reclaim_lifecycle/resume.rs"]
mod resume;
#[path = "reclaim_lifecycle/single.rs"]
mod single;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

// Match the original sequential script schedule. Each workload may hold
// several owner processes and a complete synthetic corpus in memory.
static LIFECYCLE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
