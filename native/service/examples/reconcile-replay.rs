//! Live reconcile cost replay with an independent replica ledger.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "reconcile-replay/driver.rs"]
mod driver;
#[cfg(target_os = "linux")]
#[path = "forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[cfg(target_os = "linux")]
#[path = "../tests/support/mod.rs"]
#[allow(dead_code)]
mod support;
#[cfg(target_os = "linux")]
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
#[cfg(target_os = "linux")]
mod codec {
    pub(crate) type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[cfg(target_os = "linux")]
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    match driver::run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("reconcile-replay: {error}");
            std::process::ExitCode::FAILURE
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        eprintln!("reconcile-replay requires Linux");
        std::process::ExitCode::FAILURE
    }
}
