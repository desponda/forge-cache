//! Paired offline reclaim cost workloads using the real Linux service CLI.
#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "reclaim-replay/driver.rs"]
mod driver;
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
#[path = "../tests/telemetry/http.rs"]
#[allow(dead_code)]
mod http;
#[cfg(target_os = "linux")]
#[path = "ram-load/local.rs"]
#[allow(dead_code)]
mod local;
#[cfg(target_os = "linux")]
#[path = "forge-verify/process.rs"]
#[allow(dead_code, unsafe_code)]
mod process;
#[cfg(target_os = "linux")]
#[path = "forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[cfg(target_os = "linux")]
#[path = "../tests/support/mod.rs"]
#[allow(dead_code)]
mod support;

#[cfg(target_os = "linux")]
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    match driver::run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("reclaim-replay: {error}");
            std::process::ExitCode::FAILURE
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        eprintln!("reclaim-replay requires Linux");
        std::process::ExitCode::FAILURE
    }
}
