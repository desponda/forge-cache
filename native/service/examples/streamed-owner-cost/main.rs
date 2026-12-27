//! Direct owner ByteStream cost and strict reopen on a disposable Linux store.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod audit_fresh;
#[cfg(target_os = "linux")]
mod block;
#[cfg(target_os = "linux")]
mod contention;
#[cfg(target_os = "linux")]
mod duplicate;
#[cfg(target_os = "linux")]
mod fresh;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Reuse bounded process supervision and private trial directories.
#[path = "../ram-load/local.rs"]
mod local;
#[cfg(target_os = "linux")]
mod pause;
#[cfg(target_os = "linux")]
mod sample;
#[cfg(target_os = "linux")]
mod trial;
#[cfg(target_os = "linux")]
mod workload;
#[cfg(target_os = "linux")]
mod writeback;

#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[cfg(target_os = "linux")]
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

#[cfg(target_os = "linux")]
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match trial::run(std::env::args_os().skip(1)).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("streamed-owner-cost: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("streamed-owner-cost requires Linux");
    std::process::ExitCode::FAILURE
}
