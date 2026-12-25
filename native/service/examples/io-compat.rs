//! Cross-reopen two Linux owner executables against independently checked bytes.
//! Usage: io-compat BASELINE_FORGE_SERVICE CANDIDATE_FORGE_SERVICE
//! TMPDIR selects the filesystem for two disposable stores.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "../tests/support/mod.rs"]
#[allow(dead_code)]
mod support;

#[cfg(target_os = "linux")]
#[path = "forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;

#[cfg(target_os = "linux")]
#[path = "io-compat/probe.rs"]
mod probe;

#[cfg(target_os = "linux")]
mod codec {
    pub(crate) type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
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
    use std::process::ExitCode;
    use tokio::signal::unix::{SignalKind, signal};

    let outcome = async {
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            biased;
            _ = terminate.recv() => Err("compatibility check terminated".into()),
            interruption = tokio::signal::ctrl_c() => {
                interruption?;
                Err("compatibility check interrupted".into())
            }
            result = probe::run(std::env::args_os().skip(1).take(3).collect()) => result,
        }
    }
    .await;
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("io-compat: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("io-compat requires Linux");
    std::process::ExitCode::FAILURE
}
