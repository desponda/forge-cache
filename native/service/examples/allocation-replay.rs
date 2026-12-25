//! Replay the owner-allocation-v1 paired workload against a Linux forge-service.
//! Usage: allocation-replay FORGE_SERVICE. TMPDIR selects the fixture filesystem.
#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "allocation-replay/replay.rs"]
mod replay;

#[cfg(target_os = "linux")]
#[path = "../tests/support/mod.rs"]
#[allow(dead_code)]
mod support;

#[cfg(target_os = "linux")]
#[path = "forge-verify/process.rs"]
#[allow(dead_code, unsafe_code)]
mod process;

#[cfg(target_os = "linux")]
#[path = "forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;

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
    use std::{io::Write, process::ExitCode};
    use tokio::signal::unix::{SignalKind, signal};

    let result = async {
        let args = std::env::args_os().skip(1).take(2).collect::<Vec<_>>();
        let [binary] = args.as_slice() else {
            return Err("usage: allocation-replay FORGE_SERVICE".into());
        };
        let binary = std::fs::canonicalize(binary)?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let corpus = replay::Corpus::new()?;
        for pinned in [false, true] {
            let rows = tokio::select! {
                biased;
                _ = interrupt.recv() => return Err("allocation trial interrupted".into()),
                _ = terminate.recv() => return Err("allocation trial terminated".into()),
                rows = replay::run(&binary, &corpus, pinned) => rows?,
            };
            // Write only after all fixture processes have stopped. A stalled
            // reader must never keep an owner or its inventory revision alive.
            let mut stdout = std::io::stdout().lock();
            for row in rows {
                writeln!(stdout, "{row}")?;
            }
            stdout.flush()?;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    }
    .await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("allocation-replay: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("allocation-replay requires Linux");
    std::process::ExitCode::FAILURE
}
