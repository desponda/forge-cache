//! Loopback counterparts to the admission client and frontend-burst driver.
#![forbid(unsafe_code)]

#[path = "rpc-replay/admit.rs"]
mod admit;
#[path = "rpc-replay/bursts.rs"]
mod bursts;
#[path = "rpc-replay/rpc.rs"]
mod rpc;
#[allow(dead_code)] // Shared Linux child supervision.
#[path = "../tests/support/mod.rs"]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use serde_json::Value;
use std::{io, time::Duration};
use tokio::signal::unix::{SignalKind, signal};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const USAGE: &str = "rpc-replay admit PORT SERVER_PID CLK_TCK 1,16|16,1|0|lanes=N\n       rpc-replay bursts FORGE_SERVICE";
// Keep the legacy string field while identifying the client that actually ran.
const CLIENT: &str = "rust/rpc-replay";

async fn run(args: &[std::ffi::OsString]) -> Result<Value> {
    match args {
        [mode, rest @ ..] if mode == "admit" => {
            let [port, pid, ticks, sequence] = rest else {
                return Err(USAGE.into());
            };
            let args = [port, pid, ticks, sequence].map(|arg| arg.to_str().ok_or(USAGE));
            let [port, pid, ticks, sequence] = args;
            admit::run(port?, pid?, ticks?, sequence?).await
        }
        [mode, binary] if mode == "bursts" => bursts::run(binary.as_ref()).await,
        _ => Err(USAGE.into()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).take(6).collect();
    if matches!(args.as_slice(), [arg] if arg == "--help") {
        println!("{USAGE}");
        return Ok(());
    }
    let mut terminate = signal(SignalKind::terminate())?;
    let report = tokio::select! {
        biased;
        status = tokio::signal::ctrl_c() => { status?; return Err("rpc-replay interrupted".into()); }
        _ = terminate.recv() => return Err("rpc-replay terminated".into()),
        result = tokio::time::timeout(Duration::from_secs(110), run(&args)) => {
            result.map_err(|_| "rpc-replay run deadline exceeded")??
        }
    };
    serde_json::to_writer(io::stdout().lock(), &report)?;
    println!();
    Ok(())
}
