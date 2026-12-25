//! Versioned, bounded loopback replays of the two native growth fixtures.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[cfg(target_os = "linux")]
#[path = "growth-replay/replay.rs"]
mod replay;

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    replay::run().await
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("growth-replay requires Linux"))
}
