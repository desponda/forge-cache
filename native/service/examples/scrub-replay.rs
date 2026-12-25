//! Rust replay of native-scrub-load-v2 on disposable loopback owners.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[cfg(target_os = "linux")]
#[path = "../tests/support/mod.rs"]
#[allow(dead_code)]
mod support;

#[cfg(target_os = "linux")]
#[path = "scrub-replay/driver.rs"]
mod driver;

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> driver::Result<()> {
    driver::run().await
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("scrub-replay requires Linux"))
}
