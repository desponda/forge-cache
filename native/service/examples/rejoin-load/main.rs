//! Two-edge write and repair benchmark using only owned loopback processes.
#![forbid(unsafe_code)]

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("rejoin-load requires Linux"))
}

#[cfg(target_os = "linux")]
mod bench;

#[cfg(target_os = "linux")]
fn main() -> bench::Result<()> {
    bench::main()
}

#[cfg(target_os = "linux")]
pub use bench::Result;

#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[cfg(target_os = "linux")]
#[allow(clippy::doc_lazy_continuation)]
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}
