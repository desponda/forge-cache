#[cfg(target_os = "linux")]
#[path = "replica-reads/driver.rs"]
mod linux;
#[cfg(target_os = "linux")]
pub(crate) use linux::wire::build::bazel::remote::execution::v2 as api;
#[cfg(target_os = "linux")]
pub(crate) use linux::{Result, codec};

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    linux::main()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("replica-reads requires Linux");
    std::process::ExitCode::FAILURE
}
