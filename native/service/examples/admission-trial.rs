//! Paired Linux admission benchmark. Build this and the sibling rpc-replay
//! example in the same profile, then set TMPDIR to the trial filesystem.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "admission-trial/driver.rs"]
mod driver;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "ram-load/local.rs"]
mod local;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "growth-load/process.rs"]
mod process;

#[cfg(target_os = "linux")]
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    match driver::run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("admission-trial: {error}");
            std::process::ExitCode::FAILURE
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        eprintln!("admission-trial requires Linux");
        std::process::ExitCode::FAILURE
    }
}
