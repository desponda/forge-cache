//! Bounded loopback drill for the quorum service and a separate payload probe.
//! See quorum-drill/README.md for the executable contract.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "quorum-drill/drill.rs"]
mod drill;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    match drill::run(std::env::args_os().skip(1)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("quorum-drill: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("quorum-drill requires Linux for child listener verification");
    std::process::ExitCode::FAILURE
}
