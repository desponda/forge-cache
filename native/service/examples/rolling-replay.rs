#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "rolling-replay/driver.rs"]
mod driver;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    driver::main()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("rolling-replay requires Linux");
    std::process::ExitCode::FAILURE
}
