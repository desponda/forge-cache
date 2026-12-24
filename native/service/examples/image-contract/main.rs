mod contract;
mod docker;

use std::ffi::OsString;

fn main() {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    if let Err(error) = contract::run(&args) {
        eprintln!("service image check failed: {error}");
        std::process::exit(1);
    }
}
