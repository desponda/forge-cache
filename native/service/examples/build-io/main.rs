//! Decode a completed disposable-owner trial. Emit nothing for a partial run.
use std::{
    env,
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

mod input;
#[cfg(test)]
mod overrun_tests;
mod parse;
#[cfg(test)]
mod parse_tests;
mod report;
#[cfg(test)]
mod report_tests;
#[cfg(test)]
mod span_tests;
#[cfg(test)]
mod tests;

const PHASES: [&str; 12] = [
    "warmup",
    "warm-hit",
    "published",
    "outage-hit",
    "during",
    "during-hit",
    "spare-warm",
    "spare-fresh",
    "spare-during",
    "cold-hit",
    "cold-during",
    "cold-large",
];

#[derive(Debug)]
struct Window {
    phase: &'static str,
    slot: u8,
    device: String,
    begin_ms: u64,
    end_ms: u64,
    before: [u64; 17],
    after: [u64; 17],
}

fn run() -> Result<(), String> {
    let mut args = env::args_os().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        return Err("usage: build-io CAPTURE".to_owned());
    };
    let windows = parse::parse(&input::read(Path::new(&path))?)?;
    let summary = report::report(&windows)?;
    let mut out = io::stdout().lock();
    writeln!(out, "{summary}")
        .and_then(|_| out.flush())
        .map_err(|e| e.to_string())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("build-io: {error}");
            ExitCode::FAILURE
        }
    }
}
