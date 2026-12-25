#[allow(dead_code)]
#[path = "../forge-verify/process.rs"]
mod cli_process;
#[allow(dead_code)]
#[path = "../ram-load/local.rs"]
mod local;
#[allow(dead_code, clippy::doc_lazy_continuation)]
pub(crate) mod wire {
    tonic::include_proto!("api");
}
pub(crate) mod codec {
    pub(crate) type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[path = "fallback.rs"]
mod fallback;
#[path = "fixture.rs"]
mod fixture;
#[path = "mirror.rs"]
mod mirror;
#[path = "ram.rs"]
mod ram;
#[path = "shake.rs"]
mod shake;
#[path = "stagger.rs"]
mod stagger;
#[path = "wire_client.rs"]
mod wire_client;

use serde_json::{Value, json};
use std::{
    env,
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::sleep,
};
use wire_client::{Blob, Client};

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

macro_rules! check {
    ($cond:expr, $($msg:tt)*) => {
        let passed: bool = $cond;
        if !passed {
            return Err(format!($($msg)*).into());
        }
    };
}
use check;

const USAGE: &str = "Usage: replica-reads stagger FORGE_SERVICE [WAVES (4–24)]
       replica-reads fallback FORGE_SERVICE [PAIRS (1–6)]
       replica-reads mirror FORGE_SERVICE
       replica-reads ram FORGE_SERVICE [PAIRS (1–8)]";

#[derive(Debug, PartialEq, Eq)]
enum Mode {
    Stagger(usize),
    Fallback(usize),
    Mirror,
    Ram(u8),
}

fn options(args: impl IntoIterator<Item = OsString>) -> Result<(Mode, PathBuf)> {
    let mut args = args.into_iter();
    let mode = args.next().ok_or(USAGE)?;
    let binary = args.next().ok_or(USAGE)?;
    let count = args.next();
    check!(args.next().is_none() && !binary.is_empty(), "{USAGE}");
    let count = count
        .as_deref()
        .map(|value| value.to_str().ok_or(USAGE))
        .transpose()?;
    let mode = match mode.to_str() {
        Some("mirror") if count.is_none() => Mode::Mirror,
        Some("ram") => {
            let [n @ b'1'..=b'8'] = count.unwrap_or("1").as_bytes() else {
                return Err(USAGE.into());
            };
            Mode::Ram(*n - b'0')
        }
        Some("stagger") => {
            let count = count.unwrap_or("8");
            check!(
                !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit()),
                "{USAGE}"
            );
            let n = count.parse().map_err(|_| USAGE)?;
            check!((4..=24).contains(&n), "{USAGE}");
            Mode::Stagger(n)
        }
        Some("fallback") => {
            let count = count.unwrap_or("4");
            check!(
                count.len() == 1 && matches!(count.as_bytes()[0], b'1'..=b'6'),
                "{USAGE}"
            );
            Mode::Fallback(usize::from(count.as_bytes()[0] - b'0'))
        }
        _ => return Err(USAGE.into()),
    };
    Ok((mode, binary.into()))
}

fn describe(workload: &str, binary: &Path) -> Value {
    let arch = match env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        "x86" => "ia32",
        arch => arch,
    };
    json!({
        "workload": workload, "binary": binary.file_name().unwrap_or_default().to_string_lossy(),
        "platform": env::consts::OS, "arch": arch, "driver": "rust",
        "driverVersion": env!("CARGO_PKG_VERSION")
    })
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn elapsed(start: Instant) -> f64 {
    millis(start.elapsed())
}

fn remaining(until: Instant) -> Result<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    check!(!left.is_zero(), "fixture time budget expired");
    Ok(left)
}

fn distribution(mut samples: Vec<u64>) -> [Option<u64>; 3] {
    samples.sort_unstable();
    [50usize, 95, 99].map(|p| {
        let rank = (samples.len() * p).div_ceil(100);
        rank.checked_sub(1).map(|index| samples[index])
    })
}

fn nanos(ms: f64) -> u64 {
    (ms * 1e6).round() as u64
}

async fn run_capped<T>(
    deadline: Instant,
    label: &str,
    task: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let budget = remaining(deadline)?;
    tokio::select! {
        biased;
        _ = interrupt.recv() => Err("Interrupted by SIGINT".into()),
        _ = terminate.recv() => Err("Interrupted by SIGTERM".into()),
        _ = sleep(budget) => Err(format!("{label} exceeded its time budget").into()),
        result = task => result,
    }
}

pub(crate) fn main() -> ExitCode {
    match run(env::args_os().skip(1)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let (mode, path) = options(args)?;
    let binary = fs::canonicalize(&path)?;
    check!(
        binary.is_file(),
        "expected a regular service executable: {}",
        binary.display()
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let (report, result) = match mode {
        Mode::Ram(pairs) => return runtime.block_on(ram::run(&binary, pairs)),
        Mode::Mirror => (runtime.block_on(mirror::run(&binary))?, Ok(())),
        Mode::Stagger(waves) => runtime.block_on(stagger::run(&binary, &path, waves)),
        Mode::Fallback(pairs) => runtime.block_on(fallback::run(&binary, &path, pairs)),
    };
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &report)?;
    writeln!(stdout)?;
    stdout.flush()?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<(Mode, PathBuf)> {
        options(args.iter().map(OsString::from))
    }

    #[test]
    fn validates_counts_and_preserves_defaults() {
        assert_eq!(parse(&["mirror", "service"]).unwrap().0, Mode::Mirror);
        assert_eq!(parse(&["ram", "service"]).unwrap().0, Mode::Ram(1));
        assert_eq!(parse(&["ram", "service", "8"]).unwrap().0, Mode::Ram(8));
        assert_eq!(parse(&["stagger", "service"]).unwrap().0, Mode::Stagger(8));
        assert_eq!(
            parse(&["stagger", "service", "024"]).unwrap().0,
            Mode::Stagger(24)
        );
        assert_eq!(
            parse(&["fallback", "service"]).unwrap().0,
            Mode::Fallback(4)
        );
        for args in [
            &["mirror", "service", "1"][..],
            &["ram", "service", "01"],
            &["ram", "service", "9"],
            &["ram", "service", "0"],
            &["stagger", "service", "3"][..],
            &["stagger", "service", "25"],
            &["stagger", "service", "+8"],
            &["fallback", "service", "01"],
            &["fallback", "service", "7"],
            &["fallback", "service", "4", "extra"],
            &["fallback", ""],
            &["stagger"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn nearest_rank_uses_ceiling_and_retains_empty_fields() {
        assert_eq!(distribution(vec![]), [None; 3]);
        assert_eq!(
            distribution((1..=20).rev().collect()),
            [Some(10), Some(19), Some(20)]
        );
        assert_eq!(distribution(vec![9000]), [Some(9000); 3]);
    }
}
