use serde_json::{Value, json};
use std::{
    env,
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const USAGE: &str = "Usage: rolling-replay rolling STRICT_BINARY ACKS_2_BINARY\n       rolling-replay rolling --strict-only STRICT_BINARY\n       rolling-replay repair FORGE_SERVICE [OUTAGE_MS (1000–6000)]";

macro_rules! check {
    ($condition:expr, $($message:tt)*) => {
        if !$condition {
            return Err(format!($($message)*).into());
        }
    };
}

#[path = "cluster.rs"]
mod cluster;
#[path = "repair.rs"]
mod repair;
#[path = "rolling.rs"]
mod rolling;
#[path = "wire.rs"]
mod wire;

#[derive(Debug, Eq, PartialEq)]
enum Command {
    Rolling(PathBuf, Option<PathBuf>),
    Repair(PathBuf, u64),
}

fn options(args: &[OsString]) -> Result<Command> {
    match args {
        [mode, flag, binary] if mode == "rolling" && flag == "--strict-only" => {
            Ok(Command::Rolling(binary.into(), None))
        }
        [mode, first, second] if mode == "rolling" => {
            Ok(Command::Rolling(first.into(), Some(second.into())))
        }
        [mode, binary] if mode == "repair" => Ok(Command::Repair(binary.into(), 4000)),
        [mode, binary, outage] if mode == "repair" => {
            let text = outage.to_str().ok_or(USAGE)?;
            check!(text.bytes().all(|byte| byte.is_ascii_digit()), "{USAGE}");
            let duration: u64 = text.parse().map_err(|_| USAGE)?;
            check!((1000..=6000).contains(&duration), "{USAGE}");
            Ok(Command::Repair(binary.into(), duration))
        }
        _ => Err(USAGE.into()),
    }
}

pub(super) fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    let command = options(&env::args_os().skip(1).collect::<Vec<_>>())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        match command {
            Command::Rolling(strict, second) => {
                trial(
                    &std::path::absolute(&strict)?,
                    Mode::Rolling(3),
                    &mut interrupt,
                    &mut terminate,
                )
                .await?;
                if let Some(second) = second {
                    trial(
                        &std::path::absolute(&second)?,
                        Mode::Rolling(2),
                        &mut interrupt,
                        &mut terminate,
                    )
                    .await?;
                }
            }
            Command::Repair(binary, outage_ms) => {
                trial(
                    &std::path::absolute(&binary)?,
                    Mode::Repair(outage_ms),
                    &mut interrupt,
                    &mut terminate,
                )
                .await?;
            }
        }
        Ok(())
    })
}

enum Mode {
    Rolling(u8),
    Repair(u64),
}

async fn trial(
    binary: &Path,
    mode: Mode,
    interrupt: &mut tokio::signal::unix::Signal,
    terminate: &mut tokio::signal::unix::Signal,
) -> Result<()> {
    let started = Instant::now();
    let (acks, budget, workload) = match mode {
        Mode::Rolling(acks) => (acks, rolling::RUN_MS, "forge-rolling-load-v1"),
        Mode::Repair(_) => (2, repair::RUN_MS, "forge-repair-load-v1"),
    };
    let until = started + Duration::from_millis(budget);
    let mut cluster = cluster::Cluster::new(binary, acks, until)?;
    let arch = match env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        arch => arch,
    };
    let mut report = json!({
        "workload": workload,
        "binary": binary.file_name().unwrap_or_default().to_string_lossy(),
        "requiredAcks": acks, "platform": "linux", "arch": arch,
        "node": null, "driver": "rust",
    });
    let mut evidence = match mode {
        Mode::Rolling(_) => Evidence::Rolling(rolling::Run::new(acks)),
        Mode::Repair(outage_ms) => Evidence::Repair(Box::new(repair::Run::new(outage_ms))),
    };
    let result = tokio::select! {
        biased;
        _ = interrupt.recv() => Err("interrupted by SIGINT".into()),
        _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
        result = timeout(until.saturating_duration_since(Instant::now()), evidence.exercise(&mut cluster, started)) =>
            result.unwrap_or_else(|_| Err("run exceeded its time budget".into())),
    };
    evidence.finish_traffic();
    if let Err(error) = &result {
        report["error"] = json!(error.to_string());
    }
    let cleanup = cluster.cleanup().await;
    if let Err(error) = &cleanup {
        report["cleanupError"] = json!(error.to_string());
    }
    evidence.report(&mut report, elapsed(started));
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &report)?;
    writeln!(stdout)?;
    stdout.flush()?;
    cleanup.and(result)
}

enum Evidence {
    Rolling(rolling::Run),
    Repair(Box<repair::Run>),
}

impl Evidence {
    async fn exercise(&mut self, cluster: &mut cluster::Cluster, started: Instant) -> Result<()> {
        match self {
            Self::Rolling(run) => run.exercise(cluster).await,
            Self::Repair(run) => run.exercise(cluster, started).await,
        }
    }

    fn finish_traffic(&mut self) {
        if let Self::Rolling(run) = self {
            run.finish_traffic();
        }
    }

    fn report(self, report: &mut Value, elapsed: f64) {
        match self {
            Self::Rolling(run) => run.report(report, elapsed),
            Self::Repair(run) => run.report(report, elapsed),
        }
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn elapsed(started: Instant) -> f64 {
    ms(started.elapsed())
}

fn remaining(until: Instant) -> Result<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    check!(!left.is_zero(), "run exceeded its time budget");
    Ok(left)
}

fn percentiles(mut times: Vec<f64>, with_max: bool) -> Value {
    times.sort_unstable_by(f64::total_cmp);
    let rank = |percent: usize| {
        (times.len() * percent)
            .div_ceil(100)
            .checked_sub(1)
            .map(|index| times[index])
    };
    let mut result = json!({
        "count": times.len(), "p50": rank(50), "p95": rank(95), "p99": rank(99),
    });
    if with_max {
        result["max"] = json!(times.last());
    }
    result
}

fn success_rate(count: usize, attempted: usize) -> Option<f64> {
    (attempted > 0).then_some(count as f64 / attempted as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_cli_modes_and_bounds() {
        let parse =
            |args: &[&str]| options(&args.iter().copied().map(OsString::from).collect::<Vec<_>>());
        assert_eq!(
            parse(&["rolling", "strict", "two"]).unwrap(),
            Command::Rolling("strict".into(), Some("two".into()))
        );
        assert_eq!(
            parse(&["rolling", "--strict-only", "strict"]).unwrap(),
            Command::Rolling("strict".into(), None)
        );
        assert_eq!(
            parse(&["repair", "service"]).unwrap(),
            Command::Repair("service".into(), 4000)
        );
        for (text, value) in [("1000", 1000), ("06000", 6000)] {
            assert_eq!(
                parse(&["repair", "service", text]).unwrap(),
                Command::Repair("service".into(), value)
            );
        }
        for text in ["999", "6001", "+1000", "1000.0", "1000x"] {
            assert!(parse(&["repair", "service", text]).is_err());
        }
        assert!(parse(&["rolling", "strict"]).is_err());
        assert!(parse(&["repair", "service", "1000", "extra"]).is_err());
    }

    #[test]
    fn nearest_rank_retains_nulls_and_short_sample_maxima() {
        let sample = percentiles((1..=40).rev().map(f64::from).collect(), true);
        assert_eq!(
            sample,
            json!({"count": 40, "p50": 20.0, "p95": 38.0, "p99": 40.0, "max": 40.0})
        );
        assert_eq!(
            percentiles(vec![], false),
            json!({"count": 0, "p50": null, "p95": null, "p99": null})
        );
        assert_eq!(success_rate(0, 0), None);
    }
}
