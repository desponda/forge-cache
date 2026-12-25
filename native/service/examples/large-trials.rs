//! Offline audit of paired direct-owner guest reports.
#![forbid(unsafe_code)]

#[path = "large-trials/report.rs"]
mod report;

use report::{Counters, Trial};
use serde_json::{Value, json};
use std::{
    env,
    ffi::OsString,
    fs,
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str = "large-trials BASELINE CANDIDATE [BASELINE CANDIDATE ...] (1–5 pairs)";

fn read(path: &Path) -> Result<Trial> {
    if !fs::metadata(path)?.is_file() {
        return Err("expected a regular guest log".into());
    }
    report::parse(fs::File::open(path)?)
}

fn run(args: Vec<OsString>, mut output: impl Write) -> Result<()> {
    if args.len() == 1 && args[0] == "--help" {
        writeln!(output, "{USAGE}")?;
        return Ok(());
    }
    if !(2..=10).contains(&args.len()) || !args.len().is_multiple_of(2) {
        return Err(USAGE.into());
    }
    let mut trials = Vec::with_capacity(args.len());
    for arg in &args {
        let path = Path::new(arg);
        trials.push(read(path).map_err(|err| format!("{}: {err}", path.display()))?);
    }
    let pairs = compare(&trials)?;
    serde_json::to_writer_pretty(&mut output, &pairs)?;
    writeln!(output)?;
    Ok(())
}

fn compare(trials: &[Trial]) -> Result<Value> {
    let baseline = &trials[0];
    let candidate = &trials[1];
    if baseline.service() == candidate.service() {
        return Err("baseline and candidate service hashes are identical".into());
    }
    for (index, trial) in trials.iter().enumerate() {
        let expected = if index.is_multiple_of(2) {
            baseline
        } else {
            candidate
        };
        if trial.service() != expected.service() || !trial.matches_workload(baseline) {
            return Err(format!(
                "trial {} has unmatched workload, environment or service",
                index + 1
            )
            .into());
        }
        if trials[..index]
            .iter()
            .any(|prior| prior.repeats_measurements(trial))
        {
            return Err(format!(
                "trial {} repeats an earlier report's case measurements",
                index + 1
            )
            .into());
        }
    }

    let pairs = trials
        .as_chunks::<2>()
        .0
        .iter()
        .enumerate()
        .map(|(index, [base, new])| {
            if base.has_block_window() != new.has_block_window() {
                return Err(format!(
                    "pair {} requires a guest block-stat window on both arms or neither",
                    index + 1
                )
                .into());
            }
            let deltas: Vec<_> = base
                .cases
                .iter()
                .zip(&new.cases)
                .map(|(a, b)| {
                    let phases: Vec<_> = a
                        .phases
                        .iter()
                        .zip(&b.phases)
                        .map(|(a, b)| {
                            json!({
                                "phase": a.name,
                                "elapsed_ns": difference(a.elapsed, b.elapsed),
                                "proc_io_delta": a.io.zip(b.io).map(|(a,b)| io_delta(a,b)),
                            })
                        })
                        .collect();
                    json!({"case": a.raw["case"], "candidate_minus_baseline": phases})
                })
                .collect();
            Ok(json!({
                "pair": index + 1,
                "baseline": base.raw(),
                "candidate": new.raw(),
                "deltas": deltas,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"report": "large-trials-v1", "pairs": pairs}))
}

fn difference(base: u64, candidate: u64) -> i128 {
    i128::from(candidate) - i128::from(base)
}

fn io_delta(base: Counters, candidate: Counters) -> Value {
    report::IO
        .iter()
        .zip(base.into_iter().zip(candidate))
        .map(|(key, (a, b))| {
            // JSON Number without arbitrary precision supports u64 and i64.
            let value = if b >= a {
                json!(b - a)
            } else if let Ok(n) = i64::try_from(difference(a, b)) {
                json!(n)
            } else {
                json!(difference(a, b).to_string())
            };
            (key.to_string(), value)
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

fn main() -> ExitCode {
    match run(
        env::args_os().skip(1).take(11).collect(),
        io::stdout().lock(),
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("large-trials: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[path = "large-trials/tests.rs"]
mod tests;
