//! Validate writer_wait v1 and paired v2 NDJSON on stdin and emit summaries.
//! Matches `scripts/writer-wait.mjs` without starting the workload.
#![forbid(unsafe_code)]

use serde_json::{Value, json};
use std::{
    env,
    io::{self, BufRead, Read, Write},
    process::ExitCode,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MAX_LINE: usize = 16 << 10;
const MAX_SAFE: u64 = (1 << 53) - 1;
const CYCLES: usize = 128;
const ORDER: [[usize; 3]; 6] = [
    [0, 1, 4],
    [1, 4, 0],
    [4, 0, 1],
    [4, 1, 0],
    [1, 0, 4],
    [0, 4, 1],
];
const MAX_TRIALS: usize = ORDER.len() * 3 * 2;

fn locks(version: u64) -> &'static [Option<&'static str>] {
    if version == 2 {
        &[Some("std"), Some("tokio")]
    } else {
        &[None]
    }
}

fn require(valid: bool, message: &'static str) -> Result<()> {
    if valid { Ok(()) } else { Err(message.into()) }
}

fn count(value: &Value) -> Result<u64> {
    let n = value.as_u64().or_else(|| {
        // Like Number.isSafeInteger, accept integral exponent-form numbers.
        value.as_f64().and_then(|n| {
            (n >= 0.0 && n <= MAX_SAFE as f64 && n.fract() == 0.0).then_some(n as u64)
        })
    });
    n.filter(|&n| n <= MAX_SAFE)
        .ok_or_else(|| "expected a nonnegative safe integer".into())
}

fn checked_count(n: u128) -> Result<u64> {
    require(
        n <= u128::from(MAX_SAFE),
        "aggregate count exceeds the safe integer limit",
    )?;
    Ok(n as u64)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity {
    version: u64,
    pause_us: u64,
}

impl Identity {
    fn parse(row: &Value) -> Result<Self> {
        let version = count(&row["version"])?;
        let pause_us = count(&row["pause_us"])?;
        require(matches!(version, 1 | 2), "unsupported writer wait version")?;
        require(matches!(pause_us, 0 | 1000), "invalid writer pause")?;
        Ok(Self { version, pause_us })
    }
}

struct Trial {
    round: usize,
    readers: usize,
    lock: Option<&'static str>,
    wait: [u64; 4],
    hold: [u64; 4],
    elapsed: u64,
    snapshots: u64,
    generations: Vec<u64>,
    timeout: bool,
    insufficient: bool,
}

fn timing(row: &Value) -> Result<([u64; 4], u128)> {
    let samples = row["samples"].as_array().ok_or("missing timing samples")?;
    require(samples.len() == CYCLES, "expected 128 timing samples")?;
    let mut sorted = [0; CYCLES];
    for (dst, sample) in sorted.iter_mut().zip(samples) {
        *dst = count(sample)?;
    }
    sorted.sort_unstable();
    let reported = [
        count(&row["p50"])?,
        count(&row["p95"])?,
        count(&row["p99"])?,
        count(&row["max"])?,
    ];
    require(
        reported == [sorted[63], sorted[121], sorted[126], sorted[127]],
        "reported timing percentiles disagree with raw samples",
    )?;
    Ok((reported, sorted.into_iter().map(u128::from).sum()))
}

impl Trial {
    fn parse(row: &Value, identity: Identity, index: usize) -> Result<Self> {
        let locks = locks(identity.version);
        let trial = index / locks.len();
        let round = trial / 3;
        let readers = ORDER.get(round).ok_or("too many trials")?[trial % 3];
        let position = (index % locks.len() + round % 2) % locks.len();
        let lock = locks[position];
        let matching_lock = match lock {
            Some(expected) => row["lock"].as_str() == Some(expected),
            None => row.get("lock").is_none(),
        };
        require(matching_lock, "wrong lock for this round and trial")?;
        require(
            count(&row["round"])? == (round + 1) as u64
                && count(&row["readers"])? == readers as u64,
            "wrong round or reader width",
        )?;
        require(
            count(&row["cycles"])? == CYCLES as u64 && count(&row["bytes"])? == 262144,
            "wrong writer cycles or object size",
        )?;
        require(
            row["verified_reopen"].as_bool() == Some(true),
            "reopen was not verified",
        )?;
        let timeout = row["timeout"].as_bool().ok_or("missing boolean timeout")?;
        let elapsed = count(&row["elapsed_ns"])?;
        let (wait, wait_total) = timing(&row["wait_ns"])?;
        let (hold, hold_total) = timing(&row["hold_ns"])?;
        require(
            wait_total + hold_total <= u128::from(elapsed),
            "lock intervals exceed elapsed time",
        )?;

        let reads = row["reads"]
            .as_array()
            .ok_or("missing per-reader samples")?;
        require(
            reads.len() == readers,
            "reader sample count differs from reader width",
        )?;
        let mut snapshots = 0u128;
        let mut generations = Vec::with_capacity(readers);
        let (mut zero, mut old_present, mut new_present) = (false, false, false);
        for row in reads {
            let old = count(&row["old"])?;
            let new = count(&row["new"])?;
            let survivor = count(&row["survivor"])?;
            let distinct = count(&row["generations"])?;
            require(
                old + new == survivor,
                "reader counts do not match survivor snapshots",
            )?;
            // Interior generations 1 through 127 contain 63 even and 64 odd positions.
            require(
                (u64::from(old > 0) + u64::from(new > 0)..=old.min(63) + new.min(64))
                    .contains(&distinct),
                "distinct generations contradict the observed reader snapshots",
            )?;
            zero |= survivor == 0;
            old_present |= old > 0;
            new_present |= new > 0;
            generations.push(distinct);
            snapshots += u128::from(survivor);
        }
        let insufficient = readers != 0 && (zero || !old_present || !new_present);
        require(
            row["insufficient"].as_bool() == Some(insufficient),
            "incorrect insufficient-coverage verdict",
        )?;
        Ok(Self {
            round: round + 1,
            readers,
            lock,
            wait,
            hold,
            elapsed,
            snapshots: checked_count(snapshots)?,
            generations,
            timeout,
            insufficient,
        })
    }

    fn usable(&self) -> bool {
        !self.timeout && !self.insufficient
    }
}

fn range(values: impl Iterator<Item = u64>) -> Value {
    let mut values: Vec<_> = values.collect();
    values.sort_unstable();
    let Some(&min) = values.first() else {
        return Value::Null;
    };
    let mid = values.len() / 2;
    let median = if values.len() % 2 == 1 {
        json!(values[mid])
    } else {
        let median = (values[mid - 1] as f64 + values[mid] as f64) / 2.0;
        if median.fract() == 0.0 {
            json!(median as u64)
        } else {
            json!(median)
        }
    };
    json!({"min": min, "median": median, "max": values.last()})
}

fn summary_row(
    identity: Identity,
    readers: usize,
    lock: Option<&str>,
    trials: &[Trial],
) -> Result<Value> {
    let matching = || {
        trials
            .iter()
            .filter(|trial| trial.readers == readers && trial.lock == lock)
    };
    let usable = || matching().filter(|trial| trial.usable());
    let timings = |get: fn(&Trial) -> [u64; 4]| -> Value {
        let stat = |index| range(usable().map(|trial| get(trial)[index]));
        json!({"p50": stat(0), "p95": stat(1), "p99": stat(2), "max": stat(3)})
    };
    let mut row = json!({
        "version": identity.version,
        "pause_us": identity.pause_us,
        "readers": readers,
        "usable": usable().count(),
        "insufficient_rounds": matching().filter(|trial| trial.insufficient).map(|trial| trial.round).collect::<Vec<_>>(),
        "timeout_rounds": matching().filter(|trial| trial.timeout).map(|trial| trial.round).collect::<Vec<_>>(),
        "reader_generations": range(matching().flat_map(|trial| trial.generations.iter().copied())),
        "all_elapsed_ns": range(matching().map(|trial| trial.elapsed)),
        "total_snapshots": checked_count(matching().map(|trial| u128::from(trial.snapshots)).sum())?,
        "zero_snapshot_trials": matching().filter(|trial| trial.snapshots == 0).count(),
        "snapshots": range(usable().map(|trial| trial.snapshots)),
        "elapsed_ns": range(usable().map(|trial| trial.elapsed)),
        "wait_ns": timings(|trial| trial.wait),
        "hold_ns": timings(|trial| trial.hold),
    });
    if let Some(lock) = lock {
        row["lock"] = json!(lock);
    }
    Ok(row)
}

fn summarize(mut input: impl BufRead) -> Result<(Vec<Value>, bool)> {
    let mut trials = Vec::with_capacity(MAX_TRIALS);
    let mut line = Vec::with_capacity(MAX_LINE + 1);
    let mut identity = None;
    loop {
        line.clear();
        if input
            .by_ref()
            .take((MAX_LINE + 1) as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            break;
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        }
        require(line.len() <= MAX_LINE, "trial exceeds 16 KiB")?;
        require(trials.len() < MAX_TRIALS, "too many trials")?;
        let number = trials.len() + 1;
        let trial = (|| -> Result<Trial> {
            let row = serde_json::from_slice(&line)?;
            let current = Identity::parse(&row)?;
            require(
                *identity.get_or_insert(current) == current,
                "writer version or pause changed between trials",
            )?;
            Trial::parse(&row, current, trials.len())
        })()
        .map_err(|error| format!("trial {number}: {error}"))?;
        trials.push(trial);
    }
    let identity = identity.ok_or("expected at least one round")?;
    let locks = locks(identity.version);
    require(
        trials.len().is_multiple_of(3 * locks.len()),
        "expected complete rounds",
    )?;
    let mut summary = Vec::with_capacity(3 * locks.len());
    for readers in ORDER[0] {
        for &lock in locks {
            summary.push(summary_row(identity, readers, lock, &trials)?);
        }
    }
    Ok((summary, trials.iter().any(|trial| trial.timeout)))
}

fn run() -> Result<bool> {
    require(
        env::args_os().nth(1).is_none(),
        "usage: writer-wait-replay < writer.jsonl",
    )?;
    let (summary, timed_out) = summarize(io::stdin().lock())?;
    let mut stdout = io::stdout().lock();
    for row in summary {
        serde_json::to_writer(&mut stdout, &row)?;
        writeln!(stdout)?;
    }
    stdout.flush()?;
    Ok(timed_out)
}

fn main() -> ExitCode {
    match run() {
        Ok(false) => ExitCode::SUCCESS,
        Ok(true) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("writer-wait-replay: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[path = "writer-wait-replay/tests.rs"]
mod tests;
