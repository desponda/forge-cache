//! Historical retention service workload and independent JSONL checker.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "retention-replay/driver.rs"]
mod driver;
#[path = "retention-replay/evidence.rs"]
mod evidence;

#[cfg(target_os = "linux")]
mod codec {
    pub(crate) type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use std::{
    env,
    ffi::OsString,
    io::{self, Write},
    process::ExitCode,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const USAGE: &str = "usage: retention-replay churn|pressure|mixed FORGE_SERVICE [TRIALS]\n       retention-replay churn-check|pressure-check|mixed-check < REPORTS.jsonl";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Churn,
    Pressure,
    Mixed,
}

impl Mode {
    fn rows(self) -> usize {
        if self == Self::Churn { 4 } else { 2 }
    }

    fn case(self, index: usize) -> Case {
        let position = index % self.rows();
        let reverse = (index / self.rows()) % 2 != 0;
        match self {
            Self::Churn => Case {
                readers: if position < 2 { 1 } else { 4 },
                second_chance: matches!(position, 1 | 2) ^ reverse,
                pressure: true,
            },
            Self::Pressure => Case {
                readers: 0,
                second_chance: false,
                pressure: (position == 0) ^ reverse,
            },
            Self::Mixed => Case {
                readers: if (position == 1) ^ reverse { 4 } else { 0 },
                second_chance: false,
                pressure: true,
            },
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    readers: usize,
    second_chance: bool,
    pressure: bool,
}

impl Case {
    fn policy(self) -> &'static str {
        if self.second_chance {
            "second-chance"
        } else {
            "fifo"
        }
    }

    fn pressure_label(self) -> &'static str {
        if self.pressure { "pressure" } else { "append" }
    }
}

fn trials(raw: &OsString) -> Result<usize> {
    let value = raw.to_str().ok_or(USAGE)?;
    let count = value.parse::<usize>()?;
    if !(1..=12).contains(&count) || value != count.to_string() {
        return Err(USAGE.into());
    }
    Ok(count)
}

fn run() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(4).collect();
    let command = args.first().and_then(|arg| arg.to_str()).ok_or(USAGE)?;
    let (name, check) = match command.strip_suffix("-check") {
        Some(name) => (name, true),
        None => (command, false),
    };
    let mode = match name {
        "churn" => Mode::Churn,
        "pressure" => Mode::Pressure,
        "mixed" => Mode::Mixed,
        _ => return Err(USAGE.into()),
    };
    let mut stdout = io::stdout().lock();
    if check {
        if args.len() != 1 {
            return Err(USAGE.into());
        }
        for summary in evidence::check(mode, io::stdin().lock())? {
            writeln!(stdout, "{summary}")?;
        }
        return Ok(());
    }
    let (binary, count) = match args.as_slice() {
        [_, binary] => (binary, 1),
        [_, binary, count] => (binary, trials(count)?),
        _ => return Err(USAGE.into()),
    };
    #[cfg(target_os = "linux")]
    {
        let binary = std::fs::canonicalize(binary)?;
        driver::run(mode, &binary, count, |record| {
            writeln!(stdout, "{record}")?;
            stdout.flush()?;
            Ok(())
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (binary, count);
        Err("retention workload requires Linux".into())
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("retention-replay: {error}");
            ExitCode::FAILURE
        }
    }
}
