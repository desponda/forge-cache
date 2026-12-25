//! Independent block replay for the retention_bench v1–v5 CLI.
#![deny(unsafe_code)]

// The shared supervisor uses a Unix process-group signal on failure.
#[allow(dead_code, unsafe_code)]
#[path = "forge-verify/process.rs"]
mod process;

#[path = "retention-model/model.rs"]
mod model;

use model::{Mode, Policy};
use serde_json::Value;
use std::{
    env,
    ffi::{OsStr, OsString},
    fs::{self, DirBuilder},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str =
    "usage: retention-model PATH_TO_RETENTION_BENCH [shared|tracked|joined|volatile]";
const CHILD_TIMEOUT: Duration = Duration::from_secs(60);
const CAPTURE_LIMIT: usize = 65_536;

struct Scratch(PathBuf);

impl Scratch {
    fn create() -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = env::temp_dir().canonicalize()?;
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        for _ in 0..128 {
            let serial = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("forge-retention-{}-{serial}", std::process::id()));
            match builder.create(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "cannot create a private retention directory",
        ))
    }

    fn remove(mut self) -> io::Result<()> {
        match fs::remove_dir_all(&self.0) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        self.0 = PathBuf::new();
        Ok(())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

fn parse(args: &[OsString]) -> Result<(&Path, Option<&OsStr>, Mode)> {
    let (path, flag) = match args {
        [path] => (path, None),
        [path, flag] => (path, Some(flag.as_os_str())),
        _ => return Err(USAGE.into()),
    };
    let mode = match flag {
        None => Mode::parse(None),
        Some(flag) => flag.to_str().and_then(|flag| Mode::parse(Some(flag))),
    }
    .ok_or(USAGE)?;
    if path.is_empty() {
        return Err(USAGE.into());
    }
    Ok((Path::new(path), flag, mode))
}

fn child_command(
    program: &Path,
    policy: Policy,
    directory: &Path,
    flag: Option<&OsStr>,
) -> Command {
    let mut command = Command::new(program);
    command.arg(policy.label()).arg(directory).args(flag);
    command
}

fn check_report(output: &[u8], expected: &Value) -> Result<Value> {
    let actual: Value = serde_json::from_slice(output)?;
    if actual != *expected {
        return Err(
            format!("retention report differs\nexpected {expected}\nreceived {actual}").into(),
        );
    }
    Ok(actual)
}

fn replay(program: &Path, flag: Option<&OsStr>, mode: Mode, policy: Policy) -> Result<Value> {
    let expected = model::report(mode, policy);
    let scratch = Scratch::create()?;
    let mut child = child_command(program, policy, &scratch.0, flag);
    // The child must complete its own reopen and verification before
    // a matching report can establish parity.
    let result = process::run_with_limit(&mut child, CHILD_TIMEOUT, CAPTURE_LIMIT)
        .map_err(Into::into)
        .and_then(|output| check_report(&output, &expected));
    let cleanup = scratch.remove();
    let report = result?;
    cleanup?;
    Ok(report)
}

fn run() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(3).collect();
    let (program, flag, mode) = parse(&args)?;
    // Resolve before spawning so a bare relative filename is never searched on PATH.
    let program = env::current_dir()?.join(program);
    let mut stdout = io::stdout().lock();
    for policy in [Policy::Fifo, Policy::SecondChance] {
        let report = replay(&program, flag, mode, policy)
            .map_err(|error| format!("retention v{} {}: {error}", mode as u8, policy.label()))?;
        writeln!(stdout, "{report}")?;
    }
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[path = "retention-model/tests.rs"]
mod tests;
