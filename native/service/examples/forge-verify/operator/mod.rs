//! Binary-driven startup and cluster diagnostic checks on disposable stores.
mod config;
mod health;

use super::support::{self, TestRoot};
use std::{
    ffi::{OsStr, OsString},
    fs,
    path::PathBuf,
    process::Command,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(super) fn run(subcommand: &str, args: impl Iterator<Item = OsString>) -> Result<()> {
    let args: Vec<_> = args.take(2).collect();
    let [binary] = args.as_slice() else {
        return Err(format!("usage: forge-verify {subcommand} FORGE_SERVICE").into());
    };
    let binary = fs::canonicalize(binary)?;
    if !binary.is_file() {
        return Err("expected a regular service executable".into());
    }
    let fixture = Fixture {
        binary,
        root: TestRoot::new()?,
    };
    match subcommand {
        "native-config" => config::exercise(&fixture),
        "native-health" => health::exercise(&fixture),
        _ => Err(format!("unexpected operator fixture {subcommand}").into()),
    }
}

struct Fixture {
    binary: PathBuf,
    root: TestRoot,
}

impl Fixture {
    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command.env_clear().current_dir(self.root.path());
        command
    }

    fn capture(&self, args: &[&OsStr], env: &[(&str, &str)], timeout: Duration) -> Result<Output> {
        let result = super::process::output(
            self.command().args(args).envs(env.iter().copied()),
            timeout,
            32 * 1024,
        )
        .map_err(|error| format!("{args:?}: {error}"))?;
        Ok(Output {
            code: result.status.code(),
            stdout: String::from_utf8(result.stdout)?,
            stderr: String::from_utf8(result.stderr)?,
        })
    }
}

#[derive(Debug)]
struct Output {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Output {
    fn require_code(&self, expected: i32) -> Result<()> {
        if self.code != Some(expected) {
            return Err(format!("expected exit {expected}, got {self:?}").into());
        }
        Ok(())
    }
}
