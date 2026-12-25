//! Binary-driven startup and cluster diagnostic checks on disposable stores.
mod config;
mod health;
mod inventory_pins;
mod maintenance_fences;
pub(super) mod rpc;
mod shutdown;
mod space;

use super::support::{self, Service, TestRoot};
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
        "native-shutdown" => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(shutdown::exercise(&fixture)),
        "native-maintenance-fences" => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(maintenance_fences::exercise(&fixture)),
        "native-inventory-pins" => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(inventory_pins::exercise(&fixture)),
        "native-space" => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(space::exercise(&fixture)),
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

    fn start(&self, command: Command) -> Result<Service> {
        let service = self.root.start(command, Duration::from_secs(10))?;
        if service.ready.inventory.is_some() {
            return Err("unexpected inventory listener".into());
        }
        Ok(service)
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

async fn stop(mut service: Service) -> Result<()> {
    let exit =
        tokio::task::spawn_blocking(move || service.terminate(Duration::from_secs(5))).await??;
    if !exit.status.success() {
        return Err(format!("service did not exit cleanly: {exit:?}").into());
    }
    Ok(())
}
