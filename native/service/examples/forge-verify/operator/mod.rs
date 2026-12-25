//! Binary-driven startup and cluster diagnostic checks on disposable stores.
mod config;
mod health;
mod inventory_pins;
mod maintenance_fences;
#[cfg(test)]
pub(crate) use maintenance_fences::capture as capture_maintenance_contender;
pub(super) mod rpc;
mod shutdown;
mod space;

use super::{
    support::{self, Service, TestRoot},
    watchdog::FIXTURE_TIMEOUT,
};
use std::{
    ffi::OsStr,
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(super) fn run(subcommand: &str, binary: PathBuf) -> Result<()> {
    let fixture = Fixture {
        binary,
        root: TestRoot::new()?,
        deadline: Instant::now() + FIXTURE_TIMEOUT,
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
    deadline: Instant,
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
        let result = super::process::output_child_until(
            self.command().args(args).envs(env.iter().copied()),
            timeout,
            self.deadline,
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
