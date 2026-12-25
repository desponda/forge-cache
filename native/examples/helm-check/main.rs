//! Offline chart, resource plan, and retained-volume checks.
#![forbid(unsafe_code)]

#[cfg(unix)]
#[path = "../tooling/capture.rs"]
mod capture;
mod cli;
mod guard;
mod manifest;
mod quantity;
mod rendered;
#[cfg(test)]
mod resource_tests;
mod resources;
mod scenarios;
mod storage;

use serde_json::Value;
use std::{
    env,
    process::{ExitCode, ExitStatus},
};

const USAGE: &str = "usage: helm-check chart | storage CURRENT TARGET | resources MANIFEST [--cpu-target N] [--memory-target N] [--pvc-capacity N] [--disk-overhead N]";

#[cfg(unix)]
fn helm(prefix: &[&str], args: &[&str]) -> Result<(ExitStatus, String, String), String> {
    use std::{path::Path, process::Command, time::Duration};
    let chart = Path::new(env!("CARGO_MANIFEST_DIR")).join("../deploy/helm/forge-cache");
    let mut command = Command::new("helm");
    command
        .env_clear()
        .env("PATH", env::var_os("PATH").unwrap_or_default())
        .env("HELM_NO_PLUGINS", "1")
        .args(prefix)
        .arg(chart)
        .args(args);
    let result = capture::capture(command, Duration::from_secs(30), [1 << 20, 64 << 10])
        .map_err(|e| format!("run Helm: {e}"))?;
    Ok((
        result.status,
        String::from_utf8(result.stdout).map_err(|e| format!("Helm stdout: {e}"))?,
        String::from_utf8(result.stderr).map_err(|e| format!("Helm stderr: {e}"))?,
    ))
}

#[cfg(not(unix))]
fn helm(_: &[&str], _: &[&str]) -> Result<(ExitStatus, String, String), String> {
    Err("chart checks require Helm and a Unix shell".into())
}

fn render(args: &[&str]) -> Result<Vec<Value>, String> {
    let (status, out, err) = helm(&["template", "ci"], args)?;
    if !status.success() {
        return Err(format!("helm template {args:?} failed ({status}): {err}"));
    }
    manifest::parse(&out, false)
}

fn rejection(args: &[&str]) -> Result<String, String> {
    let (status, _, err) = helm(&["template", "ci"], args)?;
    if status.code() != Some(1) || err.trim().is_empty() {
        return Err(format!(
            "expected a Helm diagnostic for {args:?}, got {status}"
        ));
    }
    Ok(err)
}

fn run() -> Result<bool, String> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [command] if command == "chart" => {
            let (status, out, err) = helm(&["lint", "--strict"], &["--kube-version", "1.27.0"])?;
            if !status.success() {
                return Err(format!("Helm lint failed ({status}): {out}{err}"));
            }
            rendered::verify()?;
            scenarios::verify()?;
            println!(
                "Checked rendered owners, retained volumes, startup guards and refused chart settings."
            );
            Ok(true)
        }
        [command] if command == "--help" || command == "-h" => {
            println!("{USAGE}");
            Ok(true)
        }
        [command, ..] if command == "storage" || command == "resources" => cli::run(&args),
        _ => Err(USAGE.into()),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("helm-check: {e}");
            ExitCode::FAILURE
        }
    }
}
