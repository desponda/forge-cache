//! Offline chart, resource plan, and retained-volume checks.
#![forbid(unsafe_code)]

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
    io::{self, Read},
    path::Path,
    process::{Command, ExitCode, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const USAGE: &str = "usage: helm-check chart | storage CURRENT TARGET | resources MANIFEST [--cpu-target N] [--memory-target N] [--pvc-capacity N] [--disk-overhead N]";

fn bounded(pipe: impl Read, limit: u64) -> Result<String, String> {
    let mut text = String::new();
    pipe.take(limit + 1)
        .read_to_string(&mut text)
        .map_err(|e| e.to_string())?;
    if text.len() as u64 > limit {
        return Err("Helm output exceeded its byte limit".into());
    }
    Ok(text)
}

fn wait(child: &mut std::process::Child) -> io::Result<ExitStatus> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(30) {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        thread::sleep(Duration::from_millis(10));
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "Helm command deadline",
    ))
}

fn helm(prefix: &[&str], args: &[&str]) -> Result<(ExitStatus, String, String), String> {
    let chart = Path::new(env!("CARGO_MANIFEST_DIR")).join("../deploy/helm/forge-cache");
    let mut child = Command::new("helm")
        .env_clear()
        .env("PATH", env::var_os("PATH").unwrap_or_default())
        .env("HELM_NO_PLUGINS", "1")
        .args(prefix)
        .arg(chart)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("start Helm: {e}"))?;
    let stdout = child.stdout.take().expect("piped Helm stdout");
    let stderr = child.stderr.take().expect("piped Helm stderr");
    // Drain both pipes while the child runs. A stuck process must not
    // prevent the deadline from firing while a reader waits for EOF.
    thread::scope(|scope| {
        let out = scope.spawn(move || bounded(stdout, 1 << 20));
        let err = scope.spawn(move || bounded(stderr, 64 << 10));
        let status = wait(&mut child).map_err(|error| {
            let _ = child.kill();
            let _ = child.wait();
            error.to_string()
        })?;
        Ok((
            status,
            out.join().map_err(|_| "Helm stdout reader failed")??,
            err.join().map_err(|_| "Helm stderr reader failed")??,
        ))
    })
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
