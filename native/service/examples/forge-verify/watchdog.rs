//! Linux supervisor for disposable binary-driven verification workers.
#![forbid(unsafe_code)]

use super::{native_cli, operator, support::TestRoot};
use rustix::{
    io::Errno,
    process::{Pid, Signal, WaitId, WaitIdOptions, getpgrp, getpid, kill_process_group, waitid},
};
use std::{
    env,
    ffi::OsString,
    fs, io,
    os::unix::process::CommandExt,
    path::PathBuf,
    process::{Command, ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{sleep, timeout},
};

pub(super) const FIXTURE_TIMEOUT: Duration = Duration::from_secs(180);
const POLL: Duration = Duration::from_millis(10);
const REAP_TIMEOUT: Duration = Duration::from_secs(2);

fn binary_arg(command: &str, args: impl Iterator<Item = OsString>) -> Result<PathBuf, String> {
    let args: Vec<_> = args.take(2).collect();
    let [binary] = args.as_slice() else {
        return Err(format!("usage: forge-verify {command} FORGE_SERVICE"));
    };
    let binary =
        fs::canonicalize(binary).map_err(|error| format!("open service binary: {error}"))?;
    if !binary.is_file() {
        return Err("expected a regular service executable".into());
    }
    Ok(binary)
}

pub(super) fn run(command: &str, args: impl Iterator<Item = OsString>) -> Result<(), String> {
    let binary = binary_arg(command, args)?;
    let scratch =
        TestRoot::new().map_err(|error| format!("create operator scratch root: {error}"))?;
    let verifier = env::current_exe().map_err(|error| format!("locate verifier: {error}"))?;
    let status = supervise(
        Command::new(verifier)
            .env_clear()
            .env("TMPDIR", scratch.path())
            .arg("--operator-worker")
            .arg(command)
            .arg(binary),
        FIXTURE_TIMEOUT,
    )
    .map_err(|error| format!("{command}: {error}"))?;
    if !status.success() {
        return Err(format!("{command} worker failed ({status})"));
    }
    Ok(())
}

pub(super) fn run_worker(mut args: impl Iterator<Item = OsString>) -> Result<(), String> {
    if getpid() != getpgrp() {
        return Err("an operator worker requires its own supervised process group".into());
    }
    let command = args
        .next()
        .and_then(|name| name.into_string().ok())
        .ok_or("missing operator worker command")?;
    let binary = binary_arg(&command, args)?;
    if command == "native-cli" {
        native_cli::run_worker(&binary)
    } else {
        operator::run(&command, binary).map_err(|error| error.to_string())
    }
}

fn child_exited(pid: Pid) -> io::Result<bool> {
    loop {
        match waitid(
            WaitId::Pid(pid),
            WaitIdOptions::NOHANG | WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        ) {
            Ok(status) => return Ok(status.is_some()),
            Err(Errno::INTR) => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn supervise(command: &mut Command, budget: Duration) -> io::Result<ExitStatus> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            // Install these subscriptions only in the one-shot operator
            // supervisor, before any worker or descendant can start.
            let mut interrupt = signal(SignalKind::interrupt())?;
            let mut terminate = signal(SignalKind::terminate())?;
            let mut child = command.stdin(Stdio::null()).process_group(0).spawn()?;
            let pid = Pid::from_child(&child);
            let outcome = tokio::select! {
                biased;
                _ = interrupt.recv() => Err(io::Error::new(io::ErrorKind::Interrupted, "interrupted by SIGINT")),
                _ = terminate.recv() => Err(io::Error::new(io::ErrorKind::Interrupted, "interrupted by SIGTERM")),
                _ = sleep(budget) => Err(io::Error::new(io::ErrorKind::TimedOut, "operator fixture deadline exceeded")),
                result = async {
                    while !child_exited(pid)? {
                        sleep(POLL).await;
                    }
                    Ok(())
                } => result,
            };

            // Recheck ownership before signaling. waitid(WNOWAIT) never
            // reaps the leader, so its numeric PID cannot be reused here.
            child_exited(pid)?;
            match kill_process_group(pid, Signal::KILL) {
                Ok(()) | Err(Errno::SRCH) => {}
                Err(error) => return Err(error.into()),
            }
            let status = timeout(REAP_TIMEOUT, async {
                loop {
                    if let Some(status) = child.try_wait()? {
                        return Ok::<_, io::Error>(status);
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "operator worker did not exit after SIGKILL"))??;
            outcome?;
            Ok(status)
        })
}

#[cfg(test)]
#[path = "watchdog_tests.rs"]
mod tests;
