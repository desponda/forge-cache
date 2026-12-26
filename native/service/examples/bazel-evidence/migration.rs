//! Verify a canary project against separate trusted loopback cache endpoints.
mod cancellation;
mod journal;
mod proof;
#[cfg(test)]
mod tests;

use crate::{evidence, evidence::Result, process::Process, runner};
use cancellation::Cancellation;
use journal::Journal;
use serde_json::{Value, json};
use std::{
    env, fs,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

const MAX_OUTPUTS: usize = 8;
const BUILD_TIMEOUT: Duration = Duration::from_secs(120);
const INFO_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Previous,
    Seed,
    Warm,
    Rollback,
}

impl Phase {
    const ALL: [Self; 4] = [Self::Previous, Self::Seed, Self::Warm, Self::Rollback];

    fn name(self) -> &'static str {
        match self {
            Self::Previous => "previous",
            Self::Seed => "seed",
            Self::Warm => "warm",
            Self::Rollback => "rollback",
        }
    }

    fn flags(self, address: &str) -> [String; 3] {
        let (accept, upload) = if self == Self::Seed {
            ("--noremote_accept_cached", "--remote_upload_local_results")
        } else {
            ("--remote_accept_cached", "--noremote_upload_local_results")
        };
        [
            format!("--remote_cache={address}"),
            accept.into(),
            upload.into(),
        ]
    }
}

fn endpoint(raw: &str) -> Result<&str> {
    let port = raw
        .strip_prefix("grpc://127.0.0.1:")
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|&port| port != 0 && raw == format!("grpc://127.0.0.1:{port}"));
    port.map(|_| raw)
        .ok_or_else(|| "expected a trusted loopback endpoint grpc://127.0.0.1:PORT".into())
}

fn outputs(raw: &[String]) -> Result<Vec<PathBuf>> {
    if !(1..=MAX_OUTPUTS).contains(&raw.len()) {
        return Err(format!("select 1 to {MAX_OUTPUTS} files under bazel-bin"));
    }
    let mut paths = Vec::with_capacity(raw.len());
    for name in raw {
        let path = Path::new(name);
        let normalized: PathBuf = path.components().collect();
        if name.is_empty()
            || name.len() > 4096
            || path.as_os_str() != normalized.as_os_str()
            || !path
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
            || paths.iter().any(|old| old == path)
        {
            return Err("select distinct canonical relative output paths under bazel-bin".into());
        }
        paths.push(normalized);
    }
    Ok(paths)
}

struct Trial<'a> {
    root: &'a Path,
    workspace: PathBuf,
    bazel: PathBuf,
    target: &'a str,
    selected: Vec<PathBuf>,
}

pub(super) fn run(args: &[String]) -> Result<()> {
    let (evidence_path, args) = match args {
        [flag, path, rest @ ..] if flag == "--evidence" => (Some(Path::new(path)), rest),
        _ => (None, args),
    };
    let [
        bazel,
        workspace,
        previous,
        destination,
        target,
        selected @ ..,
    ] = args
    else {
        return Err("usage: bazel-evidence migrate [--evidence PATH] BAZEL WORKSPACE PREVIOUS_URL DESTINATION_URL TARGET OUTPUT [OUTPUT ...]".into());
    };
    let mut cancellation = Cancellation::new()?;
    let mut journal = Journal::open(evidence_path, selected.len())?;
    let result = run_trial(
        Path::new(bazel),
        Path::new(workspace),
        [previous, destination],
        target,
        selected,
        &mut journal,
        &mut cancellation,
    )
    .and_then(|report| cancellation.check().map(|()| report));
    let terminal = journal.terminal(result.is_ok());
    match (result, terminal) {
        (Ok(report), Ok(())) => {
            println!("{report}");
            Ok(())
        }
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(evidence)) => Err(format!("{error}; {evidence}")),
    }
}

fn run_trial(
    bazel: &Path,
    workspace: &Path,
    [previous, destination]: [&str; 2],
    target: &str,
    selected: &[String],
    journal: &mut Journal,
    cancellation: &mut Cancellation,
) -> Result<Value> {
    cancellation.check()?;
    let previous = endpoint(previous)?;
    let destination = endpoint(destination)?;
    if previous == destination {
        return Err("previous and destination cache endpoints must differ".into());
    }
    let selected = outputs(selected)?;
    if !target.starts_with("//")
        || target.len() > 1024
        || !target.contains(':')
        || target.chars().any(char::is_whitespace)
    {
        return Err("select one absolute Bazel target label, such as //package:target".into());
    }
    let workspace = evidence::canonicalize(workspace)?;
    if !["WORKSPACE", "WORKSPACE.bazel"]
        .iter()
        .any(|name| workspace.join(name).is_file())
    {
        return Err("expected a Bazel workspace root with a WORKSPACE file".into());
    }
    let bazel = runner::standalone_bazel(bazel)?;
    cancellation.check()?;
    with_scratch(&env::temp_dir(), |root| {
        Trial {
            root,
            workspace,
            bazel,
            target,
            selected,
        }
        .verify(previous, destination, journal, cancellation)
    })
}

fn with_scratch<T>(parent: &Path, run: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
    let scratch = runner::Scratch::new(parent)?;
    let result = run(scratch.path());
    let cleanup = scratch.remove();
    match (result, cleanup) {
        (Ok(report), Ok(())) => Ok(report),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }
}

fn verify_phases(
    previous: &str,
    destination: &str,
    journal: &mut Journal,
    mut build: impl FnMut(Phase, &str, &mut Journal) -> Result<proof::Observation>,
) -> Result<proof::Observation> {
    let mut baseline = None;
    for phase in Phase::ALL {
        let address = match phase {
            Phase::Previous | Phase::Rollback => previous,
            Phase::Seed | Phase::Warm => destination,
        };
        journal.phase_start(phase)?;
        let current = match build(phase, address, journal) {
            Ok(observation) => observation,
            Err(error) => {
                return Err(
                    match journal.phase_result(phase, Some("build_or_evidence"), None) {
                        Ok(()) => error,
                        Err(evidence) => format!("{error}; {evidence}"),
                    },
                );
            }
        };
        if baseline.as_ref().is_some_and(|prior| prior != &current) {
            journal.phase_result(phase, Some("compare"), Some(&current))?;
            return Err(format!(
                "{}: action identities or selected file bytes differ from the previous cache",
                phase.name()
            ));
        }
        journal.phase_result(phase, None, Some(&current))?;
        if baseline.is_none() {
            baseline = Some(current);
        }
    }
    baseline.ok_or_else(|| "expected baseline evidence".into())
}

impl Trial<'_> {
    fn verify(
        &self,
        previous: &str,
        destination: &str,
        journal: &mut Journal,
        cancellation: &mut Cancellation,
    ) -> Result<Value> {
        cancellation.check()?;
        for name in ["home", "tmp"] {
            fs::create_dir(self.root.join(name)).map_err(|e| format!("create {name}: {e}"))?;
        }
        runner::check_bazel_version_while(&self.bazel, self.root, || cancellation.check())?;
        let baseline = verify_phases(previous, destination, journal, |phase, address, journal| {
            self.build(phase, address, journal, cancellation)
        })?;
        cancellation.check()?;
        let actions = baseline.actions.len();
        let phases: Vec<_> = Phase::ALL
            .iter()
            .map(|phase| {
                json!({
                    "phase": phase.name(),
                    "remote_hits": if *phase == Phase::Seed { 0 } else { actions },
                    "local_executions": if *phase == Phase::Seed { actions } else { 0 },
                })
            })
            .collect();
        Ok(json!({
            "schema": "forge-bazel-migrate-v1",
            "phases": phases,
            "outputs": baseline.outputs.iter().map(|(_, file)| {
                json!({"size": file.bytes.to_string(), "sha256": file.sha256})
            }).collect::<Vec<_>>(),
        }))
    }

    fn command(&self, base: &Path) -> std::process::Command {
        let mut command = runner::command(&self.bazel, self.root);
        command
            .current_dir(&self.workspace)
            .args([
                "--ignore_all_rc_files",
                "--batch",
                "--host_jvm_args=-Xmx512m",
            ])
            .arg(runner::path_flag(
                "--output_user_root=",
                &self.root.join("user"),
            ))
            .arg(runner::path_flag("--output_base=", base));
        command
    }

    fn build(
        &self,
        phase: Phase,
        address: &str,
        journal: &mut Journal,
        cancellation: &mut Cancellation,
    ) -> Result<proof::Observation> {
        cancellation.check()?;
        let name = phase.name();
        let base = self.root.join(name);
        let log = self.root.join(format!("{name}.json"));
        let console = self.root.join(format!("{name}.log"));
        let mut command = self.command(&base);
        command
            .args([
                "build",
                "--noenable_bzlmod",
                "--repository_disable_download",
                "--experimental_convenience_symlinks=ignore",
                "--jobs=1",
                "--noshow_progress",
                "--color=no",
                "--remote_executor=",
                "--disk_cache=",
                "--remote_instance_name=",
                "--noremote_cache_compression",
                "--noremote_local_fallback",
                "--noexperimental_remote_cache_async",
                "--remote_download_outputs=all",
            ])
            .arg(runner::path_flag("--execution_log_json_file=", &log))
            .args(phase.flags(address))
            .args(["--", self.target]);
        let mut child = Process::start(command, name, &console, None)?;
        wait_build(&mut child, phase, &log, &console, journal, || {
            cancellation.check()
        })?;
        cancellation.check()?;
        let transcript = evidence::read_file(&console, 1 << 20)?;
        if String::from_utf8_lossy(&transcript).lines().any(|line| {
            let lower = line.to_ascii_lowercase();
            lower.contains("error:")
                || (lower.contains("warning:")
                    && ["cache", "rpc", "upload", "remote"]
                        .iter()
                        .any(|word| lower.contains(word)))
        }) {
            return Err(crate::process::with_log(
                format!("{name}: Bazel reported an error or cache warning"),
                &console,
            ));
        }
        let bin = self.bin_path(&base, name, cancellation)?;
        let selected = proof::artifacts(&base, &bin, &self.selected)
            .map_err(|error| format!("{name}: {error}"))?;
        cancellation.check()?;
        let raw = evidence::read_file(&log, evidence::LOG_LIMIT)?;
        let text = std::str::from_utf8(&raw).map_err(|_| format!("{name}: log is not UTF-8"))?;
        let actions = proof::check_log(text, &selected, phase != Phase::Seed)
            .map_err(|error| format!("{name}: {error}"))?;
        cancellation.check()?;
        Ok(proof::Observation {
            actions,
            outputs: selected,
        })
    }

    fn bin_path(
        &self,
        base: &Path,
        phase: &str,
        cancellation: &mut Cancellation,
    ) -> Result<PathBuf> {
        cancellation.check()?;
        let output = self.root.join(format!("{phase}-bin.path"));
        let errors = self.root.join(format!("{phase}-bin.stderr"));
        let mut command = self.command(base);
        command.args([
            "info",
            "--noenable_bzlmod",
            "--repository_disable_download",
            "--experimental_convenience_symlinks=ignore",
            "bazel-bin",
        ]);
        Process::start(command, "Bazel output directory", &output, Some(&errors))?
            .finish(INFO_TIMEOUT, || cancellation.check())?;
        cancellation.check()?;
        let bytes = evidence::read_file(&output, 4096)?;
        let path = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|value| value.strip_suffix('\n'))
            .filter(|value| !value.contains(['\r', '\n']))
            .ok_or("expected one Bazel output path")?;
        Ok(PathBuf::from(path))
    }
}

fn wait_build(
    child: &mut Process,
    phase: Phase,
    log: &Path,
    console: &Path,
    journal: &mut Journal,
    mut check: impl FnMut() -> Result<()>,
) -> Result<()> {
    let deadline = Instant::now() + BUILD_TIMEOUT;
    let error = loop {
        if let Err(error) = check() {
            break error;
        }
        match child.poll() {
            Ok(Some(status)) => {
                journal.build_exit(phase, status.success())?;
                if status.success() {
                    return Ok(());
                }
                break format!("Bazel exited with {status}");
            }
            Ok(None) => {}
            Err(error) => break error,
        }
        if log
            .metadata()
            .is_ok_and(|meta| meta.len() > evidence::LOG_LIMIT as u64)
        {
            break "execution log exceeds the migration limit".into();
        }
        if Instant::now() >= deadline {
            break "Bazel build timed out".into();
        }
        crate::process::pause(deadline);
    };
    let error = match child.stop_after_interrupt(Duration::from_secs(4)) {
        Ok(()) => error,
        Err(cleanup) => format!("{error}; {cleanup}"),
    };
    Err(crate::process::with_log(
        format!("{}: {error}", phase.name()),
        console,
    ))
}
