use crate::{
    Result,
    local::{TrialDir, binary_hash},
    process::{POLL, Process},
};
use serde_json::{Value, json};
use std::{
    env,
    ffi::OsString,
    fs::File,
    io::{self, Read, Write},
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{sleep, timeout},
};

#[path = "receipt.rs"]
mod receipt;

const USAGE: &str = "admission-trial [--concurrent] BASELINE_BINARY CANDIDATE_BINARY";
const CAP: u64 = 192 << 20;
const START: Duration = Duration::from_secs(10);
const CLIENT: Duration = Duration::from_secs(120);
const STOP: Duration = Duration::from_secs(5);
const REAP: Duration = Duration::from_secs(1);
const NAMES: [&str; 2] = ["baseline", "candidate"];

#[derive(Clone, Copy)]
struct Trial {
    round: usize,
    binary: usize,
    sequence: &'static str,
}

impl Trial {
    fn failure(self, stage: &str, error: impl std::fmt::Display) -> String {
        format!(
            "round {} {} {} stage={stage}: {error}",
            self.round, NAMES[self.binary], self.sequence
        )
    }
}

fn matrix(concurrent: bool) -> Vec<Trial> {
    let mut matrix = Vec::with_capacity(if concurrent { 36 } else { 12 });
    for round in 1..=6 {
        let lanes = ["lanes=1", "lanes=4", "lanes=8"];
        let mut queue = lanes;
        queue.rotate_left((round - 1) % lanes.len());
        let serial = [if round % 2 == 1 { "1,16" } else { "16,1" }];
        let sequences: &[_] = if concurrent { &queue } else { &serial };
        let binaries = if round % 2 == 1 { [0, 1] } else { [1, 0] };
        for &sequence in sequences {
            for binary in binaries {
                matrix.push(Trial {
                    round,
                    binary,
                    sequence,
                });
            }
        }
    }
    matrix
}

struct Options {
    binaries: [PathBuf; 2],
    client: PathBuf,
    concurrent: bool,
    ticks: usize,
}

fn args(args: &[OsString]) -> Result<([PathBuf; 2], bool)> {
    let mut concurrent = false;
    let mut paths = Vec::with_capacity(2);
    let mut positional = false;
    for arg in args {
        match arg.to_str() {
            Some("--concurrent") if !positional && !concurrent => concurrent = true,
            Some("--") if !positional => positional = true,
            Some(flag) if !positional && flag.starts_with('-') => return Err(USAGE.into()),
            _ => paths.push(PathBuf::from(arg)),
        }
    }
    let [baseline, candidate] = paths.try_into().map_err(|_| USAGE)?;
    Ok(([baseline, candidate], concurrent))
}

fn executable(path: &Path) -> Result<PathBuf> {
    let absolute = path.canonicalize()?;
    let metadata = absolute.metadata()?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err(format!("expected a regular executable at {}", path.display()).into());
    }
    Ok(absolute)
}

impl Options {
    fn new(args_input: &[OsString]) -> Result<Self> {
        let ([baseline, candidate], concurrent) = args(args_input)?;
        let client = env::current_exe()?.with_file_name("rpc-replay");
        Ok(Self {
            binaries: [executable(&baseline)?, executable(&candidate)?],
            client: executable(&client)
                .map_err(|err| format!("build the sibling rpc-replay example: {err}"))?,
            concurrent,
            ticks: clock_ticks()?,
        })
    }

    fn hashes(&self) -> Result<Value> {
        Ok(json!({
            "baseline": binary_hash(&self.binaries[0])?,
            "candidate": binary_hash(&self.binaries[1])?,
            "client": binary_hash(&self.client)?,
        }))
    }
}

fn parse_auxv(bytes: &[u8]) -> Result<usize> {
    const WORD: usize = size_of::<usize>();
    const AT_CLKTCK: usize = 17;
    let (words, trailing) = bytes.as_chunks::<{ 2 * WORD }>();
    if !trailing.is_empty() {
        return Err("truncated Linux auxiliary vector".into());
    }
    let mut ticks = None;
    for pair in words {
        let tag = usize::from_ne_bytes(pair[..WORD].try_into()?);
        let value = usize::from_ne_bytes(pair[WORD..].try_into()?);
        if tag == 0 {
            return ticks.ok_or_else(|| "missing Linux clock tick frequency".into());
        }
        if tag == AT_CLKTCK && (value == 0 || ticks.replace(value).is_some()) {
            return Err("invalid Linux clock tick frequency".into());
        }
    }
    Err("missing end of Linux auxiliary vector".into())
}

fn clock_ticks() -> Result<usize> {
    // Linux publishes the same per-second tick unit used by /proc/PID/stat
    // in AT_CLKTCK. Use the kernel value without invoking getconf.
    const MAX: u64 = 8192;
    let mut bytes = Vec::new();
    File::open("/proc/self/auxv")?
        .take(MAX + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX {
        return Err("Linux auxiliary vector exceeds capture bound".into());
    }
    parse_auxv(&bytes)
}

fn command(program: &Path, folder: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .env("FORGE_MAX_BYTES", CAP.to_string())
        .env("FORGE_MAX_OBJECTS", "65536")
        .env("FORGE_MAX_PARTS", "262144")
        .env("TMPDIR", folder);
    command
}

async fn shutdown(server: &mut Process) -> Result<()> {
    // terminate checks that the direct child is still alive.
    server.terminate()?;
    timeout(STOP, async {
        loop {
            if let Some(status) = server.poll()? {
                if status.success() || status.signal() == Some(15) {
                    return Ok(());
                }
                // report() preserves the bounded process diagnostics.
                return Err(server.report(status).unwrap_err());
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| "admission server did not stop after SIGTERM")??;
    Ok(())
}

async fn replay(
    options: &Options,
    binary: usize,
    guard: &std::sync::Arc<TrialDir>,
    sequence: &str,
) -> Result<Value> {
    let folder = &guard.0;
    let mut owner_command = command(&options.binaries[binary], folder);
    owner_command.arg(folder).arg("0");
    let mut owner = Process::start_in(&mut owner_command, guard)?;
    let port = timeout(START, owner.ready(0))
        .await
        .map_err(|_| "admission owner startup deadline")??;

    let mut client_command = command(&options.client, folder);
    client_command.args([
        "admit",
        &port.to_string(),
        &owner.pid().to_string(),
        &options.ticks.to_string(),
        sequence,
    ]);
    let mut client = Process::start_in(&mut client_command, guard)?;
    let output: Result<String> = timeout(CLIENT, client.wait())
        .await
        .map_err(|_| "rpc-replay command deadline".into())
        .and_then(|result| result.map_err(Into::into));
    let client_reaped = client.stop(REAP);
    // Attempt normal shutdown even when the client fails. Stop both children
    // before returning any evidence or opening this directory again.
    let stopped = shutdown(&mut owner).await;
    let owner_reaped = owner.stop(REAP);
    let mut result = output.and_then(|output| {
        stopped?;
        receipt::parse(&output, sequence, options.ticks)
    });
    for error in [client_reaped.err(), owner_reaped.err()]
        .into_iter()
        .flatten()
    {
        result = Err(match result {
            Ok(_) => error.into(),
            Err(previous) => format!("{previous}\n{error}").into(),
        });
    }
    result
}

async fn run_matrix(options: &Options) -> Result<()> {
    let files = options.hashes()?;
    let reopened_sequence = if options.concurrent { "lanes=0" } else { "0" };
    for trial in matrix(options.concurrent) {
        let folder = std::sync::Arc::new(TrialDir::new()?);
        let mut row = replay(options, trial.binary, &folder, trial.sequence)
            .await
            .map_err(|error| trial.failure("load", error))?;
        let reopened = replay(options, trial.binary, &folder, reopened_sequence)
            .await
            .map_err(|error| trial.failure("reopen", error))?;
        if files != options.hashes()? {
            return Err("benchmark inputs changed during the trial".into());
        }
        row["version"] = json!(if options.concurrent { 2 } else { 1 });
        row["round"] = json!(trial.round);
        row["name"] = json!(NAMES[trial.binary]);
        row["files"] = files.clone();
        row["cap"] = json!(CAP);
        row["reopenedVerified"] = reopened["blobs"].clone();
        let mut stdout = io::stdout().lock();
        serde_json::to_writer(&mut stdout, &row)?;
        writeln!(stdout)?;
        stdout.flush()?;
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
pub async fn run() -> Result<()> {
    let arguments: Vec<_> = env::args_os().skip(1).take(5).collect();
    if matches!(arguments.as_slice(), [arg] if arg == "--help" || arg == "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let options = Options::new(&arguments)?;
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        biased;
        result = tokio::signal::ctrl_c() => { result?; Err("admission-trial interrupted".into()) },
        _ = terminate.recv() => Err("admission-trial terminated".into()),
        result = run_matrix(&options) => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_keeps_matrix_identity_and_client_diagnostics() {
        let trial = matrix(true)[4];
        let error = trial.failure("load", "phase=warmup lane=3 operation=BatchUpdateBlobs");
        assert_eq!(
            error,
            "round 1 baseline lanes=8 stage=load: phase=warmup lane=3 operation=BatchUpdateBlobs"
        );
        assert_eq!(
            trial.failure("reopen", "operation=BatchReadBlobs"),
            "round 1 baseline lanes=8 stage=reopen: operation=BatchReadBlobs"
        );
    }

    #[test]
    fn matrix_matches_historical_pairs_and_rotating_lane_order() {
        let serial = matrix(false);
        let concurrent = matrix(true);
        assert_eq!(serial.len(), 12);
        assert_eq!(concurrent.len(), 36);
        for (round, rows) in serial.chunks_exact(2).enumerate() {
            let (order, sequence) = if round % 2 == 0 {
                ([0, 1], "1,16")
            } else {
                ([1, 0], "16,1")
            };
            assert_eq!([rows[0].binary, rows[1].binary], order);
            assert!(
                rows.iter()
                    .all(|row| row.round == round + 1 && row.sequence == sequence)
            );
        }
        let orders = [
            ["lanes=1", "lanes=4", "lanes=8"],
            ["lanes=4", "lanes=8", "lanes=1"],
            ["lanes=8", "lanes=1", "lanes=4"],
        ];
        for (round, rows) in concurrent.chunks_exact(6).enumerate() {
            let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
            for (pair, expected) in rows.chunks_exact(2).zip(orders[round % 3]) {
                assert_eq!([pair[0].binary, pair[1].binary], order);
                assert!(
                    pair.iter()
                        .all(|row| row.round == round + 1 && row.sequence == expected)
                );
            }
        }
    }

    #[test]
    fn clock_ticks_are_read_from_native_width_auxv_entries() {
        let words = |entries: &[usize]| {
            entries
                .iter()
                .flat_map(|value| value.to_ne_bytes())
                .collect::<Vec<_>>()
        };
        assert_eq!(parse_auxv(&words(&[1, 99, 17, 100, 0, 0])).unwrap(), 100);
        for entries in [
            &[1, 100, 0, 0][..],
            &[17, 0, 0, 0],
            &[17, 100, 17, 100, 0, 0],
            &[17, 100],
            &[17],
        ] {
            assert!(parse_auxv(&words(entries)).is_err());
        }
    }

    #[test]
    fn accepts_the_python_driver_argument_order() {
        let flags = |words: &[&str]| {
            words
                .iter()
                .copied()
                .map(OsString::from)
                .collect::<Vec<_>>()
        };
        for words in [
            &["base", "candidate", "--concurrent"][..],
            &["--concurrent", "base", "candidate"],
        ] {
            let (paths, concurrent) = args(&flags(words)).unwrap();
            assert!(concurrent);
            assert_eq!(paths, [PathBuf::from("base"), PathBuf::from("candidate")]);
        }
        assert!(args(&flags(&["base", "candidate", "extra"])).is_err());
        assert!(args(&flags(&["base", "candidate", "--unknown"])).is_err());
    }
}
