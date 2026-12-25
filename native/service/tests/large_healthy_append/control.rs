use crate::{TestRoot, WEIGHT, support::Exit};
use serde_json::{Value, json};
use std::{
    io::{self, Read as _},
    path::Path,
    process::Command,
    time::Duration,
};
use tokio::time::{MissedTickBehavior, interval, timeout};

const REPORT_LIMIT: u64 = 4096;

async fn report(root: &TestRoot, command: Command, deadline: Duration) -> (Exit, String) {
    let (reader, writer) = io::pipe().unwrap();
    let child = root
        .start_report(command, writer)
        .expect("start control CLI");
    tokio::task::spawn_blocking(move || {
        let exit = child.wait(deadline).expect("control CLI deadline");
        let mut stdout = String::new();
        reader
            .take(REPORT_LIMIT + 1)
            .read_to_string(&mut stdout)
            .expect("read control CLI output");
        assert!(stdout.len() as u64 <= REPORT_LIMIT, "oversized CLI output");
        (exit, stdout)
    })
    .await
    .unwrap()
}

fn command(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

async fn grow(root: &TestRoot, dir: &Path, [a, b, c]: [u16; 3]) -> (Exit, String) {
    let mut command = command("grow-live", dir);
    command
        .arg("1")
        .arg(WEIGHT.to_string())
        .arg(format!("{a},{b},{c}"));
    report(root, command, Duration::from_secs(90)).await
}

pub(crate) async fn refuse_growth(root: &TestRoot, dir: &Path, ports: [u16; 3]) {
    let (exit, stdout) = grow(root, dir, ports).await;
    assert_eq!(exit.status.code(), Some(1), "{exit:?} {stdout}");
    assert!(stdout.is_empty(), "{exit:?} {stdout}");
    assert!(
        exit.stderr.contains("live growth refused:")
            && (exit.stderr.contains("repair") || exit.stderr.contains("debt")),
        "{exit:?}"
    );
}

pub(crate) async fn append(root: &TestRoot, dir: &Path, ports: [u16; 3], bytes: usize) {
    let (exit, stdout) = grow(root, dir, ports).await;
    assert!(exit.status.success(), "{exit:?} {stdout}");
    assert_eq!(
        stdout.trim_end(),
        format!("generation=2 scanned=2 moved=1 bytes={bytes} writes=3 actions=0")
    );
}

fn expected(generation: u64, groups: &[(u64, u64)]) -> Value {
    let entries: u64 = groups.iter().map(|&(entries, _)| entries).sum();
    let bytes: u64 = groups.iter().map(|&(_, bytes)| bytes).sum();
    let groups: Vec<_> = groups
        .iter()
        .enumerate()
        .map(|(group, &(entries, bytes))| {
            json!({"group": group, "entries": entries, "logical_bytes": bytes})
        })
        .collect();
    json!({
        "version": 1, "generation": generation.to_string(), "capacity": 65536,
        "entries": entries, "logical_bytes": bytes, "groups": groups,
    })
}

pub(crate) async fn wait_debt(
    root: &TestRoot,
    dir: &Path,
    generation: u64,
    groups: &[(u64, u64)],
    previous: Option<&[(u64, u64)]>,
) {
    let wanted = expected(generation, groups);
    let previous = previous.map(|groups| expected(generation, groups));
    let mut last = None;
    timeout(Duration::from_secs(45), async {
        let mut cadence = interval(Duration::from_millis(1100));
        cadence.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            cadence.tick().await;
            let (exit, stdout) =
                report(root, command("repair-status", dir), Duration::from_secs(4)).await;
            if exit.status.success() {
                assert!(exit.stderr.is_empty(), "{exit:?}");
                let value = serde_json::from_str::<Value>(&stdout).expect("repair-status JSON");
                if value == wanted {
                    return;
                }
                assert_eq!(Some(&value), previous.as_ref(), "unexpected repair ledger");
                last = Some(value);
            } else {
                assert_eq!(exit.status.code(), Some(1), "{exit:?}");
                assert!(stdout.is_empty(), "{exit:?} {stdout}");
                assert!(
                    exit.stderr.contains("repair status busy")
                        || exit.stderr.contains("action store busy"),
                    "{exit:?}"
                );
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("wanted repair ledger {wanted}, last report: {last:?}"));
}
