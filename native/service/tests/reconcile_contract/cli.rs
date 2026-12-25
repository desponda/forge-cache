use super::{Fixture, process};
use std::{
    path::Path,
    process::{Command, Output},
    sync::Arc,
    time::Duration,
};

const COMMAND: Duration = Duration::from_secs(30);
const OUTPUT_LIMIT: usize = 4096;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Page {
    pub scanned: usize,
    pub verified: usize,
    pub repaired: usize,
    pub bytes: usize,
    pub next: String,
}

impl Page {
    pub(super) fn complete(rows: usize, repaired: usize, bytes: usize) -> Self {
        Self {
            scanned: rows,
            verified: rows,
            repaired,
            bytes,
            next: "done".into(),
        }
    }

    fn parse(stdout: &[u8]) -> Self {
        let line = std::str::from_utf8(stdout).expect("reconciliation report UTF-8");
        let fields: Vec<_> = line.trim_end().split(' ').collect();
        let [scanned, verified, repaired, bytes, next] = fields.as_slice() else {
            panic!("unexpected reconciliation report {line:?}");
        };
        let digits = |field: &str, prefix| {
            let value = field
                .strip_prefix(prefix)
                .expect("reconciliation report field");
            assert!(
                !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()),
                "{line:?}"
            );
            value.parse().expect("reconciliation report count")
        };
        let next = next
            .strip_prefix("next_cursor=")
            .expect("reconciliation report cursor");
        assert!(
            !next.is_empty() && !next.contains(char::is_whitespace),
            "{line:?}"
        );
        Self {
            scanned: digits(scanned, "scanned="),
            verified: digits(verified, "verified="),
            repaired: digits(repaired, "repaired="),
            bytes: digits(bytes, "logical_bytes="),
            next: next.into(),
        }
    }

    pub(super) fn expect(output: Output) -> Self {
        assert!(output.status.success(), "{output:?}");
        Self::parse(&output.stdout)
    }
}

pub(super) async fn reconcile(
    fixture: &Fixture,
    dir: &Path,
    cursor: &str,
    limit: usize,
    generation: u64,
) -> Output {
    let root = Arc::clone(&fixture.root);
    let deadline = fixture.deadline;
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(root.path())
        .arg("reconcile")
        .arg(dir)
        .args([
            generation.to_string(),
            "0".into(),
            limit.to_string(),
            cursor.into(),
        ]);
    tokio::task::spawn_blocking(move || {
        let result = process::output_child_until(&mut command, COMMAND, deadline, OUTPUT_LIMIT);
        drop(root);
        result.unwrap_or_else(|error| panic!("{command:?}: {error}"))
    })
    .await
    .expect("join reconciliation command")
}

pub(super) fn refused(output: Output, reason: &str) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        output.stdout.is_empty(),
        "refused sweep emitted progress: {output:?}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(reason), "expected {reason:?}: {stderr}");
}
