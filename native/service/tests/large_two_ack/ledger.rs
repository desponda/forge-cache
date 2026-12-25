use super::{TestRoot, protocol::Blob};
use redb::{Database, ReadableTable, TableDefinition, TableError};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    io::{self, Read},
    path::Path,
    process::Command,
    time::Duration,
};
use tokio::time::{MissedTickBehavior, interval, timeout};

type Key = [u8; 32];
const REPAIRS: TableDefinition<&Key, (u64, &Key)> = TableDefinition::new("repairs.v1");
const STATUS_LIMIT: u64 = 4096;

fn expected(entries: u64, bytes: u64) -> Value {
    json!({
        "version": 1, "generation": "1", "capacity": 65536,
        "entries": entries, "logical_bytes": bytes,
        "groups": [{"group": 0, "entries": entries, "logical_bytes": bytes}],
    })
}

async fn sample(root: &TestRoot, path: &Path) -> Result<Value, String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg("repair-status")
        .arg(path);
    let (reader, writer) = io::pipe().unwrap();
    let report = root
        .start_report(command, writer)
        .expect("start repair-status");
    tokio::task::spawn_blocking(move || {
        let exit = report
            .wait(Duration::from_secs(4))
            .expect("repair-status deadline");
        let mut bytes = Vec::new();
        reader
            .take(STATUS_LIMIT + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        assert!(
            bytes.len() as u64 <= STATUS_LIMIT,
            "oversized repair status"
        );
        if exit.status.success() {
            assert!(exit.stderr.is_empty(), "{exit:?}");
            Ok(serde_json::from_slice(&bytes).expect("repair-status JSON"))
        } else {
            assert_eq!(exit.status.code(), Some(1), "{exit:?}");
            assert!(bytes.is_empty(), "{exit:?}");
            Err(exit.stderr)
        }
    })
    .await
    .unwrap()
}

pub(super) async fn wait_for(
    root: &TestRoot,
    path: &Path,
    entries: u64,
    pending: &[(u64, u64)],
    bytes: u64,
) {
    let target = expected(entries, bytes);
    let mut last = None;
    timeout(Duration::from_secs(45), async {
        let mut tick = interval(Duration::from_millis(1100));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            match sample(root, path).await {
                Ok(value) => {
                    if value == target {
                        return;
                    }
                    assert!(
                        pending.iter().any(|&(n, size)| value == expected(n, size)),
                        "unexpected repair ledger: {value}"
                    );
                    last = Some(value);
                }
                Err(error) => assert!(
                    error.contains("repair status busy") || error.contains("action store busy"),
                    "{error}"
                ),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("repair status did not reach {target}, last report: {last:?}"));
}

pub(super) fn check_disk(root: &TestRoot, path: &Path, expected: &[&Blob]) {
    // Read the durable table independently while the authority is stopped.
    // Open a bounded copy so the oracle never changes the live index file.
    let original = path.join("index.v1.redb");
    let image = root.path().join("repair-ledger-snapshot.redb");
    assert!(fs::metadata(&original).unwrap().len() <= 8 << 20);
    fs::copy(original, &image).expect("copy stopped action index");
    let db = Database::open(image).expect("read independent index snapshot");
    let read = db.begin_read().unwrap();
    let table = match read.open_table(REPAIRS) {
        Ok(table) => table,
        Err(TableError::TableDoesNotExist(_)) if expected.is_empty() => return,
        Err(error) => panic!("open durable repair table: {error}"),
    };
    let mut expected = expected.to_vec();
    expected.sort_unstable_by_key(|blob| blob.key);
    let mut rows = table.iter().unwrap();
    for blob in expected {
        let (key, record) = rows.next().expect("missing repair row").unwrap();
        let (size, checksum) = record.value();
        let expected_size = blob.size as u64;
        let expected_hash: Key = Sha256::new()
            .chain_update(b"forge-repair-v1\0")
            .chain_update(blob.key)
            .chain_update(expected_size.to_be_bytes())
            .finalize()
            .into();
        assert_eq!(
            (*key.value(), size, *checksum),
            (blob.key, expected_size, expected_hash)
        );
    }
    assert!(rows.next().is_none(), "unexpected repair row");
}
