//! Observe a separate watch process against the completed byte-pressure fixture.
use super::*;
use crate::child::{Managed, until};
use std::time::Instant;

const TICKS: usize = 2;
const INTERVAL: Duration = Duration::from_secs(1);
const OBSERVATION_SLACK: Duration = Duration::from_millis(100);
const WAIT: Duration = Duration::from_secs(15);
const VALUE_BUDGET: u64 = (4 * MIB) as u64;
// Two expected reports, one possible last report during stop, and one
// possible committed transaction whose report was interrupted.
const WINDOWS: [(usize, usize); 4] = [(0, 4), (4, 7), (7, 10), (10, 13)];
const ORACLE_ROWS: usize = 13;

fn reports(watch: &Managed) -> Vec<Value> {
    let (stdout, stderr) = watch.output();
    assert!(stderr.is_empty(), "watch reported an error: {stderr}");
    let mut lines = stdout.split('\n');
    // SIGKILL can interrupt a line after its transaction committed. Only a
    // newline-terminated JSON line is evidence of an acknowledged retirement.
    let tail = lines.next_back().unwrap();
    assert!(tail.len() <= 1024, "oversized partial watch record");
    lines
        .map(|line| {
            assert!(line.len() <= 1024, "oversized watch record");
            serde_json::from_str(line).expect("complete watch JSON line")
        })
        .collect()
}

fn inventory_prefix(config: &Path, revision: u64, keys: &[Digest]) -> Result<(u64, Vec<Value>)> {
    // Observe every possible watch candidate before starting the process.
    // Public inventory stops each page at its byte budget, so continue at
    // the same cut until the small oracle prefix is complete.
    let mut cursor = "-".to_owned();
    let mut rows = Vec::new();
    let mut cut = None;
    while rows.len() < ORACLE_ROWS {
        let limit = (ORACLE_ROWS - rows.len()).to_string();
        let page = json_output(
            operator("quorum-inventory")
                .arg(config)
                .args(["actions", &limit, &cursor]),
        )?;
        assert_eq!(page["schema"], "forge-quorum-inventory-v1");
        assert_eq!(page["kind"], "actions");
        assert_eq!(number(&page["generation"]), 1);
        assert_eq!(number(&page["placement_revision"]), revision);
        let revision = number(&page["revision"]);
        assert!(cut.replace(revision).is_none_or(|prior| prior == revision));
        let entries = page["entries"].as_array().unwrap();
        assert!(!entries.is_empty() && entries.len() <= ORACLE_ROWS - rows.len());
        rows.extend(entries.iter().cloned());
        assert_eq!(number(&page["remaining"]), (LIMIT - rows.len()) as u64);
        cursor = page["next_cursor"]
            .as_str()
            .expect("bounded prefix successor")
            .to_owned();
    }
    // The prior one-shot removed key 1. The late refill sorts beyond the
    // oracle prefix. Each original row here was then published in key order.
    let mut last = 0;
    for (rank, row) in rows.iter().enumerate() {
        let key = &keys[rank + usize::from(rank != 0)];
        assert_eq!(row["sha256"], key.hash);
        assert_eq!(number(&row["size"]), key.size_bytes as u64);
        assert_eq!(number(&row["charged_bytes"]), MIB as u64);
        let born = number(&row["mod_revision"]);
        assert!(
            born > last,
            "expected ordered immutable fixture publications"
        );
        last = born;
    }
    Ok((cut.unwrap(), rows))
}

fn check_window(rows: &[Value], index: usize) -> (&Value, usize) {
    let (start, end) = WINDOWS[index];
    let window = &rows[start..end];
    // A rotated tick reads the current first row (rank 1) to check the
    // total count. That row consumes bytes but cannot win the election.
    let guard_bytes = if index == 0 {
        0
    } else {
        number(&rows[1]["record_bytes"])
    };
    let before_last = guard_bytes
        + window[..window.len() - 1]
            .iter()
            .map(|row| number(&row["record_bytes"]))
            .sum::<u64>();
    let all_bytes = before_last + number(&window.last().unwrap()["record_bytes"]);
    assert!(before_last < VALUE_BUDGET && all_bytes >= VALUE_BUDGET);
    // inventory_prefix established that the oldest revision is first in
    // each window; the final row is the next cursor, regardless of winner.
    (&window[0], window.len())
}

pub(super) async fn exercise(
    root: &TestRoot,
    config: &Path,
    revision: u64,
    ledger: &Ledger,
    keys: &[Digest],
    opposite: SocketAddrV4,
    held: (ActionResult, &str),
) -> Result<()> {
    let (start, candidates) = inventory_prefix(config, revision, keys)?;
    let receipts = ledger.receipts();

    let mut command = operator("quorum-action-pressure");
    command
        .arg("watch")
        .arg(config)
        .args(["1", &revision.to_string()]);
    let before_spawn = Instant::now();
    let watch = Managed::start(root.path(), "action-pressure-watch", &mut command);
    let mut last_empty = before_spawn;
    let mut first_observed = None;
    let observed = until(WAIT, "two paced action pressure retirements", || {
        watch.alive();
        let before_read = Instant::now();
        let lines = reports(&watch);
        let now = Instant::now();
        match lines.len() {
            0 => last_empty = before_read,
            1 => {
                first_observed.get_or_insert(now);
            }
            TICKS => {
                let first = first_observed.expect("first tick must be separately observable");
                let elapsed = now.duration_since(first);
                // Reading the file brackets the emission rather than
                // timestamping the producer. Reject definite early ticks and
                // allow bounded scheduling/polling error in the lower bound.
                assert!(now.duration_since(last_empty) >= INTERVAL);
                assert!(
                    elapsed + OBSERVATION_SLACK >= INTERVAL,
                    "watch ticks only {elapsed:?} apart"
                );
                return Some(lines);
            }
            _ => panic!("watch advanced past the bounded stop point: {lines:?}"),
        }
        None
    })
    .await;
    watch.kill().await;
    let completed = reports(&watch);
    assert!(completed.starts_with(&observed));
    assert!((TICKS..=TICKS + 1).contains(&completed.len()));

    for (index, report) in completed.iter().enumerate() {
        assert_eq!(report["schema"], "forge-action-pressure-v1");
        assert_eq!(report["mode"], "watch");
        assert_eq!(report["decision"], "retired");
        assert_eq!(number(&report["generation"]), 1);
        assert_eq!(number(&report["placement_revision"]), revision);
        assert_eq!(number(&report["usage_revision"]), start + index as u64);
        assert_eq!(number(&report["actions"]), (LIMIT - index) as u64);
        assert_eq!(
            number(&report["action_bytes"]),
            ((LIMIT - index) * MIB) as u64
        );
        let (selected, sampled) = check_window(&candidates, index);
        assert_eq!(number(&report["sampled"]), sampled as u64);
        let reported = &report["candidate"];
        assert_eq!(reported["sha256"], selected["sha256"]);
        for field in ["size", "mod_revision", "charged_bytes"] {
            assert_eq!(
                number(&reported[field]),
                number(&selected[field]),
                "{field}"
            );
        }
    }

    let [cas, actions, bytes] = ledger.usage();
    let removed = LIMIT.checked_sub(usize::try_from(actions)?).unwrap();
    assert_eq!(cas, 1);
    assert_eq!(bytes, ((LIMIT - removed) * MIB) as u64);
    // The watch runs one mutation at a time. After its process exits, a
    // committed operation may lack a complete receipt, but at most one such
    // operation can precede this fresh census. The next action must survive.
    assert!((completed.len()..=completed.len() + 1).contains(&removed));
    assert!(removed <= WINDOWS.len(), "watch passed the stop budget");
    let channel = connect(opposite).await?;
    for (rank, _) in WINDOWS.iter().take(removed) {
        let key = &keys[*rank + usize::from(*rank != 0)];
        rpc::expect_code(get(&channel, key).await, Code::NotFound)?;
    }

    // The rotated watch leaves rank 1 alone. A new preview has no cursor,
    // so it must return to and select that oldest surviving prefix row,
    // rather than carry over the watch's last candidate or sampled key.
    let next_key = &keys[2];
    let next_page = json_output(
        operator("quorum-inventory")
            .arg(config)
            .args(["actions", "1", "-"]),
    )?;
    let cut = start + removed as u64;
    assert_eq!(next_page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(next_page["kind"], "actions");
    assert_eq!(number(&next_page["generation"]), 1);
    assert_eq!(number(&next_page["revision"]), cut);
    assert_eq!(number(&next_page["placement_revision"]), revision);
    let [next_row] = next_page["entries"].as_array().unwrap().as_slice() else {
        panic!("expected the next live action in the fresh inventory")
    };
    assert_eq!(next_row["sha256"], next_key.hash);
    assert_eq!(number(&next_row["size"]), next_key.size_bytes as u64);
    assert_eq!(next_row, &candidates[1]);
    let preview = pressure(config, revision, "preview", "candidate", LIMIT - removed)?;
    assert_eq!(number(&preview["usage_revision"]), cut);
    assert_candidate(&preview, next_row);
    assert_eq!(number(&preview["sampled"]), 4);
    let next = get(&channel, next_key).await?;
    assert!(next == result(None, 2));
    download_held(opposite, held.0, held.1).await?;
    assert_eq!(ledger.usage(), [cas, actions, bytes]);
    assert_eq!(ledger.receipts(), receipts);
    Ok(())
}
