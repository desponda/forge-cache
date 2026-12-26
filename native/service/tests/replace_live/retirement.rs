//! Reconcile the replacement receipt and the subsequent repair drain.
use super::{process, wire_client::Blob};
use forge_service::store::RepairSnapshot;
use serde_json::{Value, json};
use std::{path::Path, process::Command, time::Duration};
use tokio::time::{MissedTickBehavior, interval, timeout};

const REPAIR: Duration = Duration::from_secs(20);
const STATUS: Duration = Duration::from_secs(4);

async fn repair_report(actions: &Path) -> Option<Value> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("repair-status").arg(actions);
    let outcome = tokio::task::spawn_blocking(move || process::output(&mut command, STATUS, 4096))
        .await
        .unwrap()
        .expect("bounded repair-status");
    if outcome.status.success() {
        assert!(outcome.stderr.is_empty(), "{outcome:?}");
        return Some(serde_json::from_slice(&outcome.stdout).expect("repair-status JSON"));
    }
    assert_eq!(outcome.status.code(), Some(1), "{outcome:?}");
    assert!(outcome.stdout.is_empty(), "{outcome:?}");
    let error = String::from_utf8(outcome.stderr).unwrap();
    assert!(
        error.contains("repair status busy") || error.contains("action store busy"),
        "{error}"
    );
    None
}

pub(super) async fn wait_for_retirement(actions: &Path, generation: u64, late: &[&Blob]) {
    // Each exact ticket was observed during the mask. After cutover there
    // are no new writes. A report must represent a subset of those tickets.
    assert!((1..=3).contains(&late.len()));
    let generation = generation.to_string();
    let mut reports = Vec::new();
    for mask in 0usize..(1 << late.len()) {
        let entries = mask.count_ones();
        let bytes = late
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, blob)| blob.data.len())
            .sum::<usize>();
        let report = json!({
            "version": 1, "generation": generation, "capacity": RepairSnapshot::CAPACITY,
            "entries": entries, "logical_bytes": bytes,
            "groups": [{"group": 0, "entries": entries, "logical_bytes": bytes}]
        });
        // The selected payload sizes must distinguish every subset.
        assert!(!reports.contains(&report));
        reports.push(report);
    }
    let mut pending = reports.len() - 1;
    let mut polls = interval(Duration::from_millis(1100));
    polls.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timeout(REPAIR, async {
        loop {
            polls.tick().await;
            let Some(report) = repair_report(actions).await else {
                continue;
            };
            let observed = reports
                .iter()
                .position(|expected| expected == &report)
                .unwrap_or_else(|| panic!("unexpected repair obligations: {report}"));
            assert_eq!(
                observed & !pending,
                0,
                "a retired ticket returned: {report}"
            );
            pending = observed;
            if pending == 0 {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("successor repair did not retire the remaining tickets: {pending:b}")
    });
}

pub(super) fn proof(proof: &str, attempt: u64, generation: u64, debt: usize) {
    let field = |name: &str| {
        let mut matches = proof
            .split_ascii_whitespace()
            .filter_map(|field| field.split_once('='))
            .filter_map(|(key, value)| (key == name).then_some(value));
        let value = matches
            .next()
            .unwrap_or_else(|| panic!("missing {name}: {proof}"));
        assert!(matches.next().is_none(), "duplicate {name}: {proof}");
        value
    };
    assert_eq!(field("operation").parse::<u64>().unwrap(), attempt);
    assert_eq!(field("state"), "committed");
    assert_eq!(field("debt").parse::<usize>().unwrap(), debt);
    assert_eq!(field("debt_copies"), "0");
    assert_eq!(field("generation").parse::<u64>().unwrap(), generation);
}
