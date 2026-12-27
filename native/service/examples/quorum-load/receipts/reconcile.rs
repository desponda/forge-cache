//! A second read-only observation for unresolved keys after the measured wave.
use super::{BATCH, Blob, Options, rpc, wave};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};
use tokio::time::{Instant as Deadline, timeout_at};
use tonic::{Code, transport::Channel};

// Leave the outer fixture timeout room to publish the measured results.
// Each RPC still uses the ordinary bounded reader and its byte oracle.
const REPORT_MARGIN: Duration = Duration::from_secs(1);

fn pending(accepted: &[usize], verified: &BTreeSet<usize>) -> Vec<usize> {
    accepted
        .iter()
        .copied()
        .filter(|index| !verified.contains(index))
        .collect()
}

pub(super) async fn run(
    options: &Options,
    blobs: &[Blob],
    accepted: &[Vec<usize>],
    measured: &BTreeSet<usize>,
    readers: &[Channel],
    ports: &[u16],
    run_started: Instant,
) -> Value {
    let started = Instant::now();
    let deadline = Deadline::from_std(run_started + (crate::RUN_LIMIT - REPORT_MARGIN));
    let mut recovered = 0;
    let mut unresolved = Vec::new();
    let mut rpc_calls = 0;
    let mut attempted_items = 0;
    let mut offered_items = 0;
    let mut by_client = Vec::new();
    for (client, lane) in accepted.iter().enumerate() {
        let remaining = pending(lane, measured);
        if remaining.is_empty() {
            continue;
        }
        offered_items += remaining.len();
        let mut endpoint = wave::Endpoint::with_capacity(remaining.len().div_ceil(BATCH));
        let mut verified = BTreeSet::new();
        let mut attempted = 0;

        // There is at most one RPC outstanding across all clients. Each
        // unresolved item is offered once, on its original cross-read port.
        for batch in remaining.chunks(BATCH) {
            if Deadline::now() >= deadline {
                break;
            }
            let items: Vec<_> = batch.iter().map(|&index| &blobs[index]).collect();
            let now = Instant::now();
            let observation = timeout_at(deadline, rpc::read(readers[client].clone(), &items))
                .await
                .unwrap_or(rpc::Observation {
                    transport: Code::DeadlineExceeded,
                    rpc_exhaustion: None,
                    items: None,
                    fatal: Some("reconciliation deadline before complete response"),
                });
            endpoint.record(
                wave::Slot {
                    ns: now.elapsed().as_nanos() as u64,
                    indices: batch.to_vec(),
                    outcome: observation,
                },
                &mut verified,
            );
            rpc_calls += 1;
            attempted += batch.len();
        }

        attempted_items += attempted;
        recovered += verified.len();
        let not_attempted = remaining.len() - attempted;
        unresolved.extend(
            remaining
                .into_iter()
                .filter(|index| !verified.contains(index)),
        );
        by_client.push(json!({
            "client": client,
            "not_attempted_items": not_attempted,
            "verified_ids": options.ids(&verified),
            "rpc": endpoint.report(ports[client]),
        }));
    }
    json!({
        "elapsed_ns": started.elapsed().as_nanos() as u64,
        "batch_items": BATCH,
        "rpc_calls": rpc_calls,
        "offered_items": offered_items,
        "attempted_items": attempted_items,
        "not_attempted_items": offered_items - attempted_items,
        "verified_items": recovered,
        "unreconciled_keys": unresolved.into_iter().map(|index| {
            json!({
                "id": options.first + index as u64,
                "sha256": blobs[index].digest.hash,
                "size_bytes": blobs[index].digest.size_bytes,
            })
        }).collect::<Vec<_>>(),
        "clients": by_client,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_only_plans_unverified_items_in_the_original_lane_order() {
        assert_eq!(
            pending(&[2, 4, 6, 8], &BTreeSet::from([2, 3, 6, 7])),
            [4, 8]
        );
        assert!(pending(&[2, 4], &BTreeSet::from([2, 4])).is_empty());
    }
}
