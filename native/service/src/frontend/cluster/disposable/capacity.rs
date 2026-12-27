//! Pinned owner observations for a fixed one-copy placement.
use super::super::{
    Frontend,
    capacity::{Reading, refusal, request_capacity},
    health::PROBE_LIMIT,
    placement::MAX_GROUPS,
};
use crate::{
    migration::Profile,
    wire::forge::migration::v1::{CapacityQuota, CapacityResponse},
};
use serde_json::{Value, json};
use std::error::Error;
use tokio::{
    task::JoinSet,
    time::{Instant, timeout_at},
};

pub(super) async fn report(owners: &[Frontend]) -> Result<Value, Box<dyn Error>> {
    if owners.is_empty() || owners.len() > MAX_GROUPS || !owners.len().is_power_of_two() {
        return Err("expected 1, 2, 4 or 8 disposable owners".into());
    }
    let deadline = Instant::now() + PROBE_LIMIT;
    let mut pending = JoinSet::new();
    for (slot, owner) in owners.iter().cloned().enumerate() {
        pending.spawn(async move {
            let reading = timeout_at(deadline, async {
                let pin = owner.replica.as_ref().ok_or("identity_mismatch")?;
                // This CLI has at most eight waiters. Charge the same unary
                // slots as ordinary owner calls and include queueing in the deadline.
                let permit = owner
                    .unary
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| "busy")?;
                let channel = owner.dispatch(permit).map_err(refusal)?;
                request_capacity(channel, pin, Profile::Standard).await
            })
            .await
            .unwrap_or(Err("timeout"));
            (slot, reading)
        });
    }

    let mut readings = vec![Err("timeout"); owners.len()];
    while let Some(result) = pending.join_next().await {
        let (slot, reading) = result?;
        readings[slot] = reading;
    }
    Ok(render(&readings))
}

fn render(readings: &[Reading]) -> Value {
    let observed = readings.iter().filter(|reading| reading.is_ok()).count();
    // Completeness is reply coverage. Writability and optional file
    // observations are independent.
    let complete = observed == readings.len();
    let total = |sample: fn(&CapacityResponse) -> Option<u64>| {
        // An incomplete measurement has no aggregate value. Sum individual
        // u64 counters in u128 so this bounded roster cannot overflow.
        readings
            .iter()
            .try_fold(0u128, |sum, reading| {
                Some(sum + u128::from(sample(reading.as_ref().ok()?)?))
            })
            .map(|value| value.to_string())
    };
    let owners: Vec<_> = readings
        .iter()
        .enumerate()
        .map(|(slot, reading)| match reading {
            Ok(sample) => json!({
                "slot": slot,
                "status": if sample.segment_writable { "ok" } else { "write_fenced" },
                "capacity": owner_capacity(sample),
            }),
            Err(status) => json!({ "slot": slot, "status": status, "capacity": null }),
        })
        .collect();
    json!({
        "schema": "forge-disposable-capacity-v1",
        "copies": 1,
        "complete": complete,
        "observed_owners": observed,
        "owners": owners,
        "totals": {
            "indexed_chunk_bytes": total(|sample| sample.indexed_chunk_bytes),
            "payload_allocated_bytes": total(|sample| sample.payload_allocated_bytes),
            "index_allocated_bytes": total(|sample| sample.index_allocated_bytes),
        },
    })
}

fn owner_capacity(sample: &CapacityResponse) -> Value {
    let quota = |quota: &Option<CapacityQuota>| {
        quota.as_ref().map(|quota| {
            json!({
                "used": quota.used.to_string(),
                "limit": quota.limit.to_string(),
                "remaining": quota.remaining.to_string(),
            })
        })
    };
    let bytes = |size: Option<u64>| size.map(|size| size.to_string());
    json!({
        "bytes": quota(&sample.bytes),
        "objects": quota(&sample.objects),
        "parts": quota(&sample.parts),
        "committed_end_bytes": sample.committed_end_bytes.to_string(),
        "reserved_tail_bytes": sample.reserved_tail_bytes.to_string(),
        "action_result_bytes": sample.action_result_bytes.to_string(),
        "segment_writable": sample.segment_writable,
        "indexed_chunk_bytes": bytes(sample.indexed_chunk_bytes),
        "payload_file_bytes": bytes(sample.payload_file_bytes),
        "payload_allocated_bytes": bytes(sample.payload_allocated_bytes),
        "index_file_bytes": bytes(sample.index_file_bytes),
        "index_allocated_bytes": bytes(sample.index_allocated_bytes),
        "payload_filesystem_available_bytes": bytes(sample.payload_filesystem_available_bytes),
        "index_filesystem_available_bytes": bytes(sample.index_filesystem_available_bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(allocated: Option<u64>) -> CapacityResponse {
        CapacityResponse {
            bytes: Some(CapacityQuota {
                used: 5,
                limit: 10,
                remaining: 5,
            }),
            objects: Some(CapacityQuota {
                used: 1,
                limit: 10,
                remaining: 9,
            }),
            parts: Some(CapacityQuota {
                used: 1,
                limit: 10,
                remaining: 9,
            }),
            committed_end_bytes: 5,
            indexed_chunk_bytes: Some(4),
            segment_writable: true,
            payload_allocated_bytes: allocated,
            index_allocated_bytes: Some(0),
            ..CapacityResponse::default()
        }
    }

    #[test]
    fn sums_complete_observations_exactly_without_mixing_allocations() {
        let value = render(&[Ok(sample(Some(u64::MAX))), Ok(sample(Some(1)))]);
        assert_eq!(value["complete"], true);
        assert_eq!(value["copies"], 1);
        assert_eq!(value["observed_owners"], 2);
        assert_eq!(
            value["totals"],
            json!({
                "indexed_chunk_bytes": "8",
                "payload_allocated_bytes": "18446744073709551616",
                "index_allocated_bytes": "0",
            })
        );
        assert_eq!(value["owners"][0]["capacity"]["bytes"]["remaining"], "5");
    }

    #[test]
    fn partial_and_faulted_owners_never_supply_zero_or_aggregate_bytes() {
        let value = render(&[Ok(sample(Some(0))), Err("identity_mismatch")]);
        assert_eq!(value["complete"], false);
        assert_eq!(value["observed_owners"], 1);
        assert_eq!(
            value["owners"][0]["capacity"]["payload_allocated_bytes"],
            "0"
        );
        assert_eq!(
            value["owners"][1],
            json!({
                "slot": 1, "status": "identity_mismatch", "capacity": null,
            })
        );
        assert_eq!(
            value["totals"],
            json!({
                "indexed_chunk_bytes": null,
                "payload_allocated_bytes": null,
                "index_allocated_bytes": null,
            })
        );
    }

    #[test]
    fn a_fenced_owner_reports_usage_and_preserves_unknown_allocation() {
        let mut fenced = sample(None);
        fenced.segment_writable = false;
        let value = render(&[Ok(fenced)]);
        assert_eq!(value["complete"], true);
        assert_eq!(value["owners"][0]["status"], "write_fenced");
        assert_eq!(value["owners"][0]["capacity"]["segment_writable"], false);
        assert_eq!(value["totals"]["payload_allocated_bytes"], Value::Null);
        assert_eq!(value["totals"]["index_allocated_bytes"], "0");
    }
}
