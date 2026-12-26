//! Pair one fenced catalog accounting snapshot with pinned owner samples.
use super::{
    super::{Ports, capacity as owner_capacity, health},
    Role, growth,
    record::{MAX_ACTION_BYTES, MAX_ACTIONS, MAX_BLOBS, MAX_DEBT, Usage},
};
use serde_json::{Value, json};
use sha2::{Sha256, digest::Output};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const DEADLINE: Duration = Duration::from_secs(20);

pub(crate) async fn capacity(file: &str) -> Result<()> {
    let (complete, report) = tokio::time::timeout(DEADLINE, observe(file))
        .await
        .map_err(|_| "quorum-capacity exceeded its 20 second deadline")??;
    writeln!(io::stdout().lock(), "{report}")?;
    if !complete {
        return Err("one or more owners are fenced or lack a complete capacity observation".into());
    }
    Ok(())
}

async fn observe(file: &str) -> Result<(bool, Value)> {
    let catalog = growth::open(file, Role::Operator).await?;
    let start = catalog.snapshot(&[]).await?;
    let base = &catalog.base;
    let routes = &start.epoch.routes;
    let plan = health::plan(&routes.current, &base.groups, routes.next.as_ref())?;
    let mut readings = owner_capacity::probe_groups(&plan.ports, plan.ids).await?;
    let authoritative = &routes.current.ids;

    // Usage and (in two-copy mode) the repair count arrive in the same
    // linearizable transaction. Ordinary accounting writes may race these
    // owner samples, but a changed CONFIG invalidates all of them.
    let (end, repairs) = catalog.repair_snapshot().await?;
    if end.epoch.revision != start.epoch.revision {
        return Err("catalog placement changed during owner probes, retry quorum-capacity".into());
    }

    let mut complete = true;
    let destination = plan.destination.map(|(weight, buckets)| {
        let index = plan.current.weights().len();
        let (usable, group) = owner_group(
            index,
            plan.ports[index],
            weight,
            buckets,
            readings
                .pop()
                .expect("one capacity sample per prepared group"),
        );
        complete &= usable;
        group
    });
    let groups: Vec<_> = readings
        .into_iter()
        .zip(
            plan.current
                .weights()
                .iter()
                .copied()
                .zip(plan.current_buckets()),
        )
        .enumerate()
        .map(|(index, (readings, (weight, buckets)))| {
            let (usable, mut group) =
                owner_group(index, plan.ports[index], weight, buckets, readings);
            // Report the catalog pin, even if the disk is lost or a
            // different store now answers on the same port.
            for slot in 0..3 {
                let pin = authoritative[index * 3 + slot];
                group["owners"][slot]["expected_member"] =
                    json!(format!("{:x}", Output::<Sha256>::from(pin)));
            }
            complete &= usable;
            group
        })
        .collect();
    let (used, limit) = routes.replacement_budget();
    Ok((
        complete,
        json!({
            "schema": "forge-quorum-capacity-v1",
            "state": routes.state(),
            "revision": end.epoch.revision,
            "generation": routes.current.generation,
            "acks": if base.two_copy { 2 } else { 3 },
            "complete": complete,
            "catalog": catalog_quotas(end.usage, base.two_copy.then_some(repairs))?,
            "repair_admission": base.two_copy && destination.is_none(),
            "replacement_history": base.two_copy.then(|| quota(used, limit)).transpose()?,
            "groups": groups,
            "destination": destination,
        }),
    ))
}

fn quota(used: u64, limit: u64) -> Result<Value> {
    let remaining = limit
        .checked_sub(used)
        .ok_or("invalid catalog quota counter")?;
    Ok(json!({
        "used": used.to_string(),
        "limit": limit.to_string(),
        "remaining": remaining.to_string(),
    }))
}

fn catalog_quotas(usage: Usage, repairs: Option<u64>) -> Result<Value> {
    Ok(json!({
        "receipts": quota(usage.blobs, MAX_BLOBS)?,
        "actions": quota(usage.actions, MAX_ACTIONS)?,
        "action_bytes": quota(usage.action_bytes, MAX_ACTION_BYTES)?,
        "repairs": repairs.map(|used| quota(used, MAX_DEBT)).transpose()?,
    }))
}

fn owner_group(
    index: usize,
    ports: Ports,
    weight: u16,
    buckets: usize,
    readings: [owner_capacity::Reading; 3],
) -> (bool, Value) {
    let mut minima = Some((u64::MAX, u64::MAX));
    for reading in &readings {
        minima = minima
            .zip(reading.as_ref().ok())
            .and_then(|((payload, index), sample)| {
                if !sample.segment_writable {
                    return None;
                }
                Some((
                    payload.min(sample.payload_filesystem_available_bytes?),
                    index.min(sample.index_filesystem_available_bytes?),
                ))
            });
    }
    let mut group = owner_capacity::group(index, Some(ports), readings);
    group["weight"] = json!(weight);
    group["buckets"] = json!(buckets);
    group["filesystem_available_bytes"] = json!(minima.map(|(payload, index)| json!({
        "payload": payload.to_string(),
        "index": index.to_string(),
    })));
    (minima.is_some(), group)
}

#[cfg(test)]
mod tests;
