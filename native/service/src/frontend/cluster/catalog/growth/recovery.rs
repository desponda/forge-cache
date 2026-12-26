//! Replace one lost owner without changing the address, bucket map or
//! bootstrap. After selection, traffic can publish against the new pin.
//! Only a forward recovery of that exact placement is safe.
use super::{
    Catalog, Config, CopyGoal, Epoch, Key, Members, Pacer, Result, Role, base_router, open, scan,
};
use crate::{
    frontend::{
        cluster::{capacity, connect, health, members::check_large_pin},
        spool_lease::SpoolLease,
    },
    migration::Profile,
    wire::forge::migration::v1::CapacityResponse,
};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Candidate {
    Fresh,
    Selected,
}

fn confirm_candidate(reading: &CapacityResponse, candidate: Candidate) -> Result<()> {
    if matches!(candidate, Candidate::Fresh)
        && (reading.payload_file_bytes != Some(0)
            || reading.committed_end_bytes != 0
            || reading.reserved_tail_bytes != 0
            || reading.action_result_bytes != 0
            || [
                reading.bytes.as_ref(),
                reading.objects.as_ref(),
                reading.parts.as_ref(),
            ]
            .into_iter()
            .any(|quota| quota.is_none_or(|quota| quota.used != 0)))
    {
        return Err("large replacement candidate must have an empty payload and inventory".into());
    }
    Ok(())
}

fn select(base: &Config, epoch: &Epoch, generation: u64, port: u16) -> Result<usize> {
    if !base.two_copy || epoch.routes.next.is_some() {
        return Err("owner recovery requires two acknowledgements and no pending append".into());
    }
    let current = &epoch.routes.current;
    if current.generation != generation {
        return Err("expected generation differs from the published placement".into());
    }
    current
        .ports(&base.groups)?
        .into_iter()
        .flatten()
        .position(|p| p == port)
        .ok_or_else(|| "owner port is not in this placement".into())
}

// Unrelated groups need not be available. A caller-supplied identity
// alone is never proof that a candidate or either survivor is serving.
async fn confirm_group(
    base: &Config,
    members: &Members,
    slot: usize,
    candidate: Candidate,
) -> Result<()> {
    let group = slot / 3;
    let ports = members.ports(&base.groups)?;
    let expected = &members.ids[group * 3..group * 3 + 3];
    if !base.members.large {
        if Members::discover(&[ports[group]]).await?.ids != expected {
            return Err("storage member identity changed during owner recovery".into());
        }
        return Ok(());
    }
    if !members.large {
        return Err("large recovery requires the original large owner profile".into());
    }

    // The proposed route substitutes only the selected pin. Verify all
    // three endpoints against that route, including both original survivors,
    // without rediscovering a new identity on any port.
    let ports = ports[group];
    let mut peers = connect(vec![ports])?;
    for (member, (peer, identity)) in peers[0].iter_mut().zip(expected).enumerate() {
        peer.replica = Some(health::owner_pin(identity, Profile::Large));
        check_large_pin(peer)
            .await
            .map_err(|error| format!("large recovery owner {}: {error}", ports[member]))?;
    }

    // The pinned inventory RPC validates profile, identity, quota fields
    // and completion. Its candidate reading is independent of the other
    // owners' inventories, so their occupied pages cannot hide its data.
    let mut readings = capacity::probe_groups(
        &[ports],
        expected,
        Profile::Large,
        capacity::Probe::Recovery,
    )
    .await?;
    let readings = readings
        .pop()
        .ok_or("missing large recovery inventory group")?;
    for (member, reading) in readings.into_iter().enumerate() {
        let reading = reading
            .map_err(|error| format!("large recovery inventory at {}: {error}", ports[member]))?;
        if !reading.segment_writable {
            return Err(format!(
                "large recovery owner {} has a fenced segment",
                ports[member]
            )
            .into());
        }
        if member == slot % 3 {
            confirm_candidate(&reading, candidate)?;
        }
    }
    Ok(())
}

fn check_request(generation: u64, port: u16, new: Key) -> Result<()> {
    if generation == 0 || port == 0 || new == [0; 32] {
        return Err(
            "expected positive generation, nonzero owner port and nonzero member identity".into(),
        );
    }
    Ok(())
}

pub(crate) async fn replace(
    file: &str,
    generation: u64,
    port: u16,
    old: Key,
    new: Key,
) -> Result<()> {
    check_request(generation, port, new)?;
    if old == new || old == [0; 32] {
        return Err("expected distinct nonzero old and new member identities".into());
    }
    let pace = Pacer::configured()?;
    let catalog = open(file, Role::RecoveryWorker).await?;
    let spool = super::super::large::copy_spool(&catalog.base)?;
    let (cut, _) = catalog.repair_snapshot().await?;
    let current = &cut.epoch;
    let slot = select(&catalog.base, current, generation, port)?;
    let selected = current
        .routes
        .begin_replacement(&catalog.base, slot, old, new)?;
    confirm_group(&catalog.base, &selected.current, slot, Candidate::Fresh).await?;
    let admitted = catalog.advance(current, &selected, None).await?;
    recover(catalog, &admitted, slot, pace, None, spool).await
}

pub(crate) async fn rebuild(
    file: &str,
    generation: u64,
    port: u16,
    new: Key,
    revision: i64,
) -> Result<()> {
    check_request(generation, port, new)?;
    if revision < 0 {
        return Err("expected a nonnegative worker revision".into());
    }
    let pace = Pacer::configured()?;
    let catalog = open(file, Role::RecoveryWorker).await?;
    let spool = super::super::large::copy_spool(&catalog.base)?;
    let (cut, _) = catalog.repair_snapshot().await?;
    let admitted = &cut.epoch;
    let slot = select(&catalog.base, admitted, generation, port)?;
    if admitted.routes.rebuilding() != Some(slot) || admitted.routes.current.ids[slot] != new {
        return Err("rebuild does not match the selected storage member".into());
    }
    confirm_group(
        &catalog.base,
        &admitted.routes.current,
        slot,
        Candidate::Selected,
    )
    .await?;
    recover(
        catalog,
        admitted,
        slot,
        pace,
        (revision != 0).then_some(revision),
        spool,
    )
    .await
}

async fn recover(
    catalog: Arc<Catalog>,
    admitted: &Epoch,
    slot: usize,
    pace: Pacer,
    takeover: Option<i64>,
    spool: Option<SpoolLease>,
) -> Result<()> {
    // Every attempt, including takeovers, starts from a new cut and
    // verifies the entire affected group. Never resume from a count.
    let worker = catalog.claim(admitted, takeover).await?;
    let barrier = catalog.snapshot(&[]).await?;
    if barrier.epoch.revision != admitted.revision {
        return Err("placement changed before owner recovery".into());
    }
    let mut router = base_router(catalog.clone())?;
    router.spool = spool;
    let (current, revision) = router.routed()?;
    if revision != admitted.revision {
        return Err("owner recovery lost the selected placement".into());
    }
    let (coverage, checked, bytes) = scan(
        &catalog,
        &barrier,
        worker,
        pace,
        &current,
        CopyGoal::Rebuild(slot),
    )
    .await?;
    confirm_group(
        &catalog.base,
        &admitted.routes.current,
        slot,
        Candidate::Selected,
    )
    .await?;
    let completed = admitted.routes.finish_replacement()?;
    catalog.advance(admitted, &completed, Some(worker)).await?;
    println!(
        "state=active generation={} covered={} scanned={} verified={checked} logical_bytes={bytes}",
        completed.current.generation, coverage.original, coverage.scanned
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge::migration::v1::CapacityQuota;

    fn empty_candidate() -> CapacityResponse {
        let quota = CapacityQuota {
            limit: 1024,
            used: 0,
            remaining: 1024,
        };
        CapacityResponse {
            bytes: Some(quota),
            objects: Some(quota),
            parts: Some(quota),
            payload_file_bytes: Some(0),
            segment_writable: true,
            ..Default::default()
        }
    }

    #[test]
    fn initial_selection_requires_empty_candidate_and_resume_accepts_existing_data() {
        let empty = empty_candidate();
        assert!(confirm_candidate(&empty, Candidate::Fresh).is_ok());
        for nonempty in [
            CapacityResponse {
                payload_file_bytes: Some(1),
                ..empty
            },
            CapacityResponse {
                reserved_tail_bytes: 1,
                ..empty
            },
            CapacityResponse {
                action_result_bytes: 1,
                ..empty
            },
            CapacityResponse {
                objects: Some(CapacityQuota {
                    limit: 1024,
                    used: 1,
                    remaining: 1023,
                }),
                ..empty
            },
        ] {
            assert!(confirm_candidate(&nonempty, Candidate::Fresh).is_err());
            assert!(confirm_candidate(&nonempty, Candidate::Selected).is_ok());
        }
        let unknown_file = CapacityResponse {
            payload_file_bytes: None,
            ..empty
        };
        assert!(confirm_candidate(&unknown_file, Candidate::Fresh).is_err());
        let unknown_parts = CapacityResponse {
            parts: None,
            ..empty
        };
        assert!(confirm_candidate(&unknown_parts, Candidate::Fresh).is_err());
    }
}
