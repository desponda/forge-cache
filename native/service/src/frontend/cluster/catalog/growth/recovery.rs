//! Replace one lost owner without changing the address, bucket map or
//! bootstrap. After selection, traffic can publish against the new pin.
//! Only a forward recovery of that exact placement is safe.
use super::{
    Catalog, Config, CopyGoal, Epoch, Key, Members, Pacer, Result, Role, base_router, open, scan,
};
use std::sync::Arc;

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
async fn confirm_group(base: &Config, members: &Members, slot: usize) -> Result<()> {
    let group = slot / 3;
    let ports = members.ports(&base.groups)?;
    let expected = &members.ids[group * 3..group * 3 + 3];
    if Members::discover(&[ports[group]]).await?.ids != expected {
        return Err("storage member identity changed during owner recovery".into());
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
    let catalog = open(file, Role::CopyWorker).await?;
    let (cut, _) = catalog.repair_snapshot().await?;
    let current = &cut.epoch;
    let slot = select(&catalog.base, current, generation, port)?;
    let selected = current
        .routes
        .begin_replacement(&catalog.base, slot, old, new)?;
    confirm_group(&catalog.base, &selected.current, slot).await?;
    let admitted = catalog.advance(current, &selected, None).await?;
    recover(catalog, &admitted, slot, pace, None).await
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
    let catalog = open(file, Role::CopyWorker).await?;
    let (cut, _) = catalog.repair_snapshot().await?;
    let admitted = &cut.epoch;
    let slot = select(&catalog.base, admitted, generation, port)?;
    if admitted.routes.rebuilding() != Some(slot) || admitted.routes.current.ids[slot] != new {
        return Err("rebuild does not match the selected storage member".into());
    }
    confirm_group(&catalog.base, &admitted.routes.current, slot).await?;
    recover(
        catalog,
        admitted,
        slot,
        pace,
        (revision != 0).then_some(revision),
    )
    .await
}

async fn recover(
    catalog: Arc<Catalog>,
    admitted: &Epoch,
    slot: usize,
    pace: Pacer,
    takeover: Option<i64>,
) -> Result<()> {
    // Every attempt, including takeovers, starts from a new cut and
    // verifies the entire affected group. Never resume from a count.
    let worker = catalog.claim(admitted, takeover).await?;
    let barrier = catalog.snapshot(&[]).await?;
    if barrier.epoch.revision != admitted.revision {
        return Err("placement changed before owner recovery".into());
    }
    let router = base_router(catalog.clone())?;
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
    confirm_group(&catalog.base, &admitted.routes.current, slot).await?;
    let completed = admitted.routes.finish_replacement()?;
    catalog.advance(admitted, &completed, Some(worker)).await?;
    println!(
        "state=active generation={} covered={} scanned={} verified={checked} logical_bytes={bytes}",
        completed.current.generation, coverage.original, coverage.scanned
    );
    Ok(())
}
