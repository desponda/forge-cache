//! Two-stage withdrawal. A durable mark closes admission of new references,
//! allowing one pinned scan of all previously admitted actions. A later
//! offline sweep must establish fresh absence under a stopped owner lock.
use super::{
    Catalog, Role, growth, inventory,
    operations::Snapshot,
    reclaim::Source,
    record::{self, Key},
    routes::Candidate,
    routing::Epoch,
};
use growth::RETIREMENT_GRACE_SECONDS;
use request::Operation;
use std::{
    error::Error,
    future::Future,
    io::{self, Write},
    time::Duration,
};

mod disk;
mod request;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Read all receipt and ticket pairs under the same configuration compare.
/// For a marked cohort, authenticate the exact immutable receipt revisions.
/// For a sweep, both namespaces must be empty for every target.
async fn check(
    catalog: &Catalog,
    epoch: &Epoch,
    items: impl Iterator<Item = (Key, u64)>,
    expected: Option<&[Candidate]>,
) -> Result<Snapshot> {
    let keys: Vec<_> = items
        .flat_map(|(k, n)| [record::object_key(k, n), record::ticket(k, n)])
        .collect();
    let snapshot = catalog.snapshot(&keys).await?;
    if snapshot.epoch.revision != epoch.revision || snapshot.epoch.bytes != epoch.bytes {
        return Err("placement changed during receipt maintenance".into());
    }
    if let Some(candidates) = expected {
        if snapshot.usage.blobs < candidates.len() as u64
            || snapshot.rows.len() != 2 * candidates.len()
        {
            return Err("receipt accounting disagrees with the selected cohort".into());
        }
        for (pair, &(_, _, created)) in snapshot.rows.as_chunks::<2>().0.iter().zip(candidates) {
            let row = pair[0]
                .as_ref()
                .ok_or("selected receipt no longer exists")?;
            if row.created != created
                || row.revision != created
                || row.version != 1
                || record::open(&row.key, &row.value)? != catalog.fingerprint
            {
                return Err("receipt differs from the selected revision".into());
            }
            if pair[1].is_some() {
                return Err("a selected receipt still needs repair".into());
            }
        }
    } else if snapshot.rows.iter().any(Option::is_some) {
        return Err("sweep requires every receipt and repair ticket to be absent".into());
    }
    Ok(snapshot)
}

// The action revision fences the dependency scan. The modified
// receipt lanes independently fence the refunded capacity.
#[derive(Clone, Copy)]
pub(super) struct Retirement<'a> {
    pub(super) usage: record::Usage,
    pub(super) revision: i64,
    pub(super) credits: Option<&'a super::credits::Credits>,
}

async fn change(catalog: &Catalog, epoch: &Epoch, keys: &[Candidate], retire: bool) -> Result<()> {
    let after = if retire {
        epoch.routes.clear_turnover()?
    } else {
        epoch.routes.mark_turnover(keys.to_vec())?
    };
    let bytes = after.encode(&catalog.base)?;
    for _ in 0..8 {
        let state = check(
            catalog,
            epoch,
            keys.iter().map(|&(k, n, _)| (k, n)),
            Some(keys),
        )
        .await?;
        let debit = if retire {
            let mut usage = state.usage;
            usage.blobs = usage
                .blobs
                .checked_sub(keys.len() as u64)
                .ok_or("missing receipt usage")?;
            Some(Retirement {
                usage,
                revision: state.revision,
                credits: state.credits.as_deref(),
            })
        } else {
            None
        };
        // Only a definite compare failure permits a fresh accounting read.
        // A transport error can follow a committed withdrawal.
        if catalog
            .client
            .turnover(epoch, bytes.clone(), keys, debit)
            .await?
        {
            return Ok(());
        }
        if !retire {
            break;
        }
    }
    Err("receipt transaction lost its comparison, inspect quorum-status before retrying".into())
}

async fn confirm_mark(catalog: &Catalog, epoch: &Epoch) -> Result<Snapshot> {
    let cohort = epoch.routes.marked();
    check(
        catalog,
        epoch,
        cohort.iter().map(|&(key, size, _)| (key, size)),
        Some(cohort),
    )
    .await
}

pub(super) async fn retire_after(
    catalog: &Catalog,
    epoch: &Epoch,
    grace: impl Future<Output = ()>,
) -> Result<usize> {
    if !epoch.routes.protected_turnover() || epoch.routes.marked().is_empty() {
        return Err("grace requires a protected mark".into());
    }
    // Drop the snapshot before waiting. Never hold a transaction, owner
    // lease or request permit while the previous action hits drain.
    confirm_mark(catalog, epoch).await?;
    grace.await;
    finish_retirement(catalog, epoch).await
}

async fn finish_retirement(catalog: &Catalog, epoch: &Epoch) -> Result<usize> {
    let cohort = epoch.routes.marked();
    if cohort.is_empty() {
        return Err("retirement requires an active mark".into());
    }
    // Capture a new action scan cut. A cancelled or re-created mark can
    // never inherit the first attempt's wait, even for the same digests.
    let snapshot = confirm_mark(catalog, epoch).await?;
    tokio::time::timeout(
        Duration::from_secs(300),
        inventory::ensure_unreferenced(catalog, &snapshot, cohort),
    )
    .await
    .map_err(|_| "action scan timed out, mark remains active")??;
    change(catalog, epoch, cohort, true).await?;
    Ok(cohort.len())
}

async fn sweep(
    catalog: &Catalog,
    epoch: &Epoch,
    port: u16,
    directory: &str,
    items: &[(Key, u64)],
) -> Result<(usize, u64)> {
    let next = epoch.routes.barrier()?;
    let source = Source::member(catalog, epoch, port)?;
    let mut owner = crate::existing_store(directory)?;
    if owner.member_id()? != Some(source.pin()) {
        return Err("sweep requires the current pinned owner volume".into());
    }
    source.survivors().await?;
    check(catalog, epoch, items.iter().copied(), None).await?;
    let present = disk::inspect(&mut owner, items)?;
    source.survivors().await?;
    // No publication admitted after this fence can count an acknowledgement
    // from the locked volume. If the other two owners accept a fresh upload
    // after the absence read, their transaction must create a repair ticket.
    let barrier = catalog.advance(epoch, &next, None).await?;
    check(catalog, &barrier, items.iter().copied(), None).await?;
    #[cfg(all(feature = "guest-lab", target_os = "linux"))]
    pause_after_absence(barrier.revision)?;
    let trimmed = disk::apply(&mut owner, &present)
        .map_err(|e| format!("sweep may have removed objects, recheck status and retry: {e}"))?;
    Ok((present.len(), trimmed))
}

async fn sweep_large(
    catalog: &Catalog,
    epoch: &Epoch,
    port: u16,
    directory: &str,
    items: &[(Key, u64)],
) -> Result<(usize, u64)> {
    use forge_service::store::LargeRetirement;
    let next = epoch.routes.large_barrier()?;
    let source = Source::member(catalog, epoch, port)?;
    source.check_large_items(catalog, items)?;
    source.large_survivors().await?;
    check(catalog, epoch, items.iter().copied(), None).await?;
    // Keep the exclusive lease through the publication barrier. Recheck
    // availability after the full owner audit, which can be expensive.
    let plan = LargeRetirement::inspect(
        std::path::Path::new(directory),
        source.pin(),
        crate::limit("FORGE_MAX_BYTES", 1 << 30)?,
        crate::limit("FORGE_MAX_OBJECTS", 65536)?,
        crate::limit("FORGE_MAX_PARTS", 262144)?,
        items,
    )?;
    source.large_survivors().await?;
    let barrier = catalog.advance(epoch, &next, None).await?;
    check(catalog, &barrier, items.iter().copied(), None).await?;
    #[cfg(all(feature = "guest-lab", target_os = "linux"))]
    pause_after_absence(barrier.revision)?;
    plan.apply().map_err(|e| {
        format!("large sweep may have committed, recheck status and reopen: {e}").into()
    })
}

// The private integration drill passes a connected Unix socket as stdin.
// A lost controller or malformed reply aborts before any owner deletion.
#[cfg(all(feature = "guest-lab", target_os = "linux"))]
fn pause_after_absence(revision: i64) -> io::Result<()> {
    use std::{io::Read as _, os::unix::net::UnixStream};

    match std::env::var_os("FORGE_TEST_SWEEP_POST_ABSENCE").as_deref() {
        None => return Ok(()),
        Some(value) if value == "1" => {}
        _ => return Err(io::Error::other("invalid sweep drill gate")),
    }
    let mut gate = UnixStream::from(rustix::io::dup(io::stdin())?);
    let limit = Some(Duration::from_secs(15));
    gate.set_write_timeout(limit)?;
    gate.set_read_timeout(limit)?;
    gate.write_all(&revision.to_be_bytes())?;
    let mut release = [0];
    gate.read_exact(&mut release)?;
    if release != *b"R" {
        return Err(io::Error::other("invalid sweep drill release"));
    }
    Ok(())
}

pub(crate) async fn run(sweeping: bool, args: &[String]) -> Result<()> {
    run_profile(sweeping, args, Role::Operator).await
}

pub(crate) async fn run_large(args: &[String]) -> Result<()> {
    run_profile(false, args, Role::LargeTurnover).await
}

pub(crate) async fn run_large_sweep(args: &[String]) -> Result<()> {
    run_profile(true, args, Role::LargeTurnover).await
}

async fn run_profile(sweeping: bool, args: &[String], role: Role) -> Result<()> {
    let large = role == Role::LargeTurnover;
    if !sweeping
        && let [verb, file, limit] = args
        && matches!(verb.as_str(), "candidates" | "plan")
    {
        return inventory::candidates(file, limit, verb == "plan", large).await;
    }
    let request = if large && sweeping {
        request::parse_large_sweep(args)?
    } else if large {
        request::parse_large(args)?
    } else {
        request::parse(sweeping, args)?
    };
    let catalog = growth::open(request.file, role).await?;
    if large && !catalog.large() {
        return Err("large receipt turnover requires a shared large catalog".into());
    }
    let (snapshot, _) = catalog.repair_snapshot().await?;
    let epoch = &snapshot.epoch;
    if !catalog.base.two_copy
        || epoch.routes.next.is_some()
        || epoch.routes.rebuilding().is_some()
        || request.generation != epoch.routes.current.generation
        || request.revision != epoch.revision
    {
        return Err("expected the current active two-ack generation and CONFIG revision".into());
    }
    if large && !epoch.routes.protected_turnover() && !matches!(&request.op, Operation::Protect) {
        return Err("large receipt turnover requires protection before changing a mark".into());
    }
    let result = match request.op {
        Operation::Enable => {
            catalog
                .advance(epoch, &epoch.routes.enable_turnover()?, None)
                .await?;
            "enabled".to_string()
        }
        Operation::Protect => {
            catalog
                .advance(epoch, &epoch.routes.protect_turnover()?, None)
                .await?;
            format!("protected grace_seconds={RETIREMENT_GRACE_SECONDS}")
        }
        Operation::Cancel => {
            catalog
                .advance(epoch, &epoch.routes.clear_turnover()?, None)
                .await?;
            "cancelled".to_string()
        }
        Operation::Mark(keys) => {
            change(&catalog, epoch, &keys, false).await?;
            format!("marked={}", keys.len())
        }
        Operation::Retire => {
            let count = if large || epoch.routes.protected_turnover() {
                // Construct the monotonic timer only after confirming the mark.
                retire_after(&catalog, epoch, async {
                    tokio::time::sleep(Duration::from_secs(RETIREMENT_GRACE_SECONDS)).await;
                })
                .await?
            } else {
                finish_retirement(&catalog, epoch).await?
            };
            format!("retired={count}")
        }
        Operation::Sweep {
            port,
            directory,
            items,
        } => {
            let (removed, trimmed) = if large {
                sweep_large(&catalog, epoch, port, directory, &items).await?
            } else {
                sweep(&catalog, epoch, port, directory, &items).await?
            };
            format!("removed={removed} trimmed_bytes={trimmed}")
        }
    };
    writeln!(io::stdout().lock(), "{result}")?;
    Ok(())
}
