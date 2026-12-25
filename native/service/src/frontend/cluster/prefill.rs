//! Best-effort warm copy. Membership and client routing stay untouched.
//! A stopped, exhaustive reconciliation is the only publication path.
use super::{
    Frontend, Placement, Ports,
    availability::transient,
    growth::Batch,
    layout,
    members::{Members, lock},
    read_layout,
    stream::read_peer,
};
use crate::{
    Store, existing_store, open_store,
    wire::forge::migration::v1::{Entry, ListRequest, migration_client::MigrationClient},
};
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs::{self, File},
    io::{Read, Write},
    path::Path,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const MARKER: &str = "prefill.v1";
const COPY_BYTE_LIMIT: u64 = 1 << 30;

pub(super) struct Stage {
    previous: [u8; 32],
    ports: Ports,
    weight: u16,
}

impl Stage {
    pub(super) fn new(
        members: &Members,
        base: &[Ports],
        ports: Ports,
        weight: u16,
    ) -> Result<Self> {
        let previous = Sha256::digest(members.encode(base)?).into();
        let old = members.ports(base)?;
        if old.len() >= 8
            || !(1..=256).contains(&weight)
            || old.iter().flatten().any(|p| ports.contains(p))
        {
            return Err("unsupported addition or duplicate member port".into());
        }
        Ok(Self {
            previous,
            ports,
            weight,
        })
    }

    // Bind the complete ordered set. Never adopt a populated destination
    // just because its contents happen to match the expected partition.
    pub(super) fn open(&self, paths: [&str; 3], initialize: bool) -> Result<Vec<Store>> {
        let mut proof = Sha256::new()
            .chain_update(b"forge-prefill-v1\0")
            .chain_update(self.previous)
            .chain_update(self.weight.to_le_bytes());
        for port in self.ports {
            proof.update(port.to_le_bytes());
        }
        let mut targets = Vec::new();
        let mut fresh = initialize;
        for path in paths {
            if !fs::symlink_metadata(path)?.is_dir() {
                return Err("invalid staging directory".into());
            }
            fresh &= fs::read_dir(path)?.next().is_none();
        }
        for path in paths {
            let (store, id) = if fresh {
                let mut db = open_store(path)?;
                let id = db.ensure_member_id()?;
                (db, id)
            } else {
                let db = existing_store(path)?;
                let id = db.member_id()?.ok_or("unassigned stage")?;
                (db, id)
            };
            proof.update(id);
            targets.push(store);
        }
        let proof = proof.finalize();
        for dir in paths {
            let path = Path::new(dir).join(MARKER);
            if fresh {
                let mut file = File::create_new(path)?;
                file.write_all(&proof)?;
                file.sync_all()?;
            } else {
                if !path.symlink_metadata()?.is_file() {
                    return Err("missing stage identity".into());
                }
                let file = File::open(path)?;
                let mut buf = Vec::new();
                (&file).take(33).read_to_end(&mut buf)?;
                if buf != proof[..] {
                    return Err("stale or reordered stage".into());
                }
                file.sync_all()?;
            }
            super::rebuild::sync_target(Path::new(dir))?;
        }
        Ok(targets)
    }
}

pub(super) fn complete(targets: &[Store], key: [u8; 32], size: u64) -> Result<bool> {
    for target in targets {
        if !target.contains(key, size)? {
            return Ok(false);
        }
    }
    Ok(true)
}

// An advisory cursor never affects offline verification. A torn or lost
// record only repeats work. Bind progress to a specific staged identity.
const CURSOR: &str = "prefill.cursor";
fn resume(dir: &Path, id: [u8; 32]) -> Result<(usize, Option<[u8; 32]>)> {
    let path = dir.join(CURSOR);
    if !path.try_exists()? {
        return Ok((0, None));
    }
    if !path.symlink_metadata()?.is_file() {
        return Err("invalid cursor file".into());
    }
    let mut bytes = Vec::new();
    File::open(path)?.take(66).read_to_end(&mut bytes)?;
    if bytes.len() != 65
        || Sha256::new()
            .chain_update(id)
            .chain_update(&bytes[..33])
            .finalize()[..]
            != bytes[33..]
    {
        return Ok((0, None));
    }
    Ok((usize::from(bytes[0]), Some(bytes[1..33].try_into()?)))
}

fn checkpoint(dir: &Path, id: [u8; 32], next: Option<(usize, [u8; 32])>) -> Result<()> {
    let path = dir.join(CURSOR);
    if let Some((i, key)) = next {
        let mut bytes = vec![u8::try_from(i)?];
        bytes.extend(key);
        let checksum = Sha256::new()
            .chain_update(id)
            .chain_update(&bytes)
            .finalize();
        bytes.extend(checksum);
        let pending = dir.join("prefill.cursor.pending");
        if pending.try_exists()? {
            fs::remove_file(&pending)?;
        }
        let mut file = File::create_new(&pending)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(pending, path)?;
    } else if path.try_exists()? {
        fs::remove_file(path)?;
    }
    File::open(dir)?.sync_all()?;
    Ok(())
}

// Charge logical input bytes before dispatch and leave at most one
// object of burst. Idle time never accumulates extra credit.
pub(super) struct Pacer {
    next: tokio::time::Instant,
    rate: u64,
}

impl Pacer {
    pub(super) fn configured() -> Result<Self> {
        let rate = crate::limit("FORGE_PREFILL_MIB_PER_SECOND", 64)?;
        if !(1..=4096).contains(&rate) {
            return Err("prefill rate must be 1..4096 MiB/s".into());
        }
        Ok(Self {
            next: tokio::time::Instant::now(),
            rate: rate << 20,
        })
    }
    pub(super) fn schedule(
        &mut self,
        now: tokio::time::Instant,
        bytes: u64,
    ) -> tokio::time::Instant {
        let start = self.next.max(now);
        let nanos = (bytes * 1_000_000_000).div_ceil(self.rate);
        self.next = start + Duration::from_nanos(nanos);
        start
    }
}

enum Source {
    Complete,
    Resume([u8; 32]),
    Deferred,
}

struct CopyJob {
    targets: Vec<Store>,
    current: Placement,
    next: Placement,
    remaining: u64,
    pages: u64,
    pace: Pacer,
    bytes: u64,
}

struct PlannedPage {
    copies: Vec<([u8; 32], u64)>,
    end: Result<Option<[u8; 32]>>,
}

impl CopyJob {
    fn plan_page(
        &self,
        group: usize,
        mut cursor: Option<[u8; 32]>,
        entries: &[Entry],
    ) -> PlannedPage {
        let mut copies = Vec::new();
        let mut indexes: Vec<_> = self.targets.iter().map(|store| (store, None)).collect();
        let mut remaining = self.remaining;
        let mut bytes = self.bytes;
        let end = (|| {
            'entries: for entry in entries {
                let key: [u8; 32] = entry.digest.as_slice().try_into()?;
                if cursor.is_some_and(|prev| prev >= key)
                    || !(1..=OBJECT_LIMIT as u64).contains(&entry.size)
                {
                    return Err("invalid migration entry".into());
                }
                cursor = Some(key);
                if self.current.route(&key) != group
                    || self.next.route(&key) != self.current.weights().len()
                {
                    continue;
                }
                for (store, index) in &mut indexes {
                    let index = match index {
                        Some(index) => index,
                        None => index.insert(store.presence_index()?),
                    };
                    if !index.contains(key, entry.size)? {
                        copies.push((key, entry.size));
                        remaining -= 1;
                        bytes += entry.size;
                        if remaining == 0 || bytes >= COPY_BYTE_LIMIT {
                            break 'entries;
                        }
                        // Match complete()'s short circuit. Later targets
                        // need no probe once this entry requires a copy.
                        continue 'entries;
                    }
                }
            }
            Ok(cursor)
        })();
        PlannedPage { copies, end }
    }

    async fn source(
        &mut self,
        peer: &Frontend,
        group: usize,
        cursor: Option<[u8; 32]>,
        defer: bool,
    ) -> Result<Source> {
        let mut batch = Batch::default();
        let result = self.copy_pages(peer, group, cursor, &mut batch).await;
        // Only a remote availability error may skip a source. In particular
        // a failed local flush must never be retried on the same store.
        let outcome = match result {
            Ok(Some(key)) => Source::Resume(key),
            Ok(None) => Source::Complete,
            Err(error) if defer && error.downcast_ref::<tonic::Status>().is_some_and(transient) => {
                Source::Deferred
            }
            Err(error) => return Err(error),
        };
        batch.flush(&mut self.targets)?;
        Ok(outcome)
    }

    async fn copy_pages(
        &mut self,
        peer: &Frontend,
        group: usize,
        mut cursor: Option<[u8; 32]>,
        batch: &mut Batch,
    ) -> Result<Option<[u8; 32]>> {
        loop {
            let request = ListRequest {
                after: cursor.map_or_else(Vec::new, |key: [u8; 32]| key.to_vec()),
            };
            let resumed = self.pages == 0 && !request.after.is_empty();
            let page = crate::frontend::forward_until(
                MigrationClient::new(peer.unary_channel()?)
                    .max_decoding_message_size(8192)
                    .list_cas(request),
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await?
            .into_inner();
            if page.entries.len() > 128 || (page.more && page.entries.len() != 128) {
                return Err("invalid migration page length".into());
            }
            if resumed {
                // Report only the continuation, never the object's identity.
                eprintln!("prefill resumed from checkpoint");
            }
            self.pages += 1;
            // A page is strictly increasing, and earlier copies can only
            // admit their own keys. Thus a copy cannot change a later
            // presence decision. Drop all revisions before reading or
            // writing, and report planning errors after earlier copies.
            let plan = self.plan_page(group, cursor, &page.entries);
            for (key, size) in plan.copies {
                let mut data = Vec::with_capacity(size as usize);
                if self.pace.next > tokio::time::Instant::now() {
                    tokio::time::sleep_until(self.pace.next).await;
                }
                // A delayed wakeup cannot earn a second immediate dispatch.
                self.pace.schedule(tokio::time::Instant::now(), size);
                read_peer(peer, key, size, &mut data).await?;
                batch.push(&mut self.targets, key, data)?;
                self.bytes += size;
                self.remaining -= 1;
            }
            cursor = plan.end?;
            if self.remaining == 0 || self.bytes >= COPY_BYTE_LIMIT {
                return Ok(cursor);
            }
            if self.pages >= 1024 || !page.more {
                return Ok(if self.pages >= 1024 {
                    cursor.or(Some([0; 32]))
                } else {
                    None
                });
            }
        }
    }
}

// An exclusive cursor at the maximum key is also a lossless encoding of
// "start the next member". Do not contact the deferred member again.
fn advance_finished(start: usize, cursor: Option<[u8; 32]>) -> (usize, Option<[u8; 32]>) {
    if cursor == Some([u8::MAX; 32]) {
        (start + 1, None)
    } else {
        (start, cursor)
    }
}

fn after_deferral(member: usize, member_count: usize) -> Option<(usize, [u8; 32])> {
    (member + 1 < member_count).then_some((member, [u8::MAX; 32]))
}

pub(crate) async fn prefill(
    dir: &str,
    weight: u16,
    triple: &str,
    budget: u64,
    paths: [&str; 3],
) -> Result<()> {
    if !(1..=65536).contains(&budget) {
        return Err("expected 1..65536 objects per prefill".into());
    }
    let defer = match crate::limit("FORGE_PREFILL_DEFER", 0)? {
        0 => false,
        1 => true,
        _ => return Err("prefill defer must be 0 or 1".into()),
    };
    let pace = Pacer::configured()?;
    let root = Path::new(dir);
    let _guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::load(root, &base)?;
    let ports = layout(&[triple.to_owned()], 0)?[0];
    let stage = Stage::new(&members, &base, ports, weight)?;
    let current = members
        .placements(&base)?
        .pop()
        .ok_or("missing placement")?;
    let mut job = CopyJob {
        next: current.append(weight)?,
        current,
        targets: stage.open(paths, true)?,
        remaining: budget,
        pages: 0,
        pace,
        bytes: 0,
    };
    let first = Path::new(paths[0]);
    let id = job.targets[0]
        .member_id()?
        .ok_or("missing stage identity")?;
    let (start, cursor) = resume(first, id)?;
    let (start, mut cursor) = advance_finished(start, cursor);
    let mut next = None;
    let mut deferred = 0u32;
    for (i, peer) in members
        .connect(&base)?
        .iter()
        .flatten()
        .enumerate()
        .skip(start)
    {
        let group = i / 3;
        let bit = 1u32 << group;
        match job
            .source(peer, group, cursor.take(), defer && deferred & bit == 0)
            .await?
        {
            Source::Complete => (),
            Source::Deferred => {
                deferred |= bit;
                eprintln!("prefill deferred group={group} member={}", i % 3);
                // Do not advance beyond the global page limit on failures.
                if job.pages >= 1024 {
                    next = after_deferral(i, job.current.weights().len() * 3);
                    break;
                }
            }
            Source::Resume(key) => {
                next = Some((i, key));
                break;
            }
        }
    }
    checkpoint(first, id, next)?;
    let extra = if defer {
        format!(" deferred_sources={}", deferred.count_ones())
    } else {
        String::new()
    };
    println!(
        "copied={} logical_bytes={} budget_exhausted={} pages={}{extra}",
        budget - job.remaining,
        job.bytes,
        next.is_some(),
        job.pages
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;

    #[test]
    fn deferred_final_page_cannot_starve_the_next_source() {
        let d = Dir::new();
        let id = [7; 32];
        for member in 0..24 {
            checkpoint(&d.0, id, after_deferral(member, 24)).unwrap();
            let (index, cursor) = resume(&d.0, id).unwrap();
            assert_eq!(advance_finished(index, cursor), ((member + 1) % 24, None));
        }
        assert_eq!(advance_finished(1, Some([0; 32])), (1, Some([0; 32])));
    }

    #[test]
    fn prefill_never_defers_identity_or_integrity_failures() {
        use tonic::Status;
        assert!(transient(&Status::unavailable("owner unavailable")));
        assert!(transient(&Status::deadline_exceeded("owner timed out")));
        for error in [
            Status::unavailable("wrong storage member"),
            Status::data_loss("invalid frame"),
            Status::not_found("missing"),
            Status::unimplemented("migration disabled"),
            Status::resource_exhausted("busy"),
        ] {
            assert!(!transient(&error));
        }
    }

    #[test]
    fn logical_rate_limits_bursts_without_banking_idle_time() {
        let now = tokio::time::Instant::now();
        let mut pace = Pacer {
            next: now,
            rate: 64 << 20,
        };
        assert_eq!(pace.schedule(now, 16 << 20), now);
        assert_eq!(
            pace.schedule(now, 16 << 20),
            now + Duration::from_millis(250)
        );
        let later = now + Duration::from_secs(2);
        assert_eq!(pace.schedule(later, 16 << 20), later);
        assert_eq!(pace.schedule(later, 1), later + Duration::from_millis(250));
    }

    #[test]
    fn a_late_wakeup_charges_actual_dispatch_time() {
        let now = tokio::time::Instant::now();
        let mut pace = Pacer {
            next: now,
            rate: 64 << 20,
        };
        pace.schedule(now, 16 << 20);
        assert_eq!(pace.next, now + Duration::from_millis(250));
        let wake = now + Duration::from_millis(600);
        pace.schedule(wake, 16 << 20);
        assert_eq!(pace.next, wake + Duration::from_millis(250));
    }

    #[test]
    fn progress_is_advisory_and_bound_to_the_stage() {
        let d = Dir::new();
        let dir = &d.0;
        let id = [11; 32];
        let next = Some((2, [37; 32]));
        assert_eq!(resume(dir, id).unwrap(), (0, None));
        checkpoint(dir, id, next).unwrap();
        assert_eq!(resume(dir, id).unwrap(), (2, Some([37; 32])));
        assert_eq!(resume(dir, [1; 32]).unwrap(), (0, None));
        let path = dir.join(CURSOR);
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert_eq!(resume(dir, id).unwrap(), (0, None));
        fs::write(&path, b"short").unwrap();
        assert_eq!(resume(dir, id).unwrap(), (0, None));
        checkpoint(dir, id, next).unwrap();
        checkpoint(dir, id, None).unwrap();
        assert_eq!(resume(dir, id).unwrap(), (0, None));
    }
}

#[cfg(test)]
mod progress_tests;

#[cfg(test)]
mod transfer_tests;
