//! Offline retirement of immutable copies left on former owners by growth.
use super::{
    Placement,
    members::{Members, lock},
    read_layout,
    rebuild::open_actions,
};
use crate::{Store, existing_store, parse_hash};
use forge_service::store::inventory::Entry;
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    io::{self, Write},
    path::Path,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const MAX_PAGE_VICTIMS: usize = 8;
const MAX_BATCH_VICTIMS: usize = 64;
const MAX_BATCH_PAGES: usize = 16;

struct ReclaimScan {
    victims: Vec<Entry>,
    scanned: usize,
    pages: usize,
    audited: bool,
    next: Option<[u8; 32]>,
}

struct ReclaimReport {
    scan: ReclaimScan,
    generation: u64,
    port: u16,
    scope: String,
    batch: bool,
    apply: bool,
}

impl ReclaimReport {
    fn write(&self, mut output: impl Write) -> io::Result<()> {
        self.write_lines(&mut output)
            .and_then(|()| output.flush())
            .map_err(|error| {
                let outcome = if self.apply {
                    format!("Apply committed {} removal(s)", self.scan.victims.len())
                } else {
                    "Preview completed without changes".into()
                };
                io::Error::new(
                    error.kind(),
                    format!(
                        "could not write reclaim report ({error}). {outcome}. Retry from the input cursor."
                    ),
                )
            })
    }

    fn write_lines(&self, output: &mut impl Write) -> io::Result<()> {
        let ReclaimScan {
            victims,
            scanned,
            pages,
            audited,
            next,
        } = &self.scan;
        let next = next.map_or_else(
            || "done".to_string(),
            |key| format!("{}:{}", self.scope, hex_key(key)),
        );
        let mode = if self.apply { "apply" } else { "preview" };
        for entry in victims {
            writeln!(
                output,
                "digest={} size={}",
                hex_key(entry.digest),
                entry.size
            )?;
        }
        write!(
            output,
            "mode={mode} generation={} source_port={} scanned={scanned} victims={} logical_bytes={}",
            self.generation,
            self.port,
            victims.len(),
            victims.iter().map(|entry| entry.size).sum::<u64>()
        )?;
        if self.batch {
            write!(
                output,
                " pages={pages} source_audits={}",
                u8::from(*audited)
            )?;
        }
        writeln!(output, " next_cursor={next}")
    }
}

fn hex_key(key: [u8; 32]) -> String {
    format!("{:x}", sha2::digest::Output::<Sha256>::from(key))
}

fn cursor_after(cursor: &str, scope: &str) -> Result<Option<[u8; 32]>> {
    if cursor == "start" {
        return Ok(None);
    }
    let (bound_scope, digest) = cursor.split_once(':').ok_or("invalid reclaim cursor")?;
    if bound_scope != scope {
        return Err("reclaim cursor belongs to different membership or source".into());
    }
    Ok(Some(parse_hash(digest)?))
}

fn reclaim_page(
    owners: &mut [Store],
    history: &[Placement],
    source: usize,
    budget: usize,
    apply: bool,
    scan: &mut ReclaimScan,
) -> Result<()> {
    let (current, previous) = history.split_last().ok_or("missing placement")?;
    let source_group = source / 3;
    let page = owners[source].cas_page_after(scan.next)?;
    let page_len = page.entries.len();
    let mut scanned = 0;
    let mut last = None;
    for entry in page.entries {
        scanned += 1;
        last = Some(entry.digest);
        let group = current.route(&entry.digest);
        if group == source_group {
            continue;
        }
        let hex = hex_key(entry.digest);
        if !previous
            .iter()
            .any(|p| p.route(&entry.digest) == source_group)
        {
            return Err(format!("unexpected off-shard object {hex} on reclaim source").into());
        }
        let first = group * 3;
        for (offset, target) in owners[first..first + 3].iter().enumerate() {
            // Store::get verifies each chunk and the assembled object. Each
            // target has its own index, segment, and verification state.
            let context = || format!("current replica {} for {hex}", first + offset + 1);
            if target
                .get(entry.digest, entry.size)
                .map_err(|e| format!("{} failed verification: {e}", context()))?
                .is_none()
            {
                return Err(format!("{} has no copy of the required size", context()).into());
            }
        }

        // The source stays locked across pages. Each durable removal
        // updates the map, so the first audit remains valid for the scan.
        if !scan.audited {
            owners[source]
                .enable_ownership_with_actions(|_| Err(io::Error::other("action on CAS source")))?;
            scan.audited = true;
        }
        let found = if apply {
            owners[source].remove_dedicated_cas(entry.digest)
        } else {
            owners[source]
                .ownership(entry.digest)
                .map(|preview| preview.is_some())
        }
        .map_err(|e| format!("source maintenance for {hex} failed: {e}"))?;
        if !found {
            return Err(format!("source lost selected object {hex}").into());
        }
        scan.victims.push(entry);
        #[cfg(all(debug_assertions, target_os = "linux"))]
        if apply
            && scan.victims.len() == 1
            && let Some(checkpoint) = std::env::var_os("FORGE_TEST_RECLAIM_PAUSE")
        {
            use io::Read;

            // The integration fixture kills this process while it still holds
            // every lock. Use a fresh regular file to signal the fixture.
            writeln!(
                std::fs::File::create_new(checkpoint)?,
                "reclaim_committed={hex}"
            )?;
            io::stdin().read_exact(&mut [0])?;
        }
        if scan.victims.len() == budget {
            break;
        }
    }
    scan.scanned += scanned;
    scan.pages += 1;
    scan.next = last.filter(|_| page.more || scanned < page_len);
    Ok(())
}

fn reclaim_pages(
    owners: &mut [Store],
    history: &[Placement],
    source: usize,
    victims: usize,
    pages: usize,
    after: Option<[u8; 32]>,
    apply: bool,
) -> Result<ReclaimScan> {
    if owners[source].inventory()?.summary().actions != 0 {
        return Err("reclaim source must be dedicated CAS".into());
    }
    let mut scan = ReclaimScan {
        victims: Vec::with_capacity(victims),
        scanned: 0,
        pages: 0,
        audited: false,
        next: after,
    };
    for _ in 0..pages {
        reclaim_page(owners, history, source, victims, apply, &mut scan)?;
        if scan.next.is_none() || scan.victims.len() == victims {
            break;
        }
    }
    Ok(scan)
}

pub(crate) fn reclaim(
    dir: &str,
    generation: u64,
    port: u16,
    limits: (usize, Option<usize>),
    cursor: &str,
    paths: &[String],
    apply: bool,
) -> Result<()> {
    // The report owns only metadata. All storage and placement locks have
    // been released before stdout can block or fail.
    let report = run_reclaim(dir, generation, port, limits, cursor, paths, apply)?;
    report.write(io::stdout().lock())?;
    Ok(())
}

fn run_reclaim(
    dir: &str,
    generation: u64,
    port: u16,
    limits: (usize, Option<usize>),
    cursor: &str,
    paths: &[String],
    apply: bool,
) -> Result<ReclaimReport> {
    let (victim_budget, page_budget) = limits;
    if let Some(pages) = page_budget {
        if !(1..=MAX_BATCH_VICTIMS).contains(&victim_budget) {
            return Err("reclaim-batch victim budget must be 1 through 64".into());
        }
        if !(1..=MAX_BATCH_PAGES).contains(&pages) {
            return Err("reclaim-batch page budget must be 1 through 16".into());
        }
    } else if !(1..=MAX_PAGE_VICTIMS).contains(&victim_budget) {
        return Err("reclaim victim budget must be 1 through 8".into());
    }

    let root = Path::new(dir);
    let _placement = lock(root, false)?;
    let base = read_layout(dir)?;
    let members = Members::load(root, &base)?;
    if members.generation != generation {
        return Err("reclaim membership generation changed".into());
    }
    if members.added.is_empty() {
        return Err("reclaim requires a completed weighted growth".into());
    }
    let ports = members.ports(&base)?;
    let source = ports
        .iter()
        .flatten()
        .position(|&p| p == port)
        .ok_or("reclaim source port is not in the current membership")?;
    if paths.len() != members.ids.len() {
        return Err("expected every current owner directory in membership order".into());
    }
    let scope = format!(
        "{:x}",
        Sha256::new()
            .chain_update(members.encode(&base)?)
            .chain_update(port.to_le_bytes())
            .finalize(),
    );
    let after = cursor_after(cursor, &scope)?;

    let mut actions = open_actions(dir)?;
    if apply {
        members.accept(&base, &mut actions)?;
    }
    let mut owners = Vec::with_capacity(paths.len());
    for ((path, id), p) in paths.iter().zip(&members.ids).zip(ports.iter().flatten()) {
        let owner = existing_store(path).map_err(|e| format!("owner {p}: {e}"))?;
        if owner.member_id()? != Some(*id) {
            return Err(format!("owner {p}: reclaim directory order or identity mismatch").into());
        }
        owners.push(owner);
    }

    let history = members.placements(&base)?;
    let scan = reclaim_pages(
        &mut owners,
        &history,
        source,
        victim_budget,
        page_budget.unwrap_or(1),
        after,
        apply,
    )?;
    Ok(ReclaimReport {
        scan,
        generation,
        port,
        scope,
        batch: page_budget.is_some(),
        apply,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::time::Duration;

    fn open(dirs: &[Dir], capacity: u64) -> Vec<Store> {
        dirs.iter()
            .map(|dir| Store::open(&dir.0, capacity, 1024, 4096).unwrap())
            .collect()
    }

    struct PausedOutput {
        entered: Option<Sender<()>>,
        resume: Receiver<()>,
    }

    impl Write for PausedOutput {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if let Some(entered) = self.entered.take() {
                entered.send(()).unwrap();
                self.resume.recv().unwrap();
            }
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn blocked_reclaim_report_holds_no_cluster_locks() {
        let actions = Dir::new();
        let root = &actions.0;
        let dir = root.to_str().unwrap();
        let base = [[9101, 9102, 9103]];
        super::super::bind_layout(root, &base).unwrap();
        drop(crate::open_local_store(dir).unwrap());
        let dirs: Vec<_> = (0..6).map(|_| Dir::new()).collect();
        let paths: Vec<_> = dirs
            .iter()
            .map(|dir| dir.0.to_str().unwrap().to_owned())
            .collect();
        let ids = open(&dirs, 4096)
            .iter_mut()
            .map(|store| store.ensure_member_id().unwrap())
            .collect();
        {
            let _placement = lock(root, false).unwrap();
            Members {
                large: false,
                ids,
                generation: 2,
                added: vec![([9201, 9202, 9203], 1)],
            }
            .publish(root, &base)
            .unwrap();
        }

        for pages in [None, Some(2)] {
            let (entered, waiting) = channel();
            let (resume, paused) = channel();
            std::thread::scope(|thread| {
                let paths = &paths;
                let reporting = thread.spawn(move || {
                    let report =
                        run_reclaim(dir, 2, 9101, (1, pages), "start", paths, false).unwrap();
                    report
                        .write(PausedOutput {
                            entered: Some(entered),
                            resume: paused,
                        })
                        .unwrap();
                });
                let reached_output = waiting.recv_timeout(Duration::from_secs(5));
                let reopened = (|| -> Result<()> {
                    let _placement = lock(root, false)?;
                    let _actions = open_actions(dir)?;
                    let _owners = paths
                        .iter()
                        .map(|path| existing_store(path))
                        .collect::<Result<Vec<_>>>()?;
                    Ok(())
                })();
                let _ = resume.send(());
                reporting.join().unwrap();
                reached_output.unwrap();
                reopened.unwrap();
            });
        }
    }

    #[test]
    fn interrupted_pass_resumes_against_the_latest_group_and_preserves_shared_chunks() {
        let initial = Placement::initial(1).unwrap();
        let first = initial.append(1).unwrap();
        let latest = first.append(2).unwrap();
        let dirs: Vec<_> = (0..9).map(|_| Dir::new()).collect();
        let mut data = vec![0x35; (256 << 10) + 4];
        let mut moving: Vec<_> = (0u32..)
            .filter_map(|n| {
                data[(256 << 10)..].copy_from_slice(&n.to_le_bytes());
                let key = Sha256::digest(&data).into();
                (first.route(&key) == 1 && latest.route(&key) == 2).then(|| (key, data.clone()))
            })
            .take(2)
            .collect();
        moving.sort_unstable_by_key(|(key, _)| *key);
        let active = (0u32..)
            .find_map(|n| {
                data[(256 << 10)..].copy_from_slice(&n.to_le_bytes());
                let key = Sha256::digest(&data).into();
                (latest.route(&key) == 0).then(|| (key, data.clone()))
            })
            .unwrap();
        let history = [initial, first, latest];

        let capacity = {
            let mut owners = open(&dirs, 2 << 20);
            for (key, bytes) in moving.iter().chain(std::iter::once(&active)) {
                owners[0].put(*key, bytes).unwrap();
            }
            for owner in &mut owners[3..] {
                owner.put(moving[0].0, &moving[0].1).unwrap();
            }
            for owner in &mut owners[6..8] {
                owner.put(moving[1].0, &moving[1].1).unwrap();
            }
            let summary = *owners[0].inventory().unwrap().summary();
            let parts: u64 = owners[0]
                .cas_page_after(None)
                .unwrap()
                .entries
                .iter()
                .map(|entry| entry.parts)
                .sum();
            assert!(summary.chunks < parts);
            summary.committed_end
        };

        let mut owners = open(&dirs, capacity);
        let Err(error) = reclaim_pages(&mut owners, &history, 0, 2, 1, None, true) else {
            panic!("expected third current replica to be missing");
        };
        assert!(error.to_string().contains("current replica 9"));
        let size = data.len() as u64;
        assert!(owners[0].get(moving[0].0, size).unwrap().is_none());
        assert_eq!(
            owners[0].get(moving[1].0, size).unwrap(),
            Some(moving[1].1.clone())
        );
        let segment = dirs[0].0.join("payload.v1.seg");
        assert_eq!(segment.metadata().unwrap().len(), capacity);
        drop(owners);

        let mut owners = open(&dirs, capacity);
        owners[8].put(moving[1].0, &moving[1].1).unwrap();
        let page = reclaim_pages(&mut owners, &history, 0, 2, 1, None, false).unwrap();
        assert_eq!(page.victims[0].digest, moving[1].0);
        assert!(page.next.is_none());
        assert_eq!(
            owners[0].get(moving[1].0, size).unwrap(),
            Some(moving[1].1.clone())
        );
        let page = reclaim_pages(&mut owners, &history, 0, 2, 1, None, true).unwrap();
        assert_eq!(page.victims.len(), 1);
        assert!(page.next.is_none());
        assert_eq!(segment.metadata().unwrap().len(), capacity);
        assert_eq!(owners[0].get(active.0, size).unwrap(), Some(active.1));
        for target in &owners[6..] {
            for (key, bytes) in &moving {
                assert_eq!(target.get(*key, size).unwrap().as_ref(), Some(bytes));
            }
        }
    }

    #[test]
    fn scan_only_page_resumes_with_no_victims() {
        let initial = Placement::initial(1).unwrap();
        let latest = initial.append(1).unwrap();
        let dirs: Vec<_> = (0..6).map(|_| Dir::new()).collect();
        let mut owners = open(&dirs, 4096);
        let inputs: Vec<_> = (0u32..)
            .map(|n| {
                let data = n.to_le_bytes();
                (Sha256::digest(data).into(), data)
            })
            .filter(|(key, _)| latest.route(key) == 0)
            .take(129)
            .collect();
        let history = [initial, latest];
        for batch in inputs.chunks(128) {
            let entries: Vec<_> = batch
                .iter()
                .map(|(key, bytes)| (*key, bytes.as_slice()))
                .collect();
            for result in owners[0].put_batch(&entries).unwrap() {
                result.unwrap();
            }
        }
        let first = reclaim_pages(&mut owners, &history, 0, 1, 1, None, true).unwrap();
        assert!(first.victims.is_empty());
        assert_eq!(first.scanned, 128);
        let cursor = first.next.unwrap();
        let second = reclaim_pages(&mut owners, &history, 0, 1, 1, Some(cursor), true).unwrap();
        assert!(second.victims.is_empty());
        assert_eq!(second.scanned, 1);
        assert!(second.next.is_none());
        let both = reclaim_pages(&mut owners, &history, 0, 1, 2, None, true).unwrap();
        assert_eq!((both.scanned, both.pages), (129, 2));
        assert!(both.victims.is_empty() && both.next.is_none() && !both.audited);
        assert_eq!(owners[0].inventory().unwrap().summary().objects, 129);

        // A valid object copied directly to a shard that never owned it is
        // evidence of a misconfigured store, even with three current copies.
        let (foreign, bytes) = inputs[0];
        for owner in &mut owners[..4] {
            owner.put(foreign, &bytes).unwrap();
        }
        let Err(error) = reclaim_pages(&mut owners, &history, 3, 1, 1, None, true) else {
            panic!("expected foreign copy to block reclamation");
        };
        assert!(error.to_string().contains("unexpected off-shard object"));
        assert_eq!(owners[3].get(foreign, 4).unwrap().unwrap(), bytes);
    }
}
