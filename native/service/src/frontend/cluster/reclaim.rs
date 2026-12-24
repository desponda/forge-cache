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
use std::{error::Error, io, path::Path};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const MAX_VICTIMS: usize = 8;

struct ReclaimPage {
    victims: Vec<Entry>,
    scanned: usize,
    next: Option<[u8; 32]>,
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
    after: Option<[u8; 32]>,
    apply: bool,
) -> Result<ReclaimPage> {
    let (current, previous) = history.split_last().ok_or("missing placement")?;
    let source_group = source / 3;
    if owners[source].inventory()?.summary().actions != 0 {
        return Err("reclaim source must be dedicated CAS".into());
    }

    let page = owners[source].cas_page_after(after)?;
    let page_len = page.entries.len();
    let mut victims = Vec::with_capacity(budget);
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

        // Establish ownership once, only on pages containing a victim.
        // Each durable removal updates the audited reference counts.
        if victims.is_empty() {
            owners[source]
                .enable_ownership_with_actions(|_| Err(io::Error::other("action on CAS source")))?;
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
        victims.push(entry);
        #[cfg(all(debug_assertions, target_os = "linux"))]
        if apply && victims.len() == 1 && std::env::var_os("FORGE_TEST_RECLAIM_PAUSE").is_some() {
            use io::{Read, Write};

            // The integration fixture kills this process while it still holds
            // every lock and before it considers a second victim.
            println!("reclaim_committed={hex}");
            io::stdout().flush()?;
            io::stdin().read_exact(&mut [0])?;
        }
        if victims.len() == budget {
            break;
        }
    }
    let next = last.filter(|_| page.more || scanned < page_len);
    Ok(ReclaimPage {
        victims,
        scanned,
        next,
    })
}

pub(crate) fn reclaim(
    dir: &str,
    generation: u64,
    port: u16,
    budget: usize,
    cursor: &str,
    paths: &[String],
    apply: bool,
) -> Result<()> {
    if !(1..=MAX_VICTIMS).contains(&budget) {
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

    let _actions = open_actions(dir)?;
    let mut owners = Vec::with_capacity(paths.len());
    for ((path, id), p) in paths.iter().zip(&members.ids).zip(ports.iter().flatten()) {
        let owner = existing_store(path).map_err(|e| format!("owner {p}: {e}"))?;
        if owner.member_id()? != Some(*id) {
            return Err(format!("owner {p}: reclaim directory order or identity mismatch").into());
        }
        owners.push(owner);
    }

    let history = members.placements(&base)?;
    let ReclaimPage {
        victims,
        scanned,
        next,
    } = reclaim_page(&mut owners, &history, source, budget, after, apply)?;
    let next = next.map_or_else(
        || "done".to_string(),
        |key| format!("{scope}:{}", hex_key(key)),
    );
    let mode = if apply { "apply" } else { "preview" };
    for entry in &victims {
        println!("digest={} size={}", hex_key(entry.digest), entry.size);
    }
    println!(
        "mode={mode} generation={generation} source_port={port} scanned={scanned} victims={} logical_bytes={} next_cursor={next}",
        victims.len(),
        victims.iter().map(|entry| entry.size).sum::<u64>()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;

    fn open(dirs: &[Dir], capacity: u64) -> Vec<Store> {
        dirs.iter()
            .map(|dir| Store::open(&dir.0, capacity, 1024, 4096).unwrap())
            .collect()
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
        let Err(error) = reclaim_page(&mut owners, &history, 0, 2, None, true) else {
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
        let page = reclaim_page(&mut owners, &history, 0, 2, None, false).unwrap();
        assert_eq!(page.victims[0].digest, moving[1].0);
        assert!(page.next.is_none());
        assert_eq!(
            owners[0].get(moving[1].0, size).unwrap(),
            Some(moving[1].1.clone())
        );
        let page = reclaim_page(&mut owners, &history, 0, 2, None, true).unwrap();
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
        let first = reclaim_page(&mut owners, &history, 0, 1, None, true).unwrap();
        assert!(first.victims.is_empty());
        assert_eq!(first.scanned, 128);
        let cursor = first.next.unwrap();
        let second = reclaim_page(&mut owners, &history, 0, 1, Some(cursor), true).unwrap();
        assert!(second.victims.is_empty());
        assert_eq!(second.scanned, 1);
        assert!(second.next.is_none());
        assert_eq!(owners[0].inventory().unwrap().summary().objects, 129);

        // A valid object copied directly to a shard that never owned it is
        // evidence of a misconfigured store, even with three current copies.
        let (foreign, bytes) = inputs[0];
        for owner in &mut owners[..4] {
            owner.put(foreign, &bytes).unwrap();
        }
        let Err(error) = reclaim_page(&mut owners, &history, 3, 1, None, true) else {
            panic!("expected foreign copy to block reclamation");
        };
        assert!(error.to_string().contains("unexpected off-shard object"));
        assert_eq!(owners[3].get(foreign, 4).unwrap().unwrap(), bytes);
    }
}
