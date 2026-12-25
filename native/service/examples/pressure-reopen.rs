//! Run on a private lab filesystem. The caller controls free space between
//! seed, refuse, recover and verify. Keep the refusal report with the recovery
//! report, including when the failed append left no apparent tail.
#![forbid(unsafe_code)]

use forge_service::store::{
    Store,
    inventory::{Entry, Kind, Quota, Summary},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    env,
    fs::{self, File, OpenOptions},
    io::{self, Error, ErrorKind, Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};

type Key = [u8; 32];

const SEED_COUNT: usize = 16;
const SEED_SIZE: usize = 128 << 10;
const RETRY_SIZE: usize = 2 << 20;
const SEED_BYTES: u64 = (SEED_COUNT * SEED_SIZE) as u64;
const MAX_BYTES: u64 = 16 << 20;
const MAX_OBJECTS: u64 = 64;
const MAX_PARTS: u64 = 1024;
const SEGMENT: &str = "payload.v1.seg";
const INDEX: &str = "index.v1.redb";
const WITNESS: &str = "pressure-reopen.v1";
const ACTION_INPUT: &[u8] = b"forge pressure reopen fixture action";
const ACTION_SIZE: u64 = ACTION_INPUT.len() as u64;

fn key(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

fn hex(key: Key) -> String {
    format!("{:x}", sha2::digest::Output::<Sha256>::from(key))
}

fn require(ok: bool, message: &str) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::other(message))
    }
}

struct Blob {
    key: Key,
    bytes: Vec<u8>,
    parts: u64,
}

impl Blob {
    fn new(ordinal: usize, size: usize, chunks: &mut HashSet<Key>) -> io::Result<Self> {
        let mut state = 0x27f2_71d3_a024_5c31u64 ^ (ordinal as u64 + 1);
        let mut bytes = vec![0; size];
        for word in bytes.as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *word = state.to_le_bytes();
        }
        let mut parts = 0;
        for chunk in forge_storage::split(&bytes) {
            require(chunks.insert(key(chunk)), "fixture shares a payload chunk")?;
            parts += 1;
        }
        Ok(Self {
            key: key(&bytes),
            bytes,
            parts,
        })
    }

    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn entry(&self) -> Entry {
        Entry {
            kind: Kind::Cas,
            digest: self.key,
            size: self.len(),
            bytes: self.len(),
            parts: self.parts,
        }
    }
}

struct Fixture {
    seeds: Vec<Blob>,
    retry: Blob,
    action: Vec<u8>,
}

impl Fixture {
    fn new() -> io::Result<Self> {
        let mut chunks = HashSet::new();
        let seeds = (0..SEED_COUNT)
            .map(|i| Blob::new(i, SEED_SIZE, &mut chunks))
            .collect::<io::Result<Vec<_>>>()?;
        let mut action = seeds[0].key.to_vec();
        action.extend_from_slice(&seeds[0].len().to_le_bytes());
        let retry = Blob::new(SEED_COUNT, RETRY_SIZE, &mut chunks)?;
        Ok(Self {
            seeds,
            retry,
            action,
        })
    }

    fn action_key(&self) -> Key {
        key(ACTION_INPUT)
    }

    // Store treats action bytes as opaque. Register and audit a fixed
    // 40-byte fixture encoding containing one exact digest and size.
    fn decode_action(bytes: &[u8]) -> io::Result<Vec<(Key, u64)>> {
        let row: &[u8; 40] = bytes.try_into().map_err(|_| ErrorKind::InvalidData)?;
        let (digest, size) = row.split_at(32);
        Ok(vec![(
            digest.try_into().unwrap(),
            u64::from_le_bytes(size.try_into().unwrap()),
        )])
    }

    fn open(&self, root: &Path) -> io::Result<Store> {
        let mut store = Store::open(root, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)?;
        store.enable_ownership_with_actions(Self::decode_action)?;
        Ok(store)
    }

    fn check(
        &self,
        store: &Store,
        id: Key,
        recovered: bool,
        reserved_tail: u64,
        writable: bool,
    ) -> io::Result<Summary> {
        require(store.member_id()? == Some(id), "member identity changed")?;
        require(
            store.pending_repairs(None)?.is_empty(),
            "unexpected repair debt",
        )?;
        let mut expected = Vec::new();
        for blob in self.seeds.iter().chain(recovered.then_some(&self.retry)) {
            require(
                store.get(blob.key, blob.len())?.as_deref() == Some(blob.bytes.as_slice()),
                &format!("wrong or missing payload {}", hex(blob.key)),
            )?;
            expected.push(blob.entry());
        }
        if !recovered {
            require(
                !store.contains(self.retry.key, self.retry.len())?
                    && store.get(self.retry.key, self.retry.len())?.is_none(),
                "rejected payload became visible",
            )?;
        }
        require(
            store.get_action(self.action_key(), ACTION_SIZE)?.as_deref()
                == Some(self.action.as_slice()),
            "dependent action changed",
        )?;
        require(
            store
                .ownership(self.seeds[0].key)?
                .is_some_and(|row| row.dependent_actions == Some(1)),
            "action dependency missing",
        )?;

        expected.sort_unstable_by_key(|entry| entry.digest);
        let objects = expected.len() as u64;
        let parts = expected.iter().map(|entry| entry.parts).sum();
        let committed_end = expected.iter().map(|entry| entry.size).sum::<u64>();
        let action_bytes = self.action.len() as u64;
        expected.push(Entry {
            kind: Kind::Action,
            digest: self.action_key(),
            size: ACTION_SIZE,
            bytes: action_bytes,
            parts: 1,
        });
        let quota = |limit, used| Quota {
            limit,
            used,
            remaining: limit - used,
        };
        let want = Summary {
            objects,
            chunks: parts,
            actions: 1,
            cas_parts: parts,
            action_bytes,
            committed_end,
            indexed_bytes: Some(committed_end),
            tail_bytes: reserved_tail,
            segment_writable: writable,
            bytes_quota: quota(MAX_BYTES, committed_end + reserved_tail + action_bytes),
            objects_quota: quota(MAX_OBJECTS, objects + 1),
            parts_quota: quota(MAX_PARTS, parts + 1),
        };
        let mut inventory = store.inventory()?;
        let summary = *inventory.summary();
        require(
            summary == want,
            &format!("unexpected accounting {summary:?}, wanted {want:?}"),
        )?;
        let page = inventory.page(32)?;
        require(
            !page.more && page.entries == expected,
            "inventory identities or counts changed",
        )?;
        Ok(summary)
    }

    fn observed_tail(&self, root: &Path) -> io::Result<u64> {
        // Writeback failure may leave any unpublished bytes. Their length
        // bounds recovery work, and no content there is part of the ledger.
        root.join(SEGMENT)
            .metadata()?
            .len()
            .checked_sub(SEED_BYTES)
            .filter(|&bytes| bytes <= self.retry.len())
            .ok_or_else(|| Error::other("invalid segment length after refusal"))
    }
}

fn check_existing(root: &Path) -> io::Result<Key> {
    for name in [SEGMENT, INDEX, WITNESS] {
        let metadata = root.join(name).symlink_metadata()?;
        require(
            metadata.is_file() && metadata.nlink() == 1,
            "expected private fixture files",
        )?;
    }
    let mut marker = File::open(root.join(WITNESS))?;
    require(
        marker.metadata()?.len() == 32,
        "invalid fixture identity witness",
    )?;
    let mut id = [0; 32];
    marker.read_exact(&mut id)?;
    require(id != [0; 32], "invalid fixture member identity")?;
    Ok(id)
}

#[cfg(target_os = "linux")]
fn is_enospc(error: &Error) -> bool {
    error.raw_os_error() == Some(rustix::io::Errno::NOSPC.raw_os_error())
}

#[cfg(not(target_os = "linux"))]
fn is_enospc(_: &Error) -> bool {
    false
}

fn run(mode: &str, root: &Path) -> io::Result<()> {
    require(
        root.symlink_metadata()?.is_dir(),
        "expected a private fixture directory",
    )?;
    let fixture = Fixture::new()?;
    let mut errno = None;
    let mut reclaimed = None;
    let mut filesystem_available = None;
    let id;
    let summary;
    match mode {
        "seed" => {
            require(
                fs::read_dir(root)?.next().transpose()?.is_none(),
                "seed requires an empty directory",
            )?;
            let mut store = fixture.open(root)?;
            id = store.ensure_member_id()?;
            for blob in &fixture.seeds {
                store.put(blob.key, &blob.bytes)?;
            }
            store.put_action(fixture.action_key(), ACTION_SIZE, &fixture.action)?;
            drop(store);
            let mut marker = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(root.join(WITNESS))?;
            marker.write_all(&id)?;
            marker.sync_all()?;
            File::open(root)?.sync_all()?;
            summary = fixture.check(&fixture.open(root)?, check_existing(root)?, false, 0, true)?;
        }
        "refuse" => {
            if !cfg!(target_os = "linux") {
                return Err(Error::new(ErrorKind::Unsupported, "refuse requires Linux"));
            }
            id = check_existing(root)?;
            let mut store = fixture.open(root)?;
            fixture.check(&store, id, false, 0, true)?;
            filesystem_available = store
                .inventory_files()
                .observe()
                .segment
                .filesystem_available_bytes;
            let Err(err) = store.put(fixture.retry.key, &fixture.retry.bytes) else {
                return Err(Error::other("retry append succeeded in refuse mode"));
            };
            require(
                is_enospc(&err),
                &format!("expected filesystem ENOSPC, got {err:?}"),
            )?;
            errno = err.raw_os_error();
            // The failed handle charges the full attempted append. The
            // apparent file length can reflect any smaller written prefix.
            summary = fixture.check(&store, id, false, fixture.retry.len(), false)?;
            fixture.observed_tail(root)?;
        }
        "recover" => {
            id = check_existing(root)?;
            let mut store = fixture.open(root)?;
            let tail = fixture.observed_tail(root)?;
            fixture.check(&store, id, false, tail, true)?;
            let trimmed = store.trim()?;
            require(
                trimmed == tail && store.trim()? == 0,
                "unexpected tail trim",
            )?;
            reclaimed = Some(trimmed);
            filesystem_available = store
                .inventory_files()
                .observe()
                .segment
                .filesystem_available_bytes;
            store.put(fixture.retry.key, &fixture.retry.bytes)?;
            drop(store);
            summary = fixture.check(&fixture.open(root)?, id, true, 0, true)?;
        }
        "verify" => {
            id = check_existing(root)?;
            summary = fixture.check(&fixture.open(root)?, id, true, 0, true)?;
        }
        _ => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "expected seed, refuse, recover or verify",
            ));
        }
    }

    let apparent = root.join(SEGMENT).metadata()?.len();
    require(
        apparent >= summary.committed_end && apparent <= summary.committed_end + summary.tail_bytes,
        "segment length disagrees with the verified mode",
    )?;
    println!(
        "{}",
        json!({
            "workload": "forge-pressure-reopen-v1",
            "mode": mode,
            "member_id": hex(id),
            "retry_digest": hex(fixture.retry.key),
            "action_digest": hex(fixture.action_key()),
            "dependency_digest": hex(fixture.seeds[0].key),
            "filesystem_available_bytes_before_append": filesystem_available,
            "seed_objects": SEED_COUNT,
            "cas_objects": summary.objects,
            "cas_parts": summary.cas_parts,
            "indexed_chunks": summary.chunks,
            "actions": summary.actions,
            "action_bytes": summary.action_bytes,
            "committed_segment_bytes": summary.committed_end,
            "apparent_segment_bytes": apparent,
            "charged_bytes": summary.bytes_quota.used,
            "reserved_tail_bytes": summary.tail_bytes,
            "segment_writable": summary.segment_writable,
            "trimmed_tail_bytes": reclaimed,
            "raw_os_error": errno,
        })
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let usage = || {
        Error::new(
            ErrorKind::InvalidInput,
            "usage: pressure-reopen seed|refuse|recover|verify ROOT",
        )
    };
    let mode = args.next().ok_or_else(usage)?;
    let root = args.next().ok_or_else(usage)?;
    if args.next().is_some() {
        return Err(usage());
    }
    run(mode.to_str().ok_or_else(usage)?, Path::new(&root))
}
