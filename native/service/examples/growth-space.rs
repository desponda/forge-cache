//! Replay bounded generations through the native Store and report local file space.
use forge_service::store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const BLOCK: usize = 256 << 10;
const SEED: u64 = 0x7e3a_8285_0201_1989;
const MAX_BYTES: u64 = (2 * BLOCK) as u64;
const MAX_OBJECTS: u64 = 3;
const MAX_PARTS: u64 = 3;

type Key = [u8; 32];

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> io::Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(Error::other)?
            .as_nanos();
        let path =
            env::temp_dir().join(format!("forge-growth-space-{}-{nonce}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn payload(generation: u64) -> Vec<u8> {
    let mut state = SEED ^ generation;
    (0..BLOCK)
        .map(|_| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 56) as u8
        })
        .collect()
}

fn key(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

fn file_bytes(path: &Path) -> io::Result<(u64, u64)> {
    let metadata = path.metadata()?;
    Ok((metadata.len(), metadata.blocks() * 512))
}

fn observe(store: &Store) -> io::Result<serde_json::Value> {
    let files = store.inventory_files().observe();
    let (segment_length, segment_allocated) = files
        .segment
        .apparent_bytes
        .zip(files.segment.allocated_bytes)
        .ok_or_else(|| Error::other("segment file allocation unavailable"))?;
    let (index_length, index_allocated) = files
        .index
        .apparent_bytes
        .zip(files.index.allocated_bytes)
        .ok_or_else(|| Error::other("index file allocation unavailable"))?;
    Ok(json!({
        "segment_file_bytes": segment_length,
        "segment_allocated_bytes": segment_allocated,
        "index_file_bytes": index_length,
        "index_allocated_bytes": index_allocated,
    }))
}

fn open(root: &Path) -> io::Result<Store> {
    Store::open(root, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)
}

fn require_bytes(store: &Store, data: &[u8]) -> io::Result<()> {
    if store.get(key(data), data.len() as u64)?.as_deref() != Some(data) {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "generation bytes differ",
        ));
    }
    Ok(())
}

fn put_generation(store: &mut Store, generation: u64, data: &[u8]) -> io::Result<()> {
    if data.len() != BLOCK {
        return Err(Error::new(ErrorKind::InvalidInput, "bad generation size"));
    }
    store.put(key(data), data)?;
    require_bytes(store, data)?;
    println!(
        "{}",
        json!({
            "type": "generation_transfer",
            "generation": generation,
            "seed": format!("0x{:016x}", SEED ^ generation),
            "logical_bytes_transferred": data.len(),
            "local": observe(store)?,
        })
    );
    Ok(())
}

fn evict_tail(root: &Path, old: &[u8]) -> io::Result<u64> {
    let mut store = open(root)?;
    let reclaimed = store
        .evict(key(old), |_| Ok(Vec::new()))?
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "historical generation missing"))?
        .1;
    Ok(reclaimed)
}

fn main() -> io::Result<()> {
    if env::args_os().len() != 1 {
        return Err(Error::new(ErrorKind::InvalidInput, "takes no arguments"));
    }
    let scratch = Scratch::new()?;
    let root = &scratch.0;
    println!(
        "{}",
        json!({
            "type": "run",
            "version": 1,
            "seed": format!("0x{SEED:016x}"),
            "generation_bytes": BLOCK,
            "store_limits": {"bytes": MAX_BYTES, "objects": MAX_OBJECTS, "parts": MAX_PARTS},
            "allocation_source": "st_blocks * 512; local filesystem allocation, not device writes",
        })
    );

    let anchor = payload(0);
    let first = payload(1);
    let second = payload(2);
    let third = payload(3);
    let mut store = open(root)?;
    put_generation(&mut store, 0, &anchor)?;
    put_generation(&mut store, 1, &first)?;

    let before_failed_put = observe(&store)?;
    let refused = store.put(key(&second), &second).err();
    if refused.as_ref().map(|e| e.kind()) != Some(ErrorKind::StorageFull)
        || observe(&store)? != before_failed_put
        || store.get(key(&second), second.len() as u64)?.is_some()
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "tight-capacity refusal changed local files or published the generation",
        ));
    }
    println!(
        "{}",
        json!({
            "type": "tight_capacity_refusal",
            "generation": 2,
            "refused_as_storage_full": true,
            "local_unchanged": true,
        })
    );
    drop(store);

    let before_reclaim = json!({
        "segment": file_bytes(&root.join("payload.v1.seg"))?,
        "index": file_bytes(&root.join("index.v1.redb"))?,
    });
    let reclaimed = evict_tail(root, &first)?;
    if reclaimed != BLOCK as u64 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "tail reclaim byte count differs",
        ));
    }
    let after_reclaim = json!({
        "segment": file_bytes(&root.join("payload.v1.seg"))?,
        "index": file_bytes(&root.join("index.v1.redb"))?,
    });
    let mut store = open(root)?;
    require_bytes(&store, &anchor)?;
    if store.get(key(&first), first.len() as u64)?.is_some() {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "evicted generation remains indexed",
        ));
    }
    println!(
        "{}",
        json!({
            "type": "historical_reclamation",
            "generation": 1,
            "logical_bytes_removed": first.len(),
            "local_before_reclamation": before_reclaim,
            "local_after_reclamation": after_reclaim,
            "store_local_after": observe(&store)?,
        })
    );
    put_generation(&mut store, 2, &second)?;

    drop(store);
    let mut store = open(root)?;
    let before_second_refusal = observe(&store)?;
    let refused = store.put(key(&third), &third).err();
    if refused.as_ref().map(|e| e.kind()) != Some(ErrorKind::StorageFull)
        || observe(&store)? != before_second_refusal
        || store.get(key(&third), third.len() as u64)?.is_some()
    {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "second tight-capacity refusal changed local files or published the generation",
        ));
    }
    drop(store);
    let before_reclaim = json!({
        "segment": file_bytes(&root.join("payload.v1.seg"))?,
        "index": file_bytes(&root.join("index.v1.redb"))?,
    });
    let reclaimed = evict_tail(root, &second)?;
    if reclaimed != BLOCK as u64 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "second tail reclaim byte count differs",
        ));
    }
    let after_reclaim = json!({
        "segment": file_bytes(&root.join("payload.v1.seg"))?,
        "index": file_bytes(&root.join("index.v1.redb"))?,
    });
    let mut store = open(root)?;
    require_bytes(&store, &anchor)?;
    if store.get(key(&second), second.len() as u64)?.is_some() {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "second evicted generation remains indexed",
        ));
    }
    println!(
        "{}",
        json!({
            "type": "historical_reclamation",
            "generation": 2,
            "logical_bytes_removed": second.len(),
            "local_before_reclamation": before_reclaim,
            "local_after_reclamation": after_reclaim,
            "store_local_after": observe(&store)?,
        })
    );
    put_generation(&mut store, 3, &third)?;
    require_bytes(&store, &anchor)?;
    require_bytes(&store, &third)?;
    let audit = store.audit(None)?;
    if audit.parts != 2 || audit.end != (2 * BLOCK) as u64 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "final audit differs from live generations",
        ));
    }
    drop(store);
    let store = open(root)?;
    require_bytes(&store, &anchor)?;
    require_bytes(&store, &third)?;
    println!(
        "{}",
        json!({
            "type": "final_reopen",
            "logical_bytes_transferred_cumulative": 4 * BLOCK,
            "logical_bytes_live": 2 * BLOCK,
            "live_objects": 2,
            "verified_after_reopen": true,
            "local": observe(&store)?,
        })
    );
    Ok(())
}
