use forge_storage::{
    segment::{Location, Segment},
    split,
};
use redb::{Database, Durability, ReadableTable, ReadableTableMetadata, TableDefinition};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Error, ErrorKind};
use std::path::Path;

type Key = [u8; 32];
pub const OBJECT_LIMIT: usize = 16 << 20;
// Logical length followed by ordered 32-byte chunk keys, including repeats.
const OBJECTS: TableDefinition<&Key, (u32, &[u8])> = TableDefinition::new("objects");
const CHUNKS: TableDefinition<&Key, (u64, u32)> = TableDefinition::new("chunks");
pub const ACTION_LIMIT: usize = 1 << 20;
const ACTIONS: TableDefinition<(&Key, u64), (&Key, &[u8])> = TableDefinition::new("actions");
// Key 0: CAS part count and committed payload end. Key 1: action count and live bytes.
const USAGE: TableDefinition<u8, (u64, u64)> = TableDefinition::new("usage");

fn full() -> Error {
    Error::new(ErrorKind::StorageFull, "CAS capacity exceeded")
}

fn corrupt() -> Error {
    Error::new(ErrorKind::InvalidData, "inconsistent CAS index or payload")
}

fn digest(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

fn action_digest(key: Key, size: u64, data: &[u8]) -> Key {
    Sha256::new()
        .chain_update(b"forge-action-v1\0")
        .chain_update(key)
        .chain_update(size.to_be_bytes())
        .chain_update(data)
        .finalize()
        .into()
}

fn action_usage(usage: &impl ReadableTable<u8, (u64, u64)>) -> io::Result<(u64, u64)> {
    Ok(usage
        .get(1)
        .map_err(Error::other)?
        .map_or((0, 0), |v| v.value()))
}

pub struct Store {
    db: Database,
    payload: Segment,
    max_bytes: u64,
    max_objects: u64,
    max_parts: u64,
}

impl Store {
    pub fn open(dir: &Path, max_bytes: u64, max_objects: u64, max_parts: u64) -> io::Result<Self> {
        if dir.join("index.db").try_exists()?
            || dir.join("payload.seg").try_exists()?
            || dir.join("forge.db").try_exists()?
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "use a separate directory for the native store",
            ));
        }
        let seg = dir.join("payload.v1.seg");
        let index = dir.join("index.v1.redb");
        let mut builder = Database::builder();
        builder.set_cache_size(16 << 20);
        let (payload, db) = match (seg.try_exists()?, index.try_exists()?) {
            (false, false) => {
                let payload = Segment::create(&seg, max_bytes)?;
                let db = builder
                    .create_file(File::create_new(index)?)
                    .map_err(Error::other)?;
                let mut tx = db.begin_write().map_err(Error::other)?;
                tx.set_durability(Durability::Immediate);
                tx.open_table(OBJECTS).map_err(Error::other)?;
                tx.open_table(CHUNKS).map_err(Error::other)?;
                tx.open_table(USAGE)
                    .map_err(Error::other)?
                    .insert(0, (0, 0))
                    .map_err(Error::other)?;
                tx.commit().map_err(Error::other)?;
                File::open(dir)?.sync_all()?;
                (payload, db)
            }
            (true, true) => {
                if seg.metadata()?.len() > max_bytes {
                    return Err(full());
                }
                let payload = Segment::open(&seg, max_bytes)?;
                let db = builder.open(index).map_err(Error::other)?;
                let tx = db.begin_read().map_err(Error::other)?;
                let usage = tx.open_table(USAGE).map_err(Error::other)?;
                let (actions, action_bytes) = action_usage(&usage)?;
                let count = match tx.open_table(ACTIONS) {
                    Ok(table) => table.len().map_err(Error::other)?,
                    Err(redb::TableError::TableDoesNotExist(_)) => 0,
                    Err(e) => return Err(Error::other(e)),
                };
                if count != actions {
                    return Err(corrupt());
                }
                let (parts, end) = usage
                    .get(0)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value();
                let objects = tx
                    .open_table(OBJECTS)
                    .map_err(Error::other)?
                    .len()
                    .map_err(Error::other)?;
                let chunks = tx
                    .open_table(CHUNKS)
                    .map_err(Error::other)?
                    .len()
                    .map_err(Error::other)?;
                if objects.checked_add(actions).is_none_or(|n| n > max_objects)
                    || parts.checked_add(actions).is_none_or(|n| n > max_parts)
                    || action_bytes > max_bytes - payload.len()
                {
                    return Err(full());
                }
                if end > payload.len() || chunks > parts || objects > parts {
                    return Err(corrupt());
                }
                (payload, db)
            }
            _ => return Err(corrupt()),
        };
        Ok(Self {
            db,
            payload,
            max_bytes,
            max_objects,
            max_parts,
        })
    }

    pub fn put(&mut self, key: Key, data: &[u8]) -> io::Result<()> {
        if data.len() > OBJECT_LIMIT || digest(data) != key {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid object length or digest",
            ));
        }
        if data.is_empty() || self.get(key, data.len() as u64)?.is_some() {
            return Ok(());
        }
        let mut tx = self.db.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            let (actions, action_bytes) = action_usage(&usage)?;
            if objects.len().map_err(Error::other)? >= self.max_objects.saturating_sub(actions) {
                return Err(full());
            }
            let (mut parts, committed_end) = usage
                .get(0)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            let mut end = self.payload.len();
            let mut manifest = Vec::new();
            let mut seen = HashSet::new();
            let mut missing = Vec::new();
            for part in split(data) {
                if parts >= self.max_parts.saturating_sub(actions) {
                    return Err(full());
                }
                parts += 1;
                let hash = if part.len() == data.len() {
                    key
                } else {
                    digest(part)
                };
                manifest.push(hash);
                if !seen.insert(hash) {
                    continue;
                }
                if let Some(chunk) = chunks.get(&hash).map_err(Error::other)? {
                    let (offset, len) = chunk.value();
                    if self.payload.read(&Location {
                        offset,
                        len,
                        digest: hash,
                    })? != part
                    {
                        return Err(corrupt());
                    }
                } else {
                    end = end
                        .checked_add(part.len() as u64)
                        .filter(|&n| n <= self.max_bytes.saturating_sub(action_bytes))
                        .ok_or_else(full)?;
                    missing.push(part);
                }
            }
            if objects
                .insert(&key, (data.len() as u32, manifest.as_flattened()))
                .map_err(Error::other)?
                .is_some()
            {
                return Err(corrupt());
            }
            // Sixteen maximum-sized chunks fit a 4 MiB durable segment group.
            // Failed admissions leave only charged, unpublished segment bytes.
            for group in missing.chunks(16) {
                for loc in self.payload.append_batch(group)? {
                    chunks
                        .insert(&loc.digest, (loc.offset, loc.len))
                        .map_err(Error::other)?;
                }
            }
            // A deduplicated put need not publish an unrelated, uncommitted tail.
            let committed_end = if missing.is_empty() {
                committed_end
            } else {
                end
            };
            usage
                .insert(0, (parts, committed_end))
                .map_err(Error::other)?;
        }
        tx.commit().map_err(Error::other)
    }

    /// Stores the encoded result inline. Each entry costs one object and one
    /// reference, including empty results. The adapter verifies the output closure.
    pub fn put_action(&mut self, key: Key, size: u64, data: &[u8]) -> io::Result<()> {
        if data.len() > ACTION_LIMIT {
            return Err(Error::new(ErrorKind::InvalidInput, "action exceeds 1 MiB"));
        }
        // Exclusive ownership makes this verified read stable until commit.
        let old = self.get_action(key, size)?;
        if old.as_deref() == Some(data) {
            return Ok(());
        }
        let mut tx = self.db.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
            let (count, bytes) = action_usage(&usage)?;
            let count = count
                .checked_add(u64::from(old.is_none()))
                .ok_or_else(full)?;
            let bytes = bytes
                .checked_sub(old.as_ref().map_or(0, |v| v.len() as u64))
                .ok_or_else(corrupt)?
                .checked_add(data.len() as u64)
                .ok_or_else(full)?;
            let objects = tx
                .open_table(OBJECTS)
                .map_err(Error::other)?
                .len()
                .map_err(Error::other)?;
            let parts = usage
                .get(0)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value()
                .0;
            if count > self.max_objects.saturating_sub(objects)
                || count > self.max_parts.saturating_sub(parts)
                || bytes > self.max_bytes.saturating_sub(self.payload.len())
            {
                return Err(full());
            }
            let hash = action_digest(key, size, data);
            tx.open_table(ACTIONS)
                .map_err(Error::other)?
                .insert((&key, size), (&hash, data))
                .map_err(Error::other)?;
            usage.insert(1, (count, bytes)).map_err(Error::other)?;
        }
        tx.commit().map_err(Error::other)
    }

    pub fn get_action(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        let tx = self.db.begin_read().map_err(Error::other)?;
        let table = match tx.open_table(ACTIONS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(Error::other(e)),
        };
        let Some(value) = table.get((&key, size)).map_err(Error::other)? else {
            return Ok(None);
        };
        let (hash, data) = value.value();
        if data.len() > ACTION_LIMIT || action_digest(key, size, data) != *hash {
            return Err(corrupt());
        }
        Ok(Some(data.to_vec()))
    }

    /// Metadata presence only. A successful get separately verifies content.
    pub fn contains(&self, key: Key, size: u64) -> io::Result<bool> {
        if size == 0 {
            return Ok(key == digest(&[]));
        }
        if size > OBJECT_LIMIT as u64 {
            return Ok(false);
        }
        let tx = self.db.begin_read().map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        Ok(objects
            .get(&key)
            .map_err(Error::other)?
            .is_some_and(|o| u64::from(o.value().0) == size))
    }

    pub fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        if size == 0 {
            return Ok((key == digest(&[])).then(Vec::new));
        }
        if size > OBJECT_LIMIT as u64 {
            return Ok(None);
        }
        let tx = self.db.begin_read().map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let Some(object) = objects.get(&key).map_err(Error::other)? else {
            return Ok(None);
        };
        let (bytes, manifest) = object.value();
        if u64::from(bytes) != size {
            return Ok(None);
        }
        let (keys, remainder) = manifest.as_chunks::<32>();
        if keys.is_empty() || !remainder.is_empty() {
            return Err(corrupt());
        }
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        let mut data = Vec::new();
        for hash in keys {
            let (offset, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            if len as usize > bytes as usize - data.len() {
                return Err(corrupt());
            }
            let loc = Location {
                offset,
                len,
                digest: *hash,
            };
            if keys.len() == 1 && *hash == key && len == bytes {
                return self.payload.read(&loc).map(Some);
            }
            if data.is_empty() {
                data.reserve_exact(bytes as usize);
            }
            data.extend_from_slice(&self.payload.read(&loc)?);
        }
        if data.len() != bytes as usize || digest(&data) != key {
            return Err(corrupt());
        }
        Ok(Some(data))
    }
}
