use crate::segment::{Location, Segment, SegmentReader};
use crate::{MAX, split};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Error, ErrorKind};
use std::path::{Path, PathBuf};

const OBJECT_LIMIT: usize = 16 * 1024 * 1024;
const GROUP_SIZE: usize = 4 * 1024 * 1024 / MAX;

const SCHEMA: &str = "
BEGIN IMMEDIATE;
CREATE TABLE objects (digest BLOB PRIMARY KEY, bytes INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE chunks (digest BLOB PRIMARY KEY, offset INTEGER NOT NULL, len INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE parts (
    object BLOB REFERENCES objects, seq INTEGER, chunk BLOB NOT NULL REFERENCES chunks,
    PRIMARY KEY(object,seq)
) WITHOUT ROWID;
COMMIT;";

fn full() -> Error {
    Error::new(ErrorKind::StorageFull, "CAS capacity exceeded")
}

fn corrupt() -> Error {
    Error::new(ErrorKind::InvalidData, "inconsistent CAS manifest")
}

fn counts(db: &Connection) -> io::Result<(u64, u64)> {
    db.query_row(
        "SELECT (SELECT count(*) FROM objects), (SELECT count(*) FROM parts)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .map_err(Error::other)
}

struct Usage {
    version: i64,
    objects: u64,
    parts: u64,
}

/// Single-owner CAS. The segment lock spans the lifetime of the index.
pub struct Cas {
    db: Connection,
    payload: Segment,
    index: PathBuf,
    max_bytes: u64,
    max_objects: u64,
    max_parts: u64,
    committed: Option<Usage>,
}

impl Cas {
    pub fn open(dir: &Path, max_bytes: u64, max_objects: u64, max_parts: u64) -> io::Result<Self> {
        let seg = dir.join("payload.seg");
        let index = std::path::absolute(dir.join("index.db"))?;
        let fresh = !index.try_exists()?;
        let payload = match (fresh, seg.try_exists()?) {
            (true, false) => Segment::create(&seg, max_bytes)?,
            (false, true) => {
                if seg.metadata()?.len() > max_bytes {
                    return Err(full());
                }
                Segment::open(&seg, max_bytes)?
            }
            _ => return Err(corrupt()),
        };
        let db = Connection::open(&index).map_err(Error::other)?;
        let mode: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .map_err(Error::other)?;
        if mode != "wal" {
            return Err(Error::other("WAL unavailable"));
        }
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;")
            .map_err(Error::other)?;
        if fresh {
            db.execute_batch(SCHEMA).map_err(Error::other)?;
            File::open(dir)?.sync_all()?;
        }
        // Missing parents must not become visible again through a later put.
        let invalid: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check)",
                [],
                |r| r.get(0),
            )
            .map_err(Error::other)?;
        if invalid {
            return Err(corrupt());
        }
        let (objects, parts) = counts(&db)?;
        if objects > max_objects || parts > max_parts {
            return Err(full());
        }
        let end: u64 = db
            .query_row("SELECT coalesce(max(offset+len),0) FROM chunks", [], |r| {
                r.get(0)
            })
            .map_err(Error::other)?;
        if end > payload.len() {
            return Err(corrupt());
        }
        Ok(Self {
            db,
            payload,
            index,
            max_bytes,
            max_objects,
            max_parts,
            committed: None,
        })
    }

    fn require_offline(&mut self) -> io::Result<()> {
        // An exclusive borrow prevents new handles until maintenance returns.
        if self.payload.has_readers() {
            return Err(Error::new(
                ErrorKind::WouldBlock,
                "CAS readers still active",
            ));
        }
        Ok(())
    }

    /// Remove a verified manifest offline. The segment remains unchanged until
    /// explicit tail reclamation. Interior holes still count against capacity.
    pub fn evict(&mut self, digest: [u8; 32]) -> io::Result<bool> {
        self.require_offline()?;
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)
            .map_err(Error::other)?;
        if self.get(digest)?.is_none() {
            return Ok(false);
        }
        // Build once on first eviction, including for pre-existing stores.
        tx.execute_batch("CREATE INDEX IF NOT EXISTS parts_by_chunk ON parts(chunk)")
            .map_err(Error::other)?;
        let removed = tx
            .prepare("DELETE FROM parts WHERE object=? RETURNING chunk")
            .map_err(Error::other)?
            .query_map([digest], |row| row.get::<_, [u8; 32]>(0))
            .map_err(Error::other)?
            .collect::<rusqlite::Result<HashSet<_>>>()
            .map_err(Error::other)?;
        {
            let mut delete = tx
                .prepare(
                    "DELETE FROM chunks WHERE digest=?1 AND NOT EXISTS
                (SELECT 1 FROM parts WHERE chunk=?1)",
                )
                .map_err(Error::other)?;
            for chunk in removed {
                delete.execute([chunk]).map_err(Error::other)?;
            }
        }
        if tx
            .execute("DELETE FROM objects WHERE digest=?", [digest])
            .map_err(Error::other)?
            != 1
        {
            return Err(corrupt());
        }
        self.committed = None;
        tx.commit().map_err(Error::other)?;
        Ok(true)
    }

    /// Explicit maintenance. Verify every manifest and retain all bytes through
    /// the last indexed chunk, including any gaps left by failed admissions.
    pub fn reclaim_tail(&mut self) -> io::Result<u64> {
        self.require_offline()?;
        // Keep concurrent metadata writers out while get() uses this connection.
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)
            .map_err(Error::other)?;
        let healthy: bool = tx
            .query_row(
                "SELECT (SELECT integrity_check FROM pragma_integrity_check) = 'ok'
                AND NOT EXISTS (SELECT 1 FROM pragma_foreign_key_check)
                AND NOT EXISTS (SELECT digest FROM chunks EXCEPT SELECT chunk FROM parts)",
                [],
                |row| row.get(0),
            )
            .map_err(Error::other)?;
        if !healthy {
            return Err(corrupt());
        }
        let mut end = 0;
        {
            let mut chunks = tx
                .prepare("SELECT offset,len FROM chunks ORDER BY offset")
                .map_err(Error::other)?;
            let mut rows = chunks.query([]).map_err(Error::other)?;
            while let Some(row) = rows.next().map_err(Error::other)? {
                let offset: u64 = row.get(0).map_err(Error::other)?;
                let len: u64 = row.get(1).map_err(Error::other)?;
                if offset < end || !(1..=MAX as u64).contains(&len) {
                    return Err(corrupt());
                }
                end = offset.checked_add(len).ok_or_else(corrupt)?;
            }
        }
        {
            let mut objects = tx
                .prepare("SELECT digest FROM objects")
                .map_err(Error::other)?;
            let keys = objects
                .query_map([], |row| row.get(0))
                .map_err(Error::other)?;
            for key in keys {
                self.get(key.map_err(Error::other)?)?.ok_or_else(corrupt)?;
            }
        }
        let reclaimed = self.payload.discard_unpublished_tail(end)?;
        tx.rollback().map_err(Error::other)?;
        Ok(reclaimed)
    }

    pub fn put(&mut self, digest: [u8; 32], data: &[u8]) -> io::Result<()> {
        if data.len() > OBJECT_LIMIT || Sha256::digest(data)[..] != digest {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid object length or digest",
            ));
        }
        if self.get(digest)?.is_some() {
            return Ok(());
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::other)?;
        // BEGIN IMMEDIATE fences other writers. data_version changes for commits
        // on other connections, not our own inserts.
        let version: i64 = tx
            .prepare_cached("PRAGMA data_version")
            .map_err(Error::other)?
            .query_row([], |row| row.get(0))
            .map_err(Error::other)?;
        let (objects, parts) = match &self.committed {
            Some(usage) if usage.version == version => (usage.objects, usage.parts),
            _ => {
                let (objects, parts) = counts(&tx)?;
                self.committed = Some(Usage {
                    version,
                    objects,
                    parts,
                });
                (objects, parts)
            }
        };
        if objects >= self.max_objects || parts > self.max_parts {
            return Err(full());
        }
        let mut manifest = Vec::new();
        let mut seen = HashSet::new();
        let mut missing = Vec::new();
        let mut end = self.payload.len();
        {
            let mut lookup = tx
                .prepare("SELECT offset,len FROM chunks WHERE digest=?")
                .map_err(Error::other)?;
            for part in split(data) {
                if manifest.len() as u64 >= self.max_parts.saturating_sub(parts) {
                    return Err(full());
                }
                let key: [u8; 32] = if part.len() == data.len() {
                    digest
                } else {
                    Sha256::digest(part).into()
                };
                manifest.push(key);
                if !seen.insert(key) {
                    continue;
                }
                let existing = lookup
                    .query_row([key], |r| {
                        Ok(Location {
                            offset: r.get(0)?,
                            len: r.get(1)?,
                            digest: key,
                        })
                    })
                    .optional()
                    .map_err(Error::other)?;
                if let Some(loc) = existing {
                    if self.payload.read(&loc)? != part {
                        return Err(corrupt());
                    }
                } else {
                    end = end
                        .checked_add(part.len() as u64)
                        .filter(|&n| n <= self.max_bytes)
                        .ok_or_else(full)?;
                    missing.push(part);
                }
            }
        }
        // Every new extent is durable before its manifest commits. Failed groups
        // or transactions leave unreferenced bytes charged to the segment.
        for group in missing.chunks(GROUP_SIZE) {
            for loc in self.payload.append_batch(group)? {
                tx.execute(
                    "INSERT INTO chunks VALUES(?,?,?)",
                    params![loc.digest, loc.offset, loc.len],
                )
                .map_err(Error::other)?;
            }
        }
        tx.execute(
            "INSERT INTO objects VALUES(?,?)",
            params![digest, data.len()],
        )
        .map_err(Error::other)?;
        {
            let mut insert = tx
                .prepare("INSERT INTO parts VALUES(?,?,?)")
                .map_err(Error::other)?;
            for (seq, key) in manifest.iter().enumerate() {
                insert
                    .execute(params![digest, seq, key])
                    .map_err(Error::other)?;
            }
        }
        // A failed COMMIT may leave the outcome uncertain. Recount on retry.
        self.committed = None;
        tx.commit().map_err(Error::other)?;
        self.committed = Some(Usage {
            version,
            objects: objects + 1,
            parts: parts + manifest.len() as u64,
        });
        Ok(())
    }

    /// Create one read-only connection per worker. Drop all handles before maintenance.
    pub fn reader(&self) -> io::Result<CasReader> {
        let payload = self.payload.reader()?;
        let db = Connection::open_with_flags(&self.index, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(Error::other)?;
        db.execute_batch("PRAGMA query_only=ON;")
            .map_err(Error::other)?;
        Ok(CasReader { db, payload })
    }

    pub fn get(&self, digest: [u8; 32]) -> io::Result<Option<Vec<u8>>> {
        get_verified(&self.db, digest, |loc| self.payload.read(loc))
    }
}

/// A movable read handle. Each lookup sees preceding commits. The payload
/// stays locked even if the writer closes before this handle.
pub struct CasReader {
    db: Connection,
    payload: SegmentReader,
}

impl CasReader {
    pub fn get(&self, digest: [u8; 32]) -> io::Result<Option<Vec<u8>>> {
        get_verified(&self.db, digest, |loc| self.payload.read_committed(loc))
    }
}

fn get_verified(
    db: &Connection,
    digest: [u8; 32],
    read: impl Fn(&Location) -> io::Result<Vec<u8>>,
) -> io::Result<Option<Vec<u8>>> {
    // One statement pins a manifest snapshot. LEFT JOIN preserves empty
    // objects and exposes missing chunk locations as decoding errors.
    let mut query = db
        .prepare_cached(
            "SELECT o.bytes,p.seq,c.offset,c.len,p.chunk FROM objects o
             LEFT JOIN parts p ON p.object=o.digest
             LEFT JOIN chunks c ON c.digest=p.chunk
             WHERE o.digest=? ORDER BY p.seq",
        )
        .map_err(Error::other)?;
    let mut rows = query.query([digest]).map_err(Error::other)?;
    let Some(mut row) = rows.next().map_err(Error::other)? else {
        return Ok(None);
    };
    let size: usize = row.get(0).map_err(Error::other)?;
    if size > OBJECT_LIMIT {
        return Err(corrupt());
    }
    let mut data = Vec::new();
    for expected in 0usize.. {
        let Some(seq) = row.get::<_, Option<usize>>(1).map_err(Error::other)? else {
            break;
        };
        let loc = Location {
            offset: row.get(2).map_err(Error::other)?,
            len: row.get(3).map_err(Error::other)?,
            digest: row.get(4).map_err(Error::other)?,
        };
        if seq != expected || loc.len == 0 || loc.len as usize > size - data.len() {
            return Err(corrupt());
        }
        if seq == 0 {
            // Segment::read verifies this same digest and returns exactly loc.len bytes.
            if loc.len as usize == size && loc.digest == digest {
                if rows.next().map_err(Error::other)?.is_some() {
                    return Err(corrupt());
                }
                return read(&loc).map(Some);
            }
            data.reserve_exact(size);
        }
        data.extend_from_slice(&read(&loc)?);
        let Some(next) = rows.next().map_err(Error::other)? else {
            break;
        };
        row = next;
    }
    if data.len() != size || Sha256::digest(&data)[..] != digest {
        return Err(corrupt());
    }
    Ok(Some(data))
}
