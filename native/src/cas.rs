use crate::segment::{Location, Segment};
use crate::{MAX, split};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Error, ErrorKind};
use std::path::Path;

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

/// Single-owner CAS. The segment lock spans the lifetime of the index.
pub struct Cas {
    db: Connection,
    payload: Segment,
    max_bytes: u64,
    max_objects: u64,
    max_parts: u64,
}

impl Cas {
    pub fn open(dir: &Path, max_bytes: u64, max_objects: u64, max_parts: u64) -> io::Result<Self> {
        let seg = dir.join("payload.seg");
        let index = dir.join("index.db");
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
        let db = Connection::open(index).map_err(Error::other)?;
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
            max_bytes,
            max_objects,
            max_parts,
        })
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
        let (objects, parts) = counts(&tx)?;
        if objects >= self.max_objects {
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
        tx.commit().map_err(Error::other)
    }

    pub fn get(&self, digest: [u8; 32]) -> io::Result<Option<Vec<u8>>> {
        let size: Option<usize> = self
            .db
            .query_row("SELECT bytes FROM objects WHERE digest=?", [digest], |r| {
                r.get(0)
            })
            .optional()
            .map_err(Error::other)?;
        let Some(size) = size else {
            return Ok(None);
        };
        if size > OBJECT_LIMIT {
            return Err(corrupt());
        }
        let mut data = Vec::with_capacity(size);
        let mut query = self
            .db
            .prepare(
                "SELECT seq,offset,len,chunk FROM parts LEFT JOIN chunks ON chunk=digest
             WHERE object=? ORDER BY seq",
            )
            .map_err(Error::other)?;
        let rows = query
            .query_map([digest], |r| {
                Ok((
                    r.get::<_, usize>(0)?,
                    Location {
                        offset: r.get(1)?,
                        len: r.get(2)?,
                        digest: r.get(3)?,
                    },
                ))
            })
            .map_err(Error::other)?;
        for (expected, row) in rows.enumerate() {
            let (seq, loc) = row.map_err(Error::other)?;
            if seq != expected || loc.len as usize > size - data.len() {
                return Err(corrupt());
            }
            data.extend_from_slice(&self.payload.read(&loc)?);
        }
        if data.len() != size || Sha256::digest(&data)[..] != digest {
            return Err(corrupt());
        }
        Ok(Some(data))
    }
}
