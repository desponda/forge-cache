use crate::MAX;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

/// A trusted manifest must bind this location to the correct segment.
#[derive(Clone, Debug)]
pub struct Location {
    pub offset: u64,
    pub len: u32,
    pub digest: [u8; 32],
}

/// Raw immutable chunks. Cooperating writers take an exclusive advisory lock.
pub struct Segment {
    file: Arc<File>,
    max_bytes: u64,
    end: u64,
    failed: bool,
}

impl Segment {
    pub fn create(path: &Path, max_bytes: u64) -> io::Result<Self> {
        Self::acquire(File::create_new(path)?, path, max_bytes)
    }

    /// Unpublished tails consume capacity. Validate committed locations separately.
    pub fn open(path: &Path, max_bytes: u64) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        Self::acquire(file, path, max_bytes)
    }

    fn acquire(file: File, path: &Path, max_bytes: u64) -> io::Result<Self> {
        // Another opener can append and close between create_new and try_lock.
        // Even the creator must recover the actual end under the lock.
        file.try_lock()?;
        let metadata = file.metadata()?;
        let end = metadata.len();
        if !metadata.is_file() || end > max_bytes {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid segment or capacity",
            ));
        }
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        file.sync_all()?;
        File::open(parent)?.sync_all()?;
        Ok(Self {
            file: Arc::new(file),
            max_bytes,
            end,
            failed: false,
        })
    }

    /// Reserved bytes, including any uncertain tail after an I/O failure.
    pub fn len(&self) -> u64 {
        self.end
    }

    pub fn is_empty(&self) -> bool {
        self.end == 0
    }

    pub fn append(&mut self, data: &[u8]) -> io::Result<Location> {
        let offset = self.write_group(&[data])?;
        Ok(location(offset, data))
    }

    /// Explicit group commit. Return locations only after one successful sync.
    /// A failed group may leave an unpublished tail on disk.
    pub fn append_batch(&mut self, chunks: &[&[u8]]) -> io::Result<Vec<Location>> {
        let mut offset = self.write_group(chunks)?;
        let mut locations = Vec::with_capacity(chunks.len());
        for data in chunks {
            locations.push(location(offset, data));
            offset += data.len() as u64;
        }
        Ok(locations)
    }

    fn write_group(&mut self, chunks: &[&[u8]]) -> io::Result<u64> {
        if self.failed {
            return Err(Error::other("segment requires recovery"));
        }
        if !(1..=64).contains(&chunks.len()) {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid chunk count"));
        }
        let mut bytes = 0;
        for data in chunks {
            if !(1..=MAX).contains(&data.len()) {
                return Err(Error::new(ErrorKind::InvalidInput, "invalid chunk length"));
            }
            bytes += data.len();
        }
        if bytes > 4 * 1024 * 1024 {
            return Err(Error::new(ErrorKind::InvalidInput, "batch exceeds 4 MiB"));
        }
        let start = self.end;
        let end = start
            .checked_add(bytes as u64)
            .filter(|&n| n <= self.max_bytes && n <= i64::MAX as u64)
            .ok_or_else(|| Error::new(ErrorKind::StorageFull, "segment capacity exceeded"))?;

        // A failed write or sync may have persisted any prefix. Never reuse it.
        self.failed = true;
        self.end = end;
        let mut offset = start;
        for data in chunks {
            self.file.write_all_at(data, offset)?;
            offset += data.len() as u64;
        }
        self.file.sync_data()?;
        self.failed = false;
        Ok(start)
    }

    #[cfg(feature = "reference")]
    pub(crate) fn has_readers(&self) -> bool {
        Arc::strong_count(&self.file) > 1
    }

    // Only for the owning CAS after verifying its index under a writer fence.
    #[cfg(feature = "reference")]
    pub(crate) fn discard_unpublished_tail(&mut self, end: u64) -> io::Result<u64> {
        if self.failed {
            return Err(Error::other("segment requires recovery"));
        }
        if end > self.end || self.file.metadata()?.len() != self.end {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "inconsistent segment length",
            ));
        }
        let reclaimed = self.end - end;
        if reclaimed != 0 {
            self.failed = true;
            self.file.set_len(end)?;
            self.file.sync_all()?;
            self.end = end;
            self.failed = false;
        }
        Ok(reclaimed)
    }

    pub fn read(&self, loc: &Location) -> io::Result<Vec<u8>> {
        read_verified(&self.file, self.end, loc)
    }

    /// The shared file description keeps the writer lock until the last reader drops.
    pub fn reader(&self) -> io::Result<SegmentReader> {
        if self.failed {
            return Err(Error::other("segment requires recovery"));
        }
        Ok(SegmentReader {
            file: Arc::clone(&self.file),
            end: self.end,
        })
    }
}

fn location(offset: u64, data: &[u8]) -> Location {
    Location {
        offset,
        len: data.len() as u32,
        digest: Sha256::digest(data).into(),
    }
}

/// Reads are bounded by the segment length at snapshot creation.
pub struct SegmentReader {
    file: Arc<File>,
    end: u64,
}

impl SegmentReader {
    // Only the CAS index can authorize an extent beyond the original snapshot.
    // The writer syncs all bytes before committing new immutable locations.
    #[cfg(feature = "reference")]
    pub(crate) fn read_committed(&self, loc: &Location) -> io::Result<Vec<u8>> {
        if loc
            .offset
            .checked_add(u64::from(loc.len))
            .is_some_and(|end| end > self.end)
        {
            return read_verified(&self.file, self.file.metadata()?.len(), loc);
        }
        self.read(loc)
    }

    pub fn read(&self, loc: &Location) -> io::Result<Vec<u8>> {
        read_verified(&self.file, self.end, loc)
    }
}

fn read_verified(file: &File, limit: u64, loc: &Location) -> io::Result<Vec<u8>> {
    let len = loc.len as usize;
    if !(1..=MAX).contains(&len)
        || loc
            .offset
            .checked_add(u64::from(loc.len))
            .is_none_or(|end| end > limit)
    {
        return Err(Error::new(ErrorKind::InvalidData, "invalid chunk range"));
    }
    let mut data = vec![0; len];
    file.read_exact_at(&mut data, loc.offset)?;
    if Sha256::digest(&data)[..] != loc.digest {
        return Err(Error::new(ErrorKind::InvalidData, "chunk digest mismatch"));
    }
    Ok(data)
}

#[test]
fn delayed_creator_observes_writes_by_an_earlier_lock_holder() {
    let path = std::env::temp_dir().join(format!("forge-create-{}", std::process::id()));
    let descriptor = File::create_new(&path).unwrap();
    let mut opener = Segment::open(&path, 8).unwrap();
    let first = opener.append(b"first").unwrap();
    drop(opener);
    let mut creator = Segment::acquire(descriptor, &path, 8).unwrap();
    std::fs::remove_file(path).unwrap();
    assert_eq!(creator.append(b"end").unwrap().offset, 5);
    assert_eq!(creator.read(&first).unwrap(), b"first");
}
