use crate::MAX;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::Path;

/// A trusted manifest must bind this location to the correct segment.
#[derive(Clone, Debug)]
pub struct Location {
    pub offset: u64,
    pub len: u32,
    pub digest: [u8; 32],
}

/// Raw immutable chunks. Cooperating writers take an exclusive advisory lock.
pub struct Segment {
    file: File,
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
            file,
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
        if self.failed {
            return Err(Error::other("segment requires recovery"));
        }
        if !(1..=MAX).contains(&data.len()) {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid chunk length"));
        }
        let offset = self.end;
        let end = offset
            .checked_add(data.len() as u64)
            .filter(|&n| n <= self.max_bytes && n <= i64::MAX as u64)
            .ok_or_else(|| Error::new(ErrorKind::StorageFull, "segment capacity exceeded"))?;

        // A failed write or sync may have persisted any prefix. Never reuse it.
        self.failed = true;
        self.end = end;
        self.file.write_all_at(data, offset)?;
        self.file.sync_data()?;
        self.failed = false;
        Ok(Location {
            offset,
            len: data.len() as u32,
            digest: Sha256::digest(data).into(),
        })
    }

    pub fn read(&self, loc: &Location) -> io::Result<Vec<u8>> {
        let len = loc.len as usize;
        if !(1..=MAX).contains(&len)
            || loc
                .offset
                .checked_add(u64::from(loc.len))
                .is_none_or(|end| end > self.end)
        {
            return Err(Error::new(ErrorKind::InvalidData, "invalid chunk range"));
        }
        let mut data = vec![0; len];
        self.file.read_exact_at(&mut data, loc.offset)?;
        if Sha256::digest(&data)[..] != loc.digest {
            return Err(Error::new(ErrorKind::InvalidData, "chunk digest mismatch"));
        }
        Ok(data)
    }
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
