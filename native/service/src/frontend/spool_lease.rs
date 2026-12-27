//! Bounded anonymous scratch owned by one process per directory.
//!
//! The directory descriptor itself carries an exclusive flock. A sealed spool
//! keeps that descriptor alive through its reservation, including while Arc
//! replay readers retain the spool after the router drops its lease handle.

use forge_service::store::LARGE_OBJECT_LIMIT;
use rustix::fs::{Mode, OFlags, open, openat};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, TryLockError},
    io::{self, ErrorKind, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, sleep_until},
};

struct Usage {
    files: usize,
    bytes: u64,
    background: bool,
    handoff: bool,
}

struct Inner {
    root: File,
    max_files: usize,
    max_bytes: u64,
    usage: Mutex<Usage>,
    #[cfg(test)]
    files_created: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
pub(crate) struct SpoolLease {
    inner: Arc<Inner>,
}

/// One reserved anonymous file being filled sequentially.
pub(crate) struct SpoolWriter {
    file: File,
    reservation: Reservation,
    written: u64,
    hash: Sha256,
    block: Sha256,
    proofs: Vec<[u8; 32]>,
}

/// Immutable read-only spool. Keep this in an Arc for independent replayers.
pub(crate) struct SpoolFile {
    // Field order matters: close the file before releasing its reservation.
    file: File,
    _reservation: Reservation,
    len: u64,
    proofs: Vec<[u8; 32]>,
    #[cfg(test)]
    replay_reads: Mutex<(usize, usize)>,
}

pub(super) struct Reservation {
    inner: Arc<Inner>,
    bytes: u64,
    background: bool,
    handoff: Option<OwnedSemaphorePermit>,
}

enum Admission {
    Foreground,
    Background { leave_room: bool },
    Handoff(OwnedSemaphorePermit),
}

const READ_WINDOW: usize = 64 << 10;
const PROBE_BYTES: &[u8; 8] = b"Fspool!\0";
const BACKGROUND_GRACE: Duration = Duration::from_millis(50);
const BACKGROUND_WAIT: Duration = Duration::from_secs(2);
const BACKGROUND_POLL: Duration = Duration::from_millis(25);

impl SpoolLease {
    /// Exclusively lease a dedicated directory and bound aggregate scratch.
    /// A second process or independently opened lease on this root gets busy.
    pub(crate) fn open(root: &Path, max_files: usize, max_bytes: u64) -> io::Result<Self> {
        let root = File::from(open(
            root,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        Self::from_root(root, max_files, max_bytes)
    }

    /// The supervisor probes scratch before claiming the cache root and
    /// retains a copy of the locked open file description across exec.
    pub(crate) fn clone_directory(&self) -> io::Result<File> {
        self.inner.root.try_clone()
    }

    pub(crate) fn inherit(
        path: &Path,
        root: File,
        max_files: usize,
        max_bytes: u64,
    ) -> io::Result<Self> {
        let expected = path.symlink_metadata()?;
        let held = root.metadata()?;
        if !expected.is_dir() || (expected.dev(), expected.ino()) != (held.dev(), held.ino()) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "supervised scratch directory changed during startup",
            ));
        }
        Self::from_root(root, max_files, max_bytes)
    }

    fn from_root(root: File, max_files: usize, max_bytes: u64) -> io::Result<Self> {
        if max_files == 0 || max_bytes == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "spool limits must be nonzero",
            ));
        }
        // On Linux the inherited directory shares the supervisor's flock.
        // A separately opened file description is excluded until both exit.
        root.try_lock().map_err(lock_error)?;
        let lease = Self {
            inner: Arc::new(Inner {
                root,
                max_files,
                max_bytes,
                #[cfg(test)]
                files_created: std::sync::atomic::AtomicUsize::new(0),
                usage: Mutex::new(Usage {
                    files: 0,
                    bytes: 0,
                    background: false,
                    handoff: false,
                }),
            }),
        };
        lease.probe()?;
        Ok(lease)
    }

    /// Prove anonymous create, write, seal and positional read before serving.
    /// The probe uses at most one byte-budgeted anonymous file and drops it
    /// before the lease becomes visible to callers.
    fn probe(&self) -> io::Result<()> {
        let len = usize::try_from(self.inner.max_bytes.min(PROBE_BYTES.len() as u64))
            .expect("probe length fits usize");
        let expected = &PROBE_BYTES[..len];
        let spool = self
            .create(len as u64)?
            .append(0, expected)?
            .seal(Sha256::digest(expected).into())?;

        let mut actual = [0; PROBE_BYTES.len()];
        let mut offset = 0;
        while offset < len {
            let read = spool.read_at(&mut actual[offset..len], offset as u64)?;
            if read == 0 {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "spool startup probe ended early",
                ));
            }
            offset += read;
        }
        if &actual[..len] != expected || spool.read_at(&mut actual[..1], len as u64)? != 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "spool startup probe returned unexpected bytes",
            ));
        }
        Ok(())
    }

    /// Account for the full request before starting an expensive owner
    /// read. A miss drops the reservation without ever opening a file.
    pub(super) fn reserve(&self, len: u64) -> io::Result<Reservation> {
        Reservation::take(&self.inner, len, Admission::Foreground)
    }

    pub(super) fn reserve_handoff(
        &self,
        len: u64,
        entry: OwnedSemaphorePermit,
    ) -> io::Result<Reservation> {
        Reservation::take(&self.inner, len, Admission::Handoff(entry))
    }

    /// Give foreground arrivals a short preference before borrowing the
    /// final slot. Waiters own no reservation and retry only allocator pressure.
    pub(super) async fn reserve_background(&self, len: u64) -> io::Result<Reservation> {
        let start = Instant::now();
        let grace = start + BACKGROUND_GRACE;
        let deadline = start + BACKGROUND_WAIT;
        loop {
            let now = Instant::now();
            if let Some(reservation) = self.try_background(len, now - start)? {
                if Instant::now() >= deadline {
                    return Err(busy());
                }
                return Ok(reservation);
            }
            let next = (now + BACKGROUND_POLL).min(deadline);
            sleep_until(if now < grace { next.min(grace) } else { next }).await;
        }
    }

    fn try_background(&self, len: u64, elapsed: Duration) -> io::Result<Option<Reservation>> {
        if elapsed >= BACKGROUND_WAIT {
            return Err(busy());
        }
        let mode = Admission::Background {
            leave_room: elapsed < BACKGROUND_GRACE,
        };
        match Reservation::take(&self.inner, len, mode) {
            Ok(reservation) => Ok(Some(reservation)),
            Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    }

    #[cfg(test)]
    pub(super) fn files_created(&self) -> usize {
        self.inner
            .files_created
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn create(&self, len: u64) -> io::Result<SpoolWriter> {
        self.reserve(len)?.create()
    }
}

impl Reservation {
    pub(super) fn create(self) -> io::Result<SpoolWriter> {
        let len = self.bytes;
        let file = temporary(&self.inner.root)?;
        #[cfg(test)]
        self.inner
            .files_created
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(SpoolWriter {
            file,
            reservation: self,
            written: 0,
            hash: Sha256::new(),
            block: Sha256::new(),
            proofs: Vec::with_capacity(len.div_ceil(READ_WINDOW as u64) as usize),
        })
    }
}

impl SpoolWriter {
    /// Consume the writer so an append error cannot leave a reusable partial
    /// spool. Offsets must exactly match the previous accepted frame.
    pub(crate) fn append(mut self, offset: u64, bytes: &[u8]) -> io::Result<Self> {
        self.write_frame(offset, bytes)?;
        Ok(self)
    }

    // On quota pressure discard the partial file, but keep the hash of
    // prior complete frames to authenticate the remaining owner stream.
    pub(super) fn append_or_drain(
        mut self,
        offset: u64,
        bytes: &[u8],
    ) -> io::Result<Result<Self, Sha256>> {
        match self.write_frame(offset, bytes) {
            Ok(()) => Ok(Ok(self)),
            Err(error) if capacity_error(&error) => {
                self.hash.update(bytes);
                Ok(Err(self.hash))
            }
            Err(error) => Err(error),
        }
    }

    fn write_frame(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if offset != self.written {
            return Err(invalid("unexpected spool offset"));
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .filter(|&end| end <= self.reservation.bytes)
            .ok_or_else(|| invalid("spool exceeds declared length"))?;
        self.file.write_all(bytes)?;
        self.hash.update(bytes);
        // Input frame boundaries are arbitrary. Authenticate file-aligned
        // windows against the incoming stream, never against a disk reread.
        let mut rest = bytes;
        while !rest.is_empty() {
            let remaining = READ_WINDOW - (self.written % READ_WINDOW as u64) as usize;
            let (part, tail) = rest.split_at(rest.len().min(remaining));
            self.block.update(part);
            self.written += part.len() as u64;
            if part.len() == remaining || self.written == self.reservation.bytes {
                self.proofs.push(self.block.finalize_reset().into());
            }
            rest = tail;
        }
        debug_assert_eq!(self.written, end);
        Ok(())
    }

    /// Seal only an exact-length file and return an Arc owner for replay readers. The directory lease follows
    /// that Arc until the final reader is dropped.
    pub(crate) fn seal(self, expected: [u8; 32]) -> io::Result<Arc<SpoolFile>> {
        if self.written != self.reservation.bytes {
            return Err(invalid("spool shorter than declared length"));
        }
        if <[u8; 32]>::from(self.hash.clone().finalize()) != expected {
            return Err(invalid("spool digest mismatch"));
        }
        let reader = read_only(&self.file)?;
        let actual_len = reader.metadata()?.len();
        if actual_len != self.reservation.bytes {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "spool length changed before sealing",
            ));
        }
        let Self {
            file, reservation, ..
        } = self;
        drop(file);
        Ok(Arc::new(SpoolFile {
            file: reader,
            len: reservation.bytes,
            _reservation: reservation,
            proofs: self.proofs,
            #[cfg(test)]
            replay_reads: Mutex::new((0, 0)),
        }))
    }
}

impl SpoolFile {
    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// Read no bytes outside the length authenticated by `SpoolWriter::seal`.
    pub(crate) fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        if offset > self.len {
            return Err(invalid("read exceeds sealed spool length"));
        }
        if buffer.is_empty() || offset == self.len {
            return Ok(0);
        }
        let index = offset / READ_WINDOW as u64;
        let start = index * READ_WINDOW as u64;
        let size = (self.len - start).min(READ_WINDOW as u64) as usize;
        let skip = (offset - start) as usize;
        let count = buffer.len().min(size - skip);
        let expected = self
            .proofs
            .get(index as usize)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing spool proof"))?;
        let check = |bytes: &mut [u8]| -> io::Result<()> {
            #[cfg(test)]
            {
                let mut work = self.replay_reads.lock().unwrap();
                work.0 += 1;
                work.1 += bytes.len();
            }
            self.file.read_exact_at(bytes, start).map_err(|error| {
                if error.kind() == ErrorKind::UnexpectedEof {
                    io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "spool truncated before sealed length",
                    )
                } else {
                    error
                }
            })?;
            if <[u8; 32]>::from(Sha256::digest(bytes)) != *expected {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "changed spool block",
                ));
            }
            Ok(())
        };
        if count == size {
            check(&mut buffer[..size])?;
        } else {
            let mut block = vec![0; size];
            check(&mut block)?;
            buffer[..count].copy_from_slice(&block[skip..skip + count]);
        }
        Ok(count)
    }

    /// Logical positioned-read requests, including reads whose proof fails.
    #[cfg(test)]
    pub(crate) fn replay_reads(&self) -> (usize, usize) {
        *self.replay_reads.lock().unwrap()
    }
}

#[cfg(test)]
impl SpoolFile {
    pub(crate) fn truncate_for_test(&self, len: u64) -> io::Result<()> {
        use std::fs::OpenOptions;
        OpenOptions::new()
            .write(true)
            .open(format!("/proc/self/fd/{}", self.file.as_raw_fd()))?
            .set_len(len)
    }
}

impl Reservation {
    fn take(inner: &Arc<Inner>, bytes: u64, admission: Admission) -> io::Result<Self> {
        if bytes > inner.max_bytes {
            return Err(invalid("spool exceeds byte limit"));
        }
        let mut usage = inner
            .usage
            .lock()
            .map_err(|_| io::Error::other("spool budget unavailable"))?;
        let next_files = usage
            .files
            .checked_add(1)
            .filter(|&files| files <= inner.max_files)
            .ok_or_else(busy)?;
        let next_bytes = usage
            .bytes
            .checked_add(bytes)
            .filter(|&total| total <= inner.max_bytes)
            .ok_or_else(busy)?;
        let background = if let Admission::Background { leave_room } = admission {
            let foreground_bytes = inner.max_bytes.min(LARGE_OBJECT_LIMIT as u64);
            let leaves_room =
                next_files < inner.max_files && inner.max_bytes - next_bytes >= foreground_bytes;
            if usage.background || (leave_room && !leaves_room) {
                return Err(busy());
            }
            true
        } else {
            false
        };
        let handoff = if let Admission::Handoff(entry) = admission {
            if usage.handoff || inner.max_files < 2 {
                return Err(busy());
            }
            Some(entry)
        } else {
            None
        };
        usage.files = next_files;
        usage.bytes = next_bytes;
        usage.background |= background;
        usage.handoff |= handoff.is_some();
        Ok(Self {
            inner: Arc::clone(inner),
            bytes,
            background,
            handoff,
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut usage) = self.inner.usage.lock() {
            debug_assert!(usage.files > 0 && usage.bytes >= self.bytes);
            debug_assert!(!self.background || usage.background);
            debug_assert!(self.handoff.is_none() || usage.handoff);
            usage.files -= 1;
            usage.bytes -= self.bytes;
            if self.background {
                usage.background = false;
            }
            if self.handoff.is_some() {
                usage.handoff = false;
            }
        }
    }
}

fn temporary(root: &File) -> io::Result<File> {
    Ok(File::from(openat(
        root,
        ".",
        OFlags::TMPFILE | OFlags::EXCL | OFlags::RDWR | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?))
}

fn read_only(file: &File) -> io::Result<File> {
    // Reopen through procfs instead of try_clone, which shares the writable
    // open-file description and its cursor with the producer.
    let reader = File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    let from = file.metadata()?;
    let to = reader.metadata()?;
    if !to.is_file() || to.nlink() != 0 || (from.dev(), from.ino()) != (to.dev(), to.ino()) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "unexpected anonymous spool file",
        ));
    }
    Ok(reader)
}

fn lock_error(error: TryLockError) -> io::Error {
    match error {
        TryLockError::WouldBlock => busy(),
        TryLockError::Error(error) => error,
    }
}

pub(super) fn capacity_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded | ErrorKind::WouldBlock
    )
}

fn busy() -> io::Error {
    io::Error::new(ErrorKind::WouldBlock, "spool directory or budget busy")
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod background_tests;

#[cfg(test)]
pub(crate) mod isolation;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::Sha256;
    use std::{sync::Barrier, thread};

    fn digest(bytes: &[u8]) -> [u8; 32] {
        Sha256::digest(bytes).into()
    }

    fn kind<T>(result: io::Result<T>) -> ErrorKind {
        result
            .err()
            .expect("expected spool admission failure")
            .kind()
    }

    #[test]
    fn startup_probe_releases_its_entire_file_and_byte_reservation() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 1, 8).unwrap();
        let spool = lease
            .create(8)
            .unwrap()
            .append(0, PROBE_BYTES)
            .unwrap()
            .seal(digest(PROBE_BYTES))
            .unwrap();
        let mut actual = [0; 8];
        assert_eq!(spool.read_at(&mut actual, 0).unwrap(), actual.len());
        assert_eq!(&actual, PROBE_BYTES);
        assert_eq!(spool.read_at(&mut [0], 8).unwrap(), 0);
        assert_eq!(kind(lease.create(1)), ErrorKind::WouldBlock);
    }

    #[test]
    fn failed_open_propagates_and_retry_uses_corrected_root() {
        let parent = Dir::new();
        let root = parent.0.join("spool-root");
        std::fs::write(&root, b"not a directory").unwrap();
        assert_eq!(
            kind(SpoolLease::open(&root, 1, 8)),
            ErrorKind::NotADirectory
        );

        std::fs::remove_file(&root).unwrap();
        std::fs::create_dir(&root).unwrap();
        let lease = SpoolLease::open(&root, 1, 8).unwrap();
        let spool = lease
            .create(8)
            .unwrap()
            .append(0, PROBE_BYTES)
            .unwrap()
            .seal(digest(PROBE_BYTES))
            .unwrap();
        assert_eq!(spool.len(), 8);
    }

    #[test]
    fn one_concurrent_open_wins_and_different_roots_are_independent() {
        let dir = Dir::new();
        let other = Dir::new();
        let start = Arc::new(Barrier::new(3));
        let attempted = Arc::new(Barrier::new(3));
        let mut workers = Vec::new();
        for _ in 0..2 {
            let path = dir.0.clone();
            let start = Arc::clone(&start);
            let attempted = Arc::clone(&attempted);
            workers.push(thread::spawn(move || {
                start.wait();
                let lease = SpoolLease::open(&path, 2, 16 << 20);
                attempted.wait();
                lease.is_ok()
            }));
        }
        start.wait();
        attempted.wait();
        assert_eq!(
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .filter(|won| *won)
                .count(),
            1
        );
        assert!(SpoolLease::open(&other.0, 2, 16 << 20).is_ok());
    }

    #[test]
    fn limits_cover_live_spools_and_release_only_after_the_last_arc() {
        isolation::run(
            module_path!(),
            "limits_cover_live_spools_and_release_only_after_the_last_arc",
            exercise_last_reference,
        );
    }

    fn exercise_last_reference() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, 8).unwrap();
        let spool = lease
            .create(5)
            .unwrap()
            .append(0, b"hello")
            .unwrap()
            .seal(digest(b"hello"))
            .unwrap();
        let reader_owner = Arc::clone(&spool);
        assert_eq!(spool.len(), 5);
        let second = lease.create(1).unwrap();
        assert_eq!(kind(lease.create(1)), ErrorKind::WouldBlock);
        assert_eq!(kind(lease.create(4)), ErrorKind::WouldBlock);
        assert_eq!(kind(lease.create(9)), ErrorKind::InvalidInput);
        drop(second);

        drop(lease);
        assert_eq!(kind(SpoolLease::open(&dir.0, 2, 8)), ErrorKind::WouldBlock);
        drop(spool);
        assert_eq!(kind(SpoolLease::open(&dir.0, 2, 8)), ErrorKind::WouldBlock);
        assert_eq!(reader_owner.len(), 5);
        drop(reader_owner);
        assert!(SpoolLease::open(&dir.0, 2, 8).is_ok());
    }

    #[test]
    fn dropped_partial_writer_releases_its_reservation() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 1, 8).unwrap();
        let partial = lease.create(8).unwrap().append(0, b"four").unwrap();
        assert_eq!(kind(lease.create(1)), ErrorKind::WouldBlock);
        drop(partial);
        let full = lease
            .create(8)
            .unwrap()
            .append(0, b"12345678")
            .unwrap()
            .seal(digest(b"12345678"))
            .unwrap();
        assert_eq!(full.len(), 8);
    }

    #[test]
    fn frame_crossing_declared_end_leaves_prefix_and_releases_scratch() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, 10).unwrap();
        let other = lease
            .create(2)
            .unwrap()
            .append(0, b"ok")
            .unwrap()
            .seal(digest(b"ok"))
            .unwrap();
        let staged = lease.create(8).unwrap().append(0, b"1234567").unwrap();
        let witness = read_only(&staged.file).unwrap();

        // One byte would still fit. A two-byte frame must be rejected as
        // a whole, even with both reservations consuming the full budget.
        assert_eq!(kind(staged.append(7, b"89")), ErrorKind::InvalidInput);
        assert_eq!(witness.metadata().unwrap().len(), 7);
        let mut prefix = [0; 7];
        witness.read_exact_at(&mut prefix, 0).unwrap();
        assert_eq!(&prefix, b"1234567");
        drop(witness);

        let replacement = lease
            .create(8)
            .unwrap()
            .append(0, b"12345678")
            .unwrap()
            .seal(digest(b"12345678"))
            .unwrap();
        assert_eq!(replacement.len(), 8);
        let mut retained = [0; 2];
        assert_eq!(other.read_at(&mut retained, 0).unwrap(), retained.len());
        assert_eq!(&retained, b"ok");
    }

    #[test]
    fn same_length_damage_is_detected_before_replaying_even_a_short_range() {
        let dir = Dir::new();
        let data: Vec<_> = (0..READ_WINDOW * 2 + 5).map(|n| (n % 251) as u8).collect();
        let len = data.len() as u64;
        let lease = SpoolLease::open(&dir.0, 1, len).unwrap();
        let mut writer = lease.create(len).unwrap();
        let mut offset = 0;
        for bytes in data.chunks(37_001) {
            writer = writer.append(offset, bytes).unwrap();
            offset += bytes.len() as u64;
        }
        let sealed = writer.seal(digest(&data)).unwrap();
        let disk = std::fs::OpenOptions::new()
            .write(true)
            .open(format!("/proc/self/fd/{}", sealed.file.as_raw_fd()))
            .unwrap();
        let mut sample = [0; 3];
        for at in [1, READ_WINDOW + 3, READ_WINDOW * 2] {
            assert_eq!(sealed.read_at(&mut sample, at as u64).unwrap(), 3);
            assert_eq!(sample.as_slice(), &data[at..at + 3]);
            // Change an unrequested byte of the same block. A partial
            // range must have the same integrity checks as full replay.
            let bad = at + 4;
            disk.write_all_at(&[data[bad] ^ 1], bad as u64).unwrap();
            assert_eq!(
                sealed.read_at(&mut sample, at as u64).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            disk.write_all_at(&[data[bad]], bad as u64).unwrap();
        }
        assert_eq!(disk.metadata().unwrap().len(), len);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn handoff_write_pressure_keeps_the_verified_prefix_for_drain() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, 32).unwrap();
        let entry = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        let mut writer = lease
            .reserve_handoff(12, entry)
            .unwrap()
            .create()
            .unwrap()
            .append(0, b"keep")
            .unwrap();
        // Only this disposable writer is redirected. /dev/full returns
        // ENOSPC on write without allocating or filling a real volume.
        writer.file = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let mut hash = writer.append_or_drain(4, b"this").unwrap().err().unwrap();
        hash.update(b"tail");
        assert_eq!(<[u8; 32]>::from(hash.finalize()), digest(b"keepthistail"));
        assert!(lease.create(32).is_ok(), "failed capture released scratch");
    }

    #[test]
    fn seal_rejects_short_and_wrong_digest_payloads() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, 16).unwrap();
        let partial = lease.create(5).unwrap().append(0, b"four").unwrap();
        assert_eq!(kind(partial.seal(digest(b"four"))), ErrorKind::InvalidInput);
        let wrong = lease.create(5).unwrap().append(0, b"hello").unwrap();
        assert_eq!(kind(wrong.seal(digest(b"world"))), ErrorKind::InvalidInput);
        assert!(
            lease
                .create(5)
                .unwrap()
                .append(0, b"hello")
                .unwrap()
                .seal(digest(b"hello"))
                .is_ok()
        );
    }
}
