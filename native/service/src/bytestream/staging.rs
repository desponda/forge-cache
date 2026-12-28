//! Anonymous upload scratch for one standard owner. Create one budget per
//! owner and move each reservation, writer, or prepared upload into the blocking
//! job that uses it. Dropping an async waiter cannot release the job's lease.
use forge_service::store::{LargeRepeat, Store};
use rustix::fs::{Mode, OFlags, open, openat};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) const MAX_BYTES: u64 = forge_service::store::LARGE_OBJECT_LIMIT as u64;
const SLOTS: usize = 2;
const _: () = assert!(MAX_BYTES * SLOTS as u64 <= 256 << 20);

type Key = [u8; 32];

#[derive(Clone)]
pub(crate) struct Budget {
    pub(super) views: Arc<super::view::Published>,
    root: Arc<File>,
    slots: Arc<Semaphore>,
    min_free: u64,
    outstanding: Arc<AtomicU64>,
}

impl Budget {
    /// Open the owner directory and probe anonymous staging before serving.
    /// Run on a blocking thread. Both the filesystem and procfs must support
    /// the handoff. The directory descriptor pins the chosen filesystem.
    pub(crate) fn open_with_floor(root: &Path, min_free: u64) -> io::Result<Self> {
        let root = File::from(open(
            root,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let probe = temporary(&root)?;
        read_only(&probe)?;
        Ok(Self {
            root: Arc::new(root),
            views: Arc::default(),
            slots: Arc::new(Semaphore::new(SLOTS)),
            min_free,
            outstanding: Arc::default(),
        })
    }

    #[cfg(test)]
    fn open(root: &Path) -> io::Result<Self> {
        Self::open_with_floor(root, 0)
    }

    /// Take one full allowance before enqueueing blocking work. Each slot
    /// reserves up to 128 MiB through verification and consumption.
    pub(super) fn reserve(&self, key: Key, size: u64) -> io::Result<Reservation> {
        if size > MAX_BYTES {
            return Err(invalid("staged object exceeds 128 MiB"));
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, super::STAGING_BUSY))?;
        Ok(Reservation {
            root: Arc::clone(&self.root),
            min_free: self.min_free,
            outstanding: Arc::clone(&self.outstanding),
            slot,
            key,
            size,
        })
    }
}

pub(super) struct Reservation {
    root: Arc<File>,
    min_free: u64,
    outstanding: Arc<AtomicU64>,
    slot: OwnedSemaphorePermit,
    key: Key,
    size: u64,
}

// Before sampling free blocks, include the remaining frames of every
// already admitted writer. The two bounded staging slots cap this sum.
// A completed write can briefly be charged both here and on disk. That
// conservative bias avoids admitting two uploads against the same space.
struct Unwritten {
    total: Arc<AtomicU64>,
    remaining: u64,
}

impl Unwritten {
    fn account(&mut self, bytes: u64) {
        self.remaining -= bytes;
        self.total.fetch_sub(bytes, Ordering::AcqRel);
    }
}

impl Drop for Unwritten {
    fn drop(&mut self) {
        self.account(self.remaining);
    }
}

impl Reservation {
    /// Use the existing slot for an exact repeat without reserving disk bytes.
    pub(super) fn repeat(self) -> io::Result<RepeatWriter> {
        let proof = LargeRepeat::new(self.key, self.size)?;
        Ok(RepeatWriter {
            proof,
            slot: self.slot,
            size: self.size,
            written: 0,
        })
    }

    /// Create the anonymous file on a blocking thread. Failure drops the
    /// reservation together with the job.
    pub(super) fn open(self) -> io::Result<Writer> {
        self.open_checked(|root| {
            let stats = rustix::fs::fstatvfs(root)?;
            if stats.f_bavail > stats.f_blocks || stats.f_frsize == 0 {
                return Err(io::Error::from(io::ErrorKind::StorageFull));
            }
            stats
                .f_bavail
                .checked_mul(stats.f_frsize)
                .ok_or_else(|| io::Error::from(io::ErrorKind::StorageFull))
        })
    }

    fn open_checked(self, available: impl FnOnce(&File) -> io::Result<u64>) -> io::Result<Writer> {
        // Advisory admission on the pinned filesystem. The store also
        // checks headroom for missing chunks while scratch is still live.
        let pending = if self.min_free == 0 {
            None
        } else {
            let previous = self.outstanding.fetch_add(self.size, Ordering::AcqRel);
            let charge = Unwritten {
                total: self.outstanding,
                remaining: self.size,
            };
            if available(&self.root)?
                .checked_sub(previous + self.size)
                .is_none_or(|n| n < self.min_free)
            {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "scratch space reserve",
                ));
            }
            Some(charge)
        };
        Ok(Writer {
            file: temporary(&self.root)?,
            pending,
            slot: self.slot,
            key: self.key,
            size: self.size,
            written: 0,
        })
    }
}

pub(super) struct RepeatWriter {
    proof: LargeRepeat,
    slot: OwnedSemaphorePermit,
    size: u64,
    written: u64,
}

impl RepeatWriter {
    /// Consume the writer so a failed frame also releases its reservation.
    pub(super) fn append(mut self, offset: u64, bytes: &[u8]) -> io::Result<Self> {
        if offset != self.written {
            return Err(invalid("unexpected staging offset"));
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .filter(|&end| end <= self.size)
            .ok_or_else(|| invalid("staged upload exceeds declared size"))?;
        self.proof.push(bytes)?;
        self.written = end;
        Ok(self)
    }

    /// Called only after the request has finished and the stream reached EOF.
    pub(super) fn prepare(self) -> io::Result<Prepared> {
        if self.written != self.size {
            return Err(invalid("staged upload is shorter than declared size"));
        }
        let Self {
            proof, slot, size, ..
        } = self;
        let admit = proof.prepare()?;
        Ok(Prepared {
            size,
            commit: Box::new(move |store| {
                let _slot = slot;
                admit(store)
            }),
        })
    }
}

pub(super) struct Writer {
    // Close the file before releasing the budget.
    file: File,
    pending: Option<Unwritten>,
    slot: OwnedSemaphorePermit,
    key: Key,
    size: u64,
    written: u64,
}

impl Writer {
    /// Append in a blocking job. Consuming self makes write failures terminal,
    /// even when the kernel accepted only a prefix of the frame.
    pub(super) fn append(mut self, offset: u64, bytes: &[u8]) -> io::Result<Self> {
        if offset != self.written {
            return Err(invalid("unexpected staging offset"));
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .filter(|&end| end <= self.size)
            .ok_or_else(|| invalid("staged upload exceeds declared size"))?;
        self.file.write_all(bytes)?;
        if let Some(pending) = &mut self.pending {
            pending.account(bytes.len() as u64);
        }
        self.written = end;
        Ok(self)
    }

    /// After clean request EOF, close the writable descriptor and verify and
    /// chunk the resulting anonymous file in the same blocking job.
    pub(super) fn prepare(self) -> io::Result<Prepared> {
        let (key, size) = (self.key, self.size);
        let reader = self.seal()?;
        let commit = Store::prepare_large(key, size, reader)?;
        Ok(Prepared {
            size,
            commit: Box::new(commit),
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_cycle(self) -> io::Result<PreparedCycle> {
        let (key, size) = (self.key, self.size);
        let commit = forge_service::store::LargeCycle::prepare_large(key, size, self.seal()?)?;
        Ok(PreparedCycle {
            size,
            commit: Box::new(commit),
        })
    }

    fn seal(self) -> io::Result<Sealed> {
        if self.written != self.size {
            return Err(invalid("staged upload is shorter than declared size"));
        }
        let reader = read_only(&self.file)?;
        let Self {
            file, slot, size, ..
        } = self;
        drop(file);
        // Keep the lease inside the reader before doing any I/O. On failure
        // its file closes before the permit becomes available again.
        let sealed = Sealed {
            file: reader,
            _slot: slot,
        };
        if sealed.file.metadata()?.len() != size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "staging file length changed",
            ));
        }
        Ok(sealed)
    }
}

type Commit = Box<dyn FnOnce(&mut Store) -> io::Result<()> + Send>;

pub(super) struct Prepared {
    size: u64,
    commit: Commit,
}

impl Prepared {
    pub(super) fn admit(self, store: &mut Store) -> io::Result<u64> {
        (self.commit)(store)?;
        Ok(self.size)
    }
}

#[cfg(target_os = "linux")]
type CycleCommit = Box<dyn FnOnce(&mut forge_service::store::LargeCycle) -> io::Result<()> + Send>;

#[cfg(target_os = "linux")]
pub(crate) struct PreparedCycle {
    size: u64,
    commit: CycleCommit,
}

#[cfg(target_os = "linux")]
impl PreparedCycle {
    pub(crate) fn admit(self, owner: &mut forge_service::store::LargeCycle) -> io::Result<u64> {
        (self.commit)(owner)?;
        Ok(self.size)
    }
}

struct Sealed {
    file: File,
    _slot: OwnedSemaphorePermit,
}

impl Read for Sealed {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }
}

impl Seek for Sealed {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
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
    // Reopening through procfs changes the access mode. File::try_clone would
    // duplicate the writable description. Keep the descriptor private so its
    // lifetime always follows the owning permit.
    let reader = File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    let from = file.metadata()?;
    let to = reader.metadata()?;
    if !to.is_file() || to.nlink() != 0 || (from.dev(), from.ino()) != (to.dev(), to.ino()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected anonymous staging file",
        ));
    }
    Ok(reader)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use rustix::fs::fcntl_getfl;
    use sha2::{Digest, Sha256};
    use std::{fs, os::unix::fs::FileExt, time::Duration};

    fn writer(budget: &Budget, data: &[u8]) -> Writer {
        budget
            .reserve(Sha256::digest(data).into(), data.len() as u64)
            .unwrap()
            .open()
            .unwrap()
    }

    fn kind<T>(result: io::Result<T>) -> io::ErrorKind {
        result.err().expect("expected staging failure").kind()
    }

    const REPEAT_BYTES: usize = forge_service::store::OBJECT_LIMIT + 37;

    fn repeat_key() -> Key {
        let frame = [21; 8192];
        let mut digest = Sha256::new();
        for offset in (0..REPEAT_BYTES).step_by(frame.len()) {
            digest.update(&frame[..frame.len().min(REPEAT_BYTES - offset)]);
        }
        digest.finalize().into()
    }

    fn fill_repeat(mut writer: RepeatWriter, byte: u8) -> RepeatWriter {
        let frame = [byte; 8192];
        for offset in (0..REPEAT_BYTES).step_by(frame.len()) {
            writer = writer
                .append(
                    offset as u64,
                    &frame[..frame.len().min(REPEAT_BYTES - offset)],
                )
                .unwrap();
        }
        writer
    }

    #[test]
    fn repeat_uses_one_slot_and_no_scratch_charge_until_admission() {
        let scratch = Dir::new();
        let budget = Budget::open_with_floor(&scratch.0, 1).unwrap();
        let other = budget
            .reserve([0; 32], 1024)
            .unwrap()
            .open_checked(|_| Ok(1025))
            .unwrap();
        let key = repeat_key();
        let reserve = || budget.reserve(key, REPEAT_BYTES as u64);
        let writer = reserve().unwrap().repeat().unwrap();
        assert_eq!(kind(reserve()), io::ErrorKind::WouldBlock);
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 1024);
        let prepared = fill_repeat(writer, 21).prepare().unwrap();
        assert_eq!(kind(reserve()), io::ErrorKind::WouldBlock);
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 1024);

        let owner = Dir::new();
        let mut store = Store::open_large(&owner.0, 24 << 20, 2, 2048, false).unwrap();
        assert!(
            prepared.admit(&mut store).is_err(),
            "a repeat cannot create a missing parent"
        );
        assert!(reserve().is_ok());
        store
            .put_large(
                key,
                REPEAT_BYTES as u64,
                io::Cursor::new(vec![21; REPEAT_BYTES]),
            )
            .unwrap();
        let prepared = fill_repeat(reserve().unwrap().repeat().unwrap(), 21)
            .prepare()
            .unwrap();
        assert_eq!(kind(reserve()), io::ErrorKind::WouldBlock);
        assert_eq!(prepared.admit(&mut store).unwrap(), REPEAT_BYTES as u64);
        assert!(reserve().is_ok());
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 1024);
        assert!(fs::read_dir(&scratch.0).unwrap().next().is_none());
        drop(other);
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 0);
    }

    #[test]
    fn repeat_releases_the_slot_on_setup_frame_and_digest_errors() {
        let dir = Dir::new();
        let budget = Budget::open_with_floor(&dir.0, u64::MAX).unwrap();
        let other = budget.reserve([0; 32], 0).unwrap();
        let key = repeat_key();
        let reserve = || budget.reserve(key, REPEAT_BYTES as u64);
        assert_eq!(
            kind(budget.reserve([0; 32], 1).unwrap().repeat()),
            io::ErrorKind::InvalidInput
        );
        let writer = || reserve().unwrap().repeat().unwrap();
        assert_eq!(kind(writer().append(1, b"a")), io::ErrorKind::InvalidInput);
        assert_eq!(kind(writer().prepare()), io::ErrorKind::InvalidInput);
        let complete = fill_repeat(writer(), 21);
        assert_eq!(
            kind(complete.append(REPEAT_BYTES as u64, b"a")),
            io::ErrorKind::InvalidInput
        );
        assert!(fill_repeat(writer(), 22).prepare().is_err());
        drop(writer());
        drop(fill_repeat(writer(), 21).prepare().unwrap());
        assert!(reserve().is_ok());
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 0);
        drop(other);
    }

    #[tokio::test]
    async fn dropping_a_repeat_awaiter_keeps_the_prepared_slot_charged() {
        let dir = Dir::new();
        let budget = Budget::open(&dir.0).unwrap();
        let other = budget.reserve([0; 32], 0).unwrap();
        let reservation = budget.reserve(repeat_key(), REPEAT_BYTES as u64).unwrap();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let (finished, closed) = tokio::sync::oneshot::channel();
        let bound = Duration::from_secs(5);
        let job = tokio::task::spawn_blocking(move || {
            let prepared = fill_repeat(reservation.repeat().unwrap(), 21)
                .prepare()
                .unwrap();
            started.send(()).unwrap();
            hold.recv_timeout(bound).unwrap();
            drop(prepared);
            finished.send(()).unwrap();
        });
        tokio::time::timeout(bound, ready).await.unwrap().unwrap();
        drop(job);
        assert_eq!(kind(budget.reserve([0; 32], 0)), io::ErrorKind::WouldBlock);
        release.send(()).unwrap();
        tokio::time::timeout(bound, closed).await.unwrap().unwrap();
        assert!(budget.reserve([0; 32], 0).is_ok());
        drop(other);
    }

    #[test]
    fn permits_cover_reservations_writers_and_sealed_files() {
        let dir = Dir::new();
        let budget = Budget::open(&dir.0).unwrap();
        assert_eq!(
            kind(budget.reserve([0; 32], MAX_BYTES + 1)),
            io::ErrorKind::InvalidInput
        );
        let maximum = budget.reserve([0; 32], MAX_BYTES).unwrap();
        let another = budget.clone().reserve([0; 32], MAX_BYTES).unwrap();
        assert_eq!(kind(budget.reserve([0; 32], 0)), io::ErrorKind::WouldBlock);
        drop(another);

        let data = b"abcdefg";
        let stage = writer(&budget, data).append(0, b"abc").unwrap();
        let stage = stage.append(3, b"defg").unwrap();
        assert_eq!(kind(budget.reserve([0; 32], 1)), io::ErrorKind::WouldBlock);
        let mut sealed = stage.seal().unwrap();
        assert_eq!(sealed.file.metadata().unwrap().len(), 7);
        assert_eq!(sealed.file.metadata().unwrap().nlink(), 0);
        assert_eq!(
            fcntl_getfl(&sealed.file).unwrap() & OFlags::ACCMODE,
            OFlags::RDONLY
        );
        assert_eq!(kind(budget.reserve([0; 32], 1)), io::ErrorKind::WouldBlock);
        let mut actual = [0; 7];
        sealed.read_exact(&mut actual).unwrap();
        assert_eq!(&actual, data);
        assert_eq!(sealed.read(&mut actual).unwrap(), 0);
        assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
        drop(sealed);
        let fresh = budget.reserve([0; 32], MAX_BYTES).unwrap().open().unwrap();
        assert_eq!(fresh.file.metadata().unwrap().len(), 0);
        drop(fresh);
        drop(maximum);
        assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
    }

    #[test]
    fn short_overlong_and_misplaced_uploads_fail() {
        let dir = Dir::new();
        let budget = Budget::open(&dir.0).unwrap();
        for error in [
            kind(writer(&budget, b"abc").append(0, b"ab").unwrap().seal()),
            kind(writer(&budget, b"abc").append(0, b"abcd")),
            kind(writer(&budget, b"abc").append(1, b"a")),
        ] {
            assert_eq!(error, io::ErrorKind::InvalidInput);
        }
        let zero = writer(&budget, b"").seal().unwrap();
        assert_eq!(zero.file.metadata().unwrap().len(), 0);
    }

    #[test]
    fn two_slots_cannot_each_spend_the_same_filesystem_headroom() {
        let dir = Dir::new();
        let budget = Budget::open_with_floor(&dir.0, 1 << 20).unwrap();
        // Neither slot has written a frame. Individual checks permit either
        // transfer, but together the declared sizes exceed our allowance.
        let start = || {
            budget
                .reserve([7; 32], 64 << 20)
                .unwrap()
                .open_checked(|_| Ok(97 << 20))
        };
        let first = start().unwrap();
        assert_eq!(kind(start()), io::ErrorKind::StorageFull);
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 64 << 20);
        let first = first.append(0, &[7; 8192]).unwrap();
        assert_eq!(
            budget.outstanding.load(Ordering::Acquire),
            (64 << 20) - 8192
        );
        drop(first);
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 0);
        drop(start().unwrap());
        let failed = budget
            .reserve([7; 32], MAX_BYTES)
            .unwrap()
            .open_checked(|_| Err(io::Error::other("sample failed")));
        assert_eq!(kind(failed), io::ErrorKind::Other);
        assert_eq!(budget.outstanding.load(Ordering::Acquire), 0);
    }

    #[test]
    fn scratch_respects_headroom_and_releases_rejected_slots() {
        let dir = Dir::new();
        let budget = Budget::open_with_floor(&dir.0, u64::MAX).unwrap();
        for _ in 0..SLOTS + 1 {
            let reserved = budget.reserve([7; 32], MAX_BYTES).unwrap();
            assert_eq!(kind(reserved.open()), io::ErrorKind::StorageFull);
        }
    }

    #[test]
    fn prepare_checks_the_sealed_file_for_truncation_and_wrong_hash() {
        let dir = Dir::new();
        let budget = Budget::open(&dir.0).unwrap();
        let data = vec![21; forge_service::store::OBJECT_LIMIT + 37];
        let truncated = writer(&budget, &data).append(0, &data).unwrap();
        truncated.file.set_len(data.len() as u64 - 1).unwrap();
        assert_eq!(kind(truncated.prepare()), io::ErrorKind::InvalidData);

        let wrong = writer(&budget, &data).append(0, &data).unwrap();
        wrong
            .file
            .write_all_at(b"x", data.len() as u64 - 1)
            .unwrap();
        let error = wrong
            .prepare()
            .err()
            .expect("corrupt staging file was accepted");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "large object digest mismatch");

        let other = budget.reserve([0; 32], MAX_BYTES).unwrap();
        let prepared = writer(&budget, &data)
            .append(0, &data)
            .unwrap()
            .prepare()
            .unwrap();
        assert_eq!(kind(budget.reserve([0; 32], 0)), io::ErrorKind::WouldBlock);
        drop(prepared);
        assert!(budget.reserve([0; 32], MAX_BYTES).is_ok());
        drop(other);
    }

    #[test]
    fn file_open_and_write_faults_release_their_slots() {
        let dir = Dir::new();
        let budget = Budget::open(&dir.0).unwrap();
        let mut reservation = budget.reserve([0; 32], 1).unwrap();
        let broken_root = temporary(&reservation.root).unwrap();
        reservation.root = Arc::new(broken_root);
        assert!(reservation.open().is_err());
        let mut failed = writer(&budget, b"x");
        // Simulate a real write syscall failure without filling a device.
        failed.file = read_only(&failed.file).unwrap();
        assert!(failed.append(0, b"x").is_err());
        let one = budget.reserve([0; 32], MAX_BYTES).unwrap();
        let two = budget.reserve([0; 32], MAX_BYTES).unwrap();
        assert_eq!(kind(budget.reserve([0; 32], 0)), io::ErrorKind::WouldBlock);
        drop((one, two));
        assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
    }

    #[tokio::test]
    async fn dropping_an_awaiter_leaves_the_blocking_jobs_lease_intact() {
        let dir = Dir::new();
        let budget = Budget::open(&dir.0).unwrap();
        let other = budget.reserve([0; 32], MAX_BYTES).unwrap();
        let reservation = budget.reserve([0; 32], MAX_BYTES).unwrap();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let (finished, closed) = tokio::sync::oneshot::channel();
        let bound = Duration::from_secs(5);
        let job = tokio::task::spawn_blocking(move || {
            let stage = reservation.open().unwrap().append(0, b"a").unwrap();
            started.send(()).unwrap();
            hold.recv_timeout(bound).unwrap();
            drop(stage);
            finished.send(()).unwrap();
        });
        tokio::time::timeout(bound, ready).await.unwrap().unwrap();
        drop(job);
        assert_eq!(kind(budget.reserve([0; 32], 0)), io::ErrorKind::WouldBlock);
        release.send(()).unwrap();
        tokio::time::timeout(bound, closed).await.unwrap().unwrap();
        assert!(budget.reserve([0; 32], MAX_BYTES).is_ok());
        drop(other);
        assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
    }
}
