mod append;
mod stream;
#[cfg(test)]
mod transaction_tests;

use crate::MAX;
pub use append::AppendWindow;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{self, Error, ErrorKind};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

/// A trusted manifest must bind this location to the correct segment.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    fence: Option<WriteFence>,
}

#[derive(Clone, Copy)]
enum WriteFence {
    // The prefix is empty for a destructive operation of uncertain extent.
    Prefix(u64),
    // Only an audited free interval can be reused. Failure cannot change
    // the length or any of the committed extents on either side.
    Gap { start: u64, end: u64 },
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

    /// Reopen only the original file still pinned by the caller. Check the
    /// opened descriptor before taking the lock or syncing its contents.
    #[cfg(target_os = "linux")]
    pub fn open_pinned(path: &Path, max_bytes: u64, pin: &File) -> io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let expected = pin.metadata()?;
        let opened = file.metadata()?;
        if (opened.dev(), opened.ino()) != (expected.dev(), expected.ino()) {
            return Err(Error::other("payload file identity changed"));
        }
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
            fence: None,
        })
    }

    /// Metadata for the open segment, including when writes are fenced.
    #[doc(hidden)]
    pub fn file_metadata(&self) -> io::Result<std::fs::Metadata> {
        self.file.metadata()
    }

    /// Check the handle's write fence before publishing metadata, including
    /// manifests that reuse existing chunks and do not call a segment writer.
    /// A failed mutation can leave the handle fenced until reopening. Direct
    /// verified reads of previously published locations can still succeed.
    pub fn ensure_writable(&self) -> io::Result<()> {
        if self.fence.is_some() {
            return Err(Error::other("segment requires recovery"));
        }
        Ok(())
    }

    /// Reserved bytes. A failed append can reserve more than the visible file
    /// length. Reopening synchronizes the file and observes its actual length.
    pub fn len(&self) -> u64 {
        self.end
    }

    pub fn is_empty(&self) -> bool {
        self.end == 0
    }

    pub fn append(&mut self, data: &[u8]) -> io::Result<Location> {
        let offset = self.append_slices(&[data])?;
        Ok(location(offset, data))
    }

    /// Explicit group commit. Return locations only after one successful sync.
    /// A failed group may leave an unpublished tail on disk.
    pub fn append_batch(&mut self, chunks: &[&[u8]]) -> io::Result<Vec<Location>> {
        let mut offset = self.append_slices(chunks)?;
        let mut locations = Vec::with_capacity(chunks.len());
        for data in chunks {
            locations.push(location(offset, data));
            offset += data.len() as u64;
        }
        Ok(locations)
    }

    pub(crate) fn has_readers(&self) -> bool {
        Arc::strong_count(&self.file) > 1
    }

    /// Verify the segment state before an offline index audit.
    pub fn validate_for_maintenance(&self) -> io::Result<()> {
        self.ensure_writable()?;
        if self.has_readers() {
            return Err(Error::new(
                ErrorKind::WouldBlock,
                "segment readers still active",
            ));
        }
        if self.file.metadata()?.len() != self.end {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "inconsistent segment length",
            ));
        }
        Ok(())
    }

    /// The exclusive index owner must prove every touched 4 KiB block was
    /// durably freed before this admission. Never reuse a staged deletion.
    pub fn write_verified_gap(
        &mut self,
        offset: u64,
        data: &[u8],
        digest: [u8; 32],
    ) -> io::Result<()> {
        self.write_verified_gap_group(offset, &[(digest, data)])
    }

    /// Pack 1–64 chunks (at most 4 MiB) into one durably free aligned region.
    /// The exclusive index owner must prove all touched blocks are free and
    /// publish the group atomically, since adjacent chunks may share a block.
    pub fn write_verified_gap_group(
        &mut self,
        mut offset: u64,
        chunks: &[([u8; 32], &[u8])],
    ) -> io::Result<()> {
        self.validate_for_maintenance()?;
        let invalid = || Error::new(ErrorKind::InvalidInput, "invalid gap write");
        if !offset.is_multiple_of(4096) || !(1..=64).contains(&chunks.len()) {
            return Err(invalid());
        }
        let mut budget = 4u64 << 20;
        let mut targets = Vec::with_capacity(chunks.len());
        for &(digest, data) in chunks {
            let len = u32::try_from(data.len()).map_err(|_| invalid())?;
            let target = Location {
                offset,
                len,
                digest,
            };
            // Even a short final write must stay inside fully available blocks.
            validate_range(self.end / 4096 * 4096, &target).map_err(|_| invalid())?;
            budget = budget.checked_sub(u64::from(len)).ok_or_else(invalid)?;
            verify_chunk(data, &target)?;
            targets.push(target);
            offset += u64::from(len);
        }

        self.fence = Some(WriteFence::Prefix(0));
        for ((_, data), target) in chunks.iter().zip(&targets) {
            self.file.write_all_at(data, target.offset)?;
        }
        self.file.sync_all()?;
        for target in &targets {
            self.read(target)?;
        }
        self.fence = None;
        Ok(())
    }

    /// The exclusive index owner must prove every destination block is free.
    /// Never overwrite a source, even if another entry moves it in this call.
    pub fn copy_to_verified_gaps(&mut self, moves: &[(Location, u64)]) -> io::Result<()> {
        self.validate_for_maintenance()?;
        let invalid = || Error::new(ErrorKind::InvalidInput, "invalid relocation");
        if moves.is_empty() || moves.len() > 64 {
            return Err(invalid());
        }
        let boundary = moves
            .iter()
            .map(|(src, _)| src.offset)
            .min()
            .ok_or_else(invalid)?;
        let mut budget = 4u64 << 20;
        let mut targets = Vec::new();
        for (src, offset) in moves {
            validate_range(self.end, src)?;
            let bytes = u64::from(src.len);
            budget = budget.checked_sub(bytes).ok_or_else(invalid)?;
            let end = offset
                .checked_add(bytes.next_multiple_of(4096))
                .ok_or_else(invalid)?;
            if !offset.is_multiple_of(4096)
                || end > boundary
                || targets
                    .iter()
                    .any(|&(start, stop)| start < end && *offset < stop)
            {
                return Err(invalid());
            }
            targets.push((*offset, end));
        }
        self.fence = Some(WriteFence::Prefix(0));
        for (src, offset) in moves {
            let data = self.read(src)?;
            self.file.write_all_at(&data, *offset)?;
        }
        self.file.sync_all()?;
        for (src, offset) in moves {
            self.read(&Location {
                offset: *offset,
                ..src.clone()
            })?;
        }
        self.fence = None;
        Ok(())
    }

    /// Only the exclusive index owner may supply the verified end of all
    /// durably published locations. The segment cannot verify reachability.
    pub fn discard_unpublished_tail(&mut self, verified_end: u64) -> io::Result<u64> {
        self.validate_for_maintenance()?;
        let reclaimed = self.end.checked_sub(verified_end).ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidData,
                "published end exceeds segment length",
            )
        })?;
        if reclaimed != 0 {
            self.fence = Some(WriteFence::Prefix(0));
            self.file.set_len(verified_end)?;
            self.file.sync_all()?;
            self.end = verified_end;
            self.fence = None;
        }
        Ok(reclaimed)
    }

    pub fn read(&self, loc: &Location) -> io::Result<Vec<u8>> {
        read_verified(&self.file, self.end, loc)
    }

    /// Check every location, including chunks outside a partial read.
    pub fn validate_manifest(&self, locations: &[Location], size: usize) -> io::Result<()> {
        validate_manifest(self.end, None, locations, size)
    }

    /// Read adjacent immutable chunks directly into one object buffer.
    pub fn read_many(&self, locations: &[Location], size: usize) -> io::Result<Vec<u8>> {
        self.validate_manifest(locations, size)?;
        let mut data = vec![0; size];
        // Only a backward or repeated offset can revisit a prior extent.
        // Reuse bytes exclusively within this read, never across calls.
        let reuse = locations
            .windows(2)
            .any(|pair| pair[1].offset <= pair[0].offset);
        let mut verified = std::collections::HashMap::new();
        let mut cursor = 0;
        for run in locations.chunk_by(|a, b| a.offset + u64::from(a.len) == b.offset) {
            let mut pending = run;
            while let Some(first) = pending.first() {
                let identity = |loc: &Location| (loc.offset, loc.len, loc.digest);
                if reuse && let Some(&start) = verified.get(&identity(first)) {
                    let len = first.len as usize;
                    data.copy_within(start..start + len, cursor);
                    cursor += len;
                    pending = &pending[1..];
                    continue;
                }
                // Keep new neighboring chunks in one positioned read. Within
                // a run offsets strictly increase, so no two keys can match.
                let count = if reuse && !verified.is_empty() {
                    pending
                        .iter()
                        .position(|loc| verified.contains_key(&identity(loc)))
                        .unwrap_or(pending.len())
                } else {
                    pending.len()
                };
                let (fresh, rest) = pending.split_at(count);
                let len: usize = fresh.iter().map(|loc| loc.len as usize).sum();
                self.file
                    .read_exact_at(&mut data[cursor..cursor + len], first.offset)?;
                for loc in fresh {
                    let next = cursor + loc.len as usize;
                    verify_chunk(&data[cursor..next], loc)?;
                    if reuse && verified.len() < 1024 {
                        verified.insert(identity(loc), cursor);
                    }
                    cursor = next;
                }
                pending = rest;
            }
        }
        Ok(data)
    }

    /// The shared file description keeps the writer lock until the last reader drops.
    pub fn reader(&self) -> io::Result<SegmentReader> {
        self.ensure_writable()?;
        self.committed_reader(self.end)
    }

    /// The trusted index supplies the end of its committed immutable prefix.
    /// A failed append fences all writes and unrestricted snapshots. Allow
    /// verified reads only up to the earlier of that prefix and the append.
    pub fn committed_reader(&self, committed_end: u64) -> io::Result<SegmentReader> {
        let available = match self.fence {
            None => self.end,
            Some(WriteFence::Prefix(limit)) => limit,
            Some(WriteFence::Gap { .. }) => 0,
        };
        if committed_end > available {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "committed snapshot exceeds readable segment prefix",
            ));
        }
        Ok(SegmentReader {
            file: Arc::clone(&self.file),
            end: committed_end,
            excluded: None,
        })
    }

    /// Read verified locations from a committed manifest. After an interrupted
    /// gap write there is no contiguous snapshot, but an existing manifest
    /// can still refer to intact extents on both sides of the failed write.
    pub fn indexed_reader(&self, committed_end: u64) -> io::Result<SegmentReader> {
        let Some(WriteFence::Gap { start, end }) = self.fence else {
            return self.committed_reader(committed_end);
        };
        if committed_end > self.end {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "committed end exceeds segment",
            ));
        }
        Ok(SegmentReader {
            file: Arc::clone(&self.file),
            end: committed_end,
            excluded: Some(start..end),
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

/// A pinned segment view. Clones share the file lock and the same end offset.
#[derive(Clone)]
pub struct SegmentReader {
    file: Arc<File>,
    end: u64,
    excluded: Option<Range<u64>>,
}

impl SegmentReader {
    // Only the CAS index can authorize an extent beyond the original snapshot.
    // The writer syncs all bytes before committing new immutable locations.
    #[cfg(feature = "reference")]
    pub(crate) fn read_committed(&self, loc: &Location) -> io::Result<Vec<u8>> {
        if self.excluded.is_none()
            && loc
                .offset
                .checked_add(u64::from(loc.len))
                .is_some_and(|end| end > self.end)
        {
            return read_verified(&self.file, self.file.metadata()?.len(), loc);
        }
        self.read(loc)
    }

    pub fn read(&self, loc: &Location) -> io::Result<Vec<u8>> {
        validate_exclusion(self.excluded.as_ref(), loc)?;
        read_verified(&self.file, self.end, loc)
    }
}

fn validate_exclusion(excluded: Option<&Range<u64>>, loc: &Location) -> io::Result<()> {
    if excluded.is_some_and(|gap| {
        loc.offset < gap.end && loc.offset.saturating_add(u64::from(loc.len)) > gap.start
    }) {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "chunk overlaps interrupted gap write",
        ));
    }
    Ok(())
}

fn validate_range(limit: u64, loc: &Location) -> io::Result<()> {
    let len = loc.len as usize;
    if !(1..=MAX).contains(&len)
        || loc
            .offset
            .checked_add(u64::from(loc.len))
            .is_none_or(|end| end > limit)
    {
        return Err(Error::new(ErrorKind::InvalidData, "invalid chunk range"));
    }
    Ok(())
}

fn validate_manifest(
    limit: u64,
    excluded: Option<&Range<u64>>,
    locations: &[Location],
    size: usize,
) -> io::Result<()> {
    let invalid = || Error::new(ErrorKind::InvalidData, "invalid manifest");
    if !(1..=16 << 20).contains(&size) {
        return Err(invalid());
    }
    let mut total = 0;
    for loc in locations {
        validate_exclusion(excluded, loc)?;
        validate_range(limit, loc)?;
        total += loc.len as usize;
        if total > size {
            return Err(invalid());
        }
    }
    if total != size {
        return Err(invalid());
    }
    Ok(())
}

fn verify_chunk(data: &[u8], loc: &Location) -> io::Result<()> {
    if Sha256::digest(data)[..] != loc.digest {
        return Err(Error::new(ErrorKind::InvalidData, "chunk digest mismatch"));
    }
    Ok(())
}

fn read_verified(file: &File, limit: u64, loc: &Location) -> io::Result<Vec<u8>> {
    validate_range(limit, loc)?;
    let mut data = vec![0; loc.len as usize];
    file.read_exact_at(&mut data, loc.offset)?;
    verify_chunk(&data, loc)?;
    Ok(data)
}

#[cfg(test)]
mod append_fault {
    use super::*;
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Point {
        WriteAt(u64),
        BeforeSync,
        AfterSync,
    }

    thread_local! {
        static ARM: Cell<Option<Point>> = const { Cell::new(None) };
    }

    pub(super) fn check(point: Point) -> io::Result<()> {
        ARM.with(|arm| {
            if arm.get() == Some(point) {
                arm.set(None);
                return Err(Error::other("injected append I/O error"));
            }
            Ok(())
        })
    }

    pub(super) fn at<T>(point: Point, run: impl FnOnce() -> T) -> T {
        ARM.with(|arm| {
            assert!(arm.replace(Some(point)).is_none());
            let result = run();
            assert!(arm.take().is_none(), "fault never reached: {point:?}");
            result
        })
    }
}

#[cfg(test)]
#[path = "../tests/support/cas_dir.rs"]
mod cas_dir;

#[test]
fn failed_append_fences_publication_and_reserves_tail_until_reopen() {
    use append_fault::Point;

    // A failure before or after sync can leave the same process-visible
    // bytes. Only the latter case models losing a successful sync reply.
    for (point, tail) in [
        (Point::WriteAt(4), &b""[..]),
        (Point::WriteAt(7), &b"abc"[..]),
        (Point::BeforeSync, &b"abcdef"[..]),
        (Point::AfterSync, &b"abcdef"[..]),
    ] {
        let dir = cas_dir::Dir::new();
        let path = dir.0.join("segment");
        let mut segment = Segment::create(&path, 32).unwrap();
        let kept = segment.append(b"kept").unwrap();
        let reader = segment.reader().unwrap();
        let err = append_fault::at(point, || segment.append_batch(&[b"abc", b"def"])).unwrap_err();
        assert_eq!(err.to_string(), "injected append I/O error");
        assert_eq!(segment.len(), 10);
        let observed = [b"kept", tail].concat();
        assert_eq!(std::fs::read(&path).unwrap(), observed);
        assert_eq!(reader.read(&kept).unwrap(), b"kept");
        assert_eq!(segment.read(&kept).unwrap(), b"kept");
        let manifest = std::slice::from_ref(&kept);
        assert_eq!(segment.read_many(manifest, 4).unwrap(), b"kept");
        assert_eq!(
            segment
                .read_verified_range(manifest, 4, kept.digest, 1..3)
                .unwrap(),
            b"ep"
        );
        assert_eq!(
            reader
                .read_verified_range(manifest, 4, kept.digest, 1..3)
                .unwrap(),
            b"ep"
        );
        drop(reader);

        for failure in [
            segment.ensure_writable().unwrap_err(),
            segment.validate_for_maintenance().unwrap_err(),
            segment.append(b"new").unwrap_err(),
            segment.append_slices(&[b"new"]).unwrap_err(),
            segment.discard_unpublished_tail(4).unwrap_err(),
            segment
                .write_verified_gap(0, b"new", location(0, b"new").digest)
                .unwrap_err(),
            segment
                .copy_to_verified_gaps(&[(kept.clone(), 0)])
                .unwrap_err(),
        ] {
            assert_eq!(failure.to_string(), "segment requires recovery");
        }
        assert!(segment.reader().is_err());
        assert!(segment.committed_reader(5).is_err());
        let prefix = segment.committed_reader(4).unwrap();
        assert_eq!(prefix.read(&kept).unwrap(), b"kept");
        assert!(prefix.read(&location(4, b"abc")).is_err());
        drop(prefix);
        assert_eq!(std::fs::read(&path).unwrap(), observed);
        drop(segment);

        let mut reopened = Segment::open(&path, 32).unwrap();
        assert_eq!(reopened.len(), observed.len() as u64);
        assert_eq!(reopened.read(&kept).unwrap(), b"kept");
        assert_eq!(
            reopened.append(b"next").unwrap().offset,
            observed.len() as u64
        );
        assert_eq!(
            std::fs::read(path).unwrap(),
            [&observed[..], b"next"].concat()
        );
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
#[cfg(test)]
mod read_many_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn segment(bytes: &[u8]) -> Segment {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "forge-many-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = Segment::create(&path, bytes.len() as u64).unwrap();
        std::fs::remove_file(path).unwrap();
        for chunk in bytes.chunks(MAX) {
            file.append(chunk).unwrap();
        }
        file
    }

    fn loc(offset: u64, bytes: &[u8]) -> Location {
        Location {
            offset,
            len: bytes.len() as u32,
            digest: Sha256::digest(bytes).into(),
        }
    }

    #[test]
    fn raw_group_starts_after_existing_data_and_validates_before_writing() {
        let mut file = segment(b"abcdefghi");
        file.discard_unpublished_tail(3).unwrap();
        assert!(file.append_slices(&[b"ok", b""]).is_err());
        assert!(file.append_slices(&[b"ok", b"large"]).is_err());
        assert_eq!(file.len(), 3);
        assert_eq!(file.file.metadata().unwrap().len(), 3);
        assert_eq!(file.append_slices(&[b"xy", b"1234"]).unwrap(), 3);
        assert_eq!(file.read(&loc(3, b"xy")).unwrap(), b"xy");
        assert_eq!(file.read(&loc(5, b"1234")).unwrap(), b"1234");
    }

    #[test]
    fn gap_write_requires_exclusive_aligned_verified_chunk_and_preserves_neighbors() {
        let mut expected = [1; 12288];
        let mut file = segment(&expected);
        let data = [2; 4096];
        let digest = loc(4096, &data).digest;
        let reader = file.reader().unwrap();
        assert_eq!(
            file.write_verified_gap(4096, &data, digest)
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
        drop(reader);
        for (offset, bytes) in [
            (1, &data[..]),
            (4096, &data[..0]),
            (4097, &data[..4095]),
            (12288, &data[..]),
            (u64::MAX - 4095, &data[..]),
        ] {
            assert!(
                file.write_verified_gap(offset, bytes, loc(offset, bytes).digest)
                    .is_err()
            );
        }
        assert!(file.write_verified_gap(4096, &data, [0; 32]).is_err());
        file.read(&loc(0, &expected)).unwrap();
        file.write_verified_gap(4096, &data, digest).unwrap();
        expected[4096..8192].copy_from_slice(&data);
        file.read(&loc(0, &expected)).unwrap();
        file.validate_for_maintenance().unwrap();
        assert_eq!(file.len(), 12288);

        let mut short = segment(&[1; 4097]);
        let byte = &data[..1];
        assert!(
            short
                .write_verified_gap(4096, byte, loc(4096, byte).digest)
                .is_err()
        );
        short.read(&loc(0, &[1; 4097])).unwrap();
        let oversized = vec![0; MAX + 4096];
        let mut large = segment(&vec![1; MAX + 8192]);
        assert!(
            large
                .write_verified_gap(0, &oversized, loc(0, &oversized).digest)
                .is_err()
        );
        large.ensure_writable().unwrap();
    }

    #[test]
    fn gap_group_checks_every_chunk_before_writing() {
        let mut file = segment(&[1; 8192]);
        let first = (loc(0, b"abc").digest, &b"abc"[..]);
        let last = (loc(0, b"d").digest, &b"d"[..]);
        let reader = file.reader().unwrap();
        assert_eq!(
            file.write_verified_gap_group(0, &[first, last])
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
        drop(reader);
        assert!(file.write_verified_gap_group(0, &[]).is_err());
        assert!(file.write_verified_gap_group(0, &[first; 65]).is_err());
        assert!(
            file.write_verified_gap_group(0, &[first, ([0; 32], last.1)])
                .is_err()
        );
        file.read(&loc(0, &[1; 8192])).unwrap();
        file.write_verified_gap_group(0, &[first, last]).unwrap();
        file.read(&loc(0, b"abcd")).unwrap();
        file.read(&loc(4, &[1; 8188])).unwrap();
    }

    #[test]
    fn gap_group_limits_total_bytes_independently_of_free_space() {
        let mut file = segment(&vec![1; (4 << 20) + 4096]);
        let data = vec![2; 65536];
        let chunks = [(loc(0, &data).digest, data.as_slice()); 64];
        let mut oversized = chunks;
        let extra = vec![3; 65537];
        oversized[63] = (loc(0, &extra).digest, &extra);
        assert!(file.write_verified_gap_group(0, &oversized).is_err());
        file.read(&loc(0, &[1])).unwrap();
        file.write_verified_gap_group(0, &chunks).unwrap();
        file.read(&loc(63 * 65536, &data)).unwrap();
        file.read(&loc(4 << 20, &[1; 4096])).unwrap();
    }

    #[test]
    fn failed_gap_readback_blocks_further_writes() {
        let path = std::env::temp_dir().join(format!("forge-gap-{}", std::process::id()));
        let mut file = Segment::create(&path, 8192).unwrap();
        file.append(&[1; 8192]).unwrap();
        // Allow the real write and sync but force readback to fail.
        let writer = OpenOptions::new().write(true).open(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let original = std::mem::replace(&mut file.file, Arc::new(writer));
        let data = [2; 4096];
        let target = loc(0, &data);
        assert!(file.write_verified_gap(0, &data, target.digest).is_err());
        file.file = original;
        file.read(&target).unwrap();
        assert!(file.write_verified_gap(0, &data, target.digest).is_err());
        assert!(file.ensure_writable().is_err());
    }

    #[test]
    fn relocation_rejects_overlap_and_poisoned_copies() {
        let mut file = segment(&[1; 16384]);
        let good = loc(8192, &[1; 4096]);
        let next = loc(12288, &[1; 4096]);
        let reader = file.reader().unwrap();
        assert_eq!(
            file.copy_to_verified_gaps(&[(good.clone(), 0)])
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
        drop(reader);
        for forbidden in [0, 1, 8192, 12288, u64::MAX - 4095] {
            assert_eq!(
                file.copy_to_verified_gaps(&[(good.clone(), 0), (next.clone(), forbidden)])
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidInput
            );
        }
        let bad = loc(12288, &[2; 4096]);
        assert!(
            file.copy_to_verified_gaps(&[(good.clone(), 0), (bad, 4096)])
                .is_err()
        );
        assert!(file.validate_for_maintenance().is_err());
        assert!(file.discard_unpublished_tail(0).is_err());
        file.read(&good).unwrap();
        file.read(&next).unwrap();
    }

    #[test]
    fn maintenance_requires_exclusive_ownership_and_never_extends() {
        let mut file = segment(b"kepttail");
        let reader = file.reader().unwrap();
        assert_eq!(
            file.validate_for_maintenance().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        assert!(file.discard_unpublished_tail(4).is_err());
        assert_eq!(reader.read(&loc(4, b"tail")).unwrap(), b"tail");
        drop(reader);

        assert!(file.discard_unpublished_tail(9).is_err());
        assert_eq!(file.file.metadata().unwrap().len(), 8);
        assert_eq!(file.discard_unpublished_tail(4).unwrap(), 4);
        assert_eq!(file.discard_unpublished_tail(4).unwrap(), 0);
        assert_eq!(file.file.metadata().unwrap().len(), 4);
        assert_eq!(file.read(&loc(0, b"kept")).unwrap(), b"kept");
        assert_eq!(file.append(b"next").unwrap().offset, 4);
        assert_eq!(file.discard_unpublished_tail(0).unwrap(), 8);
        assert!(file.is_empty());
    }

    #[test]
    fn maintenance_rejects_changed_length_or_uncertain_io() {
        for actual in [2, 6] {
            let mut file = segment(b"data");
            file.file.set_len(actual).unwrap();
            assert_eq!(
                file.validate_for_maintenance().unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert!(file.discard_unpublished_tail(3).is_err());
            assert_eq!(file.file.metadata().unwrap().len(), actual);
        }
        let mut file = segment(b"data");
        file.fence = Some(WriteFence::Prefix(0));
        assert!(file.committed_reader(1).is_err());
        assert!(file.validate_for_maintenance().is_err());
        assert!(file.discard_unpublished_tail(0).is_err());
        assert_eq!(file.file.metadata().unwrap().len(), 4);
    }

    #[test]
    fn repeat_reuse_is_exact_and_scoped_to_one_read() {
        let file = segment(b"abcxyz");
        let a = loc(0, b"abc");
        let repeated = [a.clone(), a.clone()];
        let key = Sha256::digest(b"abcabc").into();
        assert_eq!(file.read_many(&repeated, 6).unwrap(), b"abcabc");
        assert_eq!(
            file.read_verified_range(&repeated, 6, key, 1..5).unwrap(),
            b"bcab"
        );
        // Neither a different digest on the same extent nor the same
        // digest at a different offset may borrow the first verification.
        for wrong in [loc(0, b"xyz"), loc(3, b"abc")] {
            let bad = [a.clone(), wrong];
            assert!(file.read_many(&bad, 6).is_err());
            assert!(file.read_verified_range(&bad, 6, key, 0..1).is_err());
        }
        file.file.write_all_at(b"q", 0).unwrap();
        assert!(file.read_many(&repeated, 6).is_err());
        assert!(file.read_verified_range(&repeated, 6, key, 0..0).is_err());
    }

    #[test]
    fn runs_preserve_order_repeats_and_per_chunk_integrity() {
        let file = segment(b"abCDEfghi");
        let a = loc(0, b"ab");
        let b = loc(2, b"CDE");
        let c = loc(5, b"fghi");
        let mixed = [
            c.clone(),
            a.clone(),
            a.clone(),
            c.clone(),
            a.clone(),
            b.clone(),
        ];
        assert_eq!(file.read_many(&mixed, 17).unwrap(), b"fghiababfghiabCDE");
        let mut run = [a, b, c];
        assert_eq!(file.read_many(&run, 9).unwrap(), b"abCDEfghi");
        run[1].digest[0] ^= 1;
        assert!(file.read_many(&run, 9).is_err());
        run[1].digest[0] ^= 1;
        file.file.set_len(8).unwrap();
        assert!(file.read_many(&run, 9).is_err());
    }

    #[test]
    fn invalid_size_and_ranges_fail_closed() {
        let file = segment(b"abcd");
        let first = loc(0, b"ab");
        let valid = [first.clone(), loc(2, b"cd")];
        assert!(file.read_many(&[], 0).is_err());
        for size in [0, 3, 5, usize::MAX] {
            assert!(file.read_many(&valid, size).is_err());
        }
        for bad in [loc(2, b""), loc(3, b"cd"), loc(u64::MAX, b"cd")] {
            let size = 2 + bad.len as usize;
            assert!(file.read_many(&[first.clone(), bad], size).is_err());
        }
    }

    #[test]
    fn chunk_and_object_limits_apply_even_with_matching_hashes() {
        let bytes = vec![31; MAX + 1];
        let file = segment(&bytes);
        assert!(file.read_many(&[loc(0, &bytes)], bytes.len()).is_err());
        let mut repeated = vec![loc(0, &bytes[..MAX]); 64];
        let limit = 16 << 20;
        let exact = file.read_many(&repeated, limit).unwrap();
        assert_eq!(exact.len(), limit);
        assert!(exact.iter().all(|&byte| byte == 31));
        repeated.push(loc(MAX as u64, &bytes[MAX..]));
        assert!(file.read_many(&repeated, limit + 1).is_err());
    }
}
