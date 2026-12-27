#[cfg(test)]
use super::append_fault;
use super::{Segment, WriteFence};
use crate::MAX;
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::FileExt;

const MAX_TRANSACTION_BYTES: u64 = 128 << 20;
const MAX_GROUP_BYTES: u64 = 4 << 20;
const GAP_ALIGNMENT: u64 = 4096;

enum Target {
    Append,
    Gap,
}

/// Sequential writes inside a single segment transaction. A window publishes
/// neither offsets nor a durable result until its enclosing transaction succeeds.
pub struct AppendWindow<'a> {
    segment: &'a mut Segment,
    next: u64,
    end: u64,
    target: Target,
    failed: bool,
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, message)
}

fn group_bytes(lengths: impl ExactSizeIterator<Item = usize>) -> io::Result<u64> {
    if !(1..=64).contains(&lengths.len()) {
        return Err(invalid("invalid chunk count"));
    }
    let mut total = 0;
    for len in lengths {
        if !(1..=MAX).contains(&len) {
            return Err(invalid("invalid chunk length"));
        }
        total += len as u64;
    }
    if total > MAX_GROUP_BYTES {
        return Err(invalid("batch exceeds 4 MiB"));
    }
    Ok(total)
}

impl Segment {
    /// Append 1–64 consecutive chunks (at most 4 MiB) and return their starting
    /// offset after sync. Callers indexing the bytes must verify their own digests.
    /// A failed write or sync requires reopening the segment.
    pub fn append_slices(&mut self, chunks: &[&[u8]]) -> io::Result<u64> {
        self.ensure_writable()?;
        let total = group_bytes(chunks.iter().map(|data| data.len()))?;
        self.append_checked(total, |window| window.write_validated(chunks))
    }

    /// Append exactly `total` bytes (1 byte to 128 MiB) in bounded groups with one
    /// final data sync. Starts no I/O until the first group is validated.
    /// Only a successful return supplies an offset fit for index publication.
    /// After a write attempt, errors or unwinding fence the original prefix.
    pub fn append_transaction(
        &mut self,
        total: u64,
        fill: impl FnOnce(&mut AppendWindow<'_>) -> io::Result<()>,
    ) -> io::Result<u64> {
        self.ensure_writable()?;
        if !(1..=MAX_TRANSACTION_BYTES).contains(&total) {
            return Err(invalid("invalid append transaction length"));
        }
        self.append_checked(total, fill)
    }

    /// Write exactly `total` bytes (1 byte to 128 MiB) into a freed region
    /// without changing the segment length. The exclusive index owner must
    /// prove all touched 4 KiB blocks are durably free and unreachable by
    /// old read handles, verify chunk digests, and publish only after success.
    /// After the first write attempt, failure or unwind requires reopening.
    pub fn reuse_transaction(
        &mut self,
        start: u64,
        total: u64,
        fill: impl FnOnce(&mut AppendWindow<'_>) -> io::Result<()>,
    ) -> io::Result<u64> {
        self.ensure_writable()?;
        if !start.is_multiple_of(GAP_ALIGNMENT) || !(1..=MAX_TRANSACTION_BYTES).contains(&total) {
            return Err(invalid("invalid gap transaction offset or length"));
        }
        start
            .checked_add(total.next_multiple_of(GAP_ALIGNMENT))
            .filter(|&end| end <= self.end && end <= i64::MAX as u64)
            .ok_or_else(|| invalid("gap transaction exceeds complete segment blocks"))?;
        if self.file.metadata()?.len() != self.end {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "inconsistent segment length",
            ));
        }
        self.write_transaction(start, start + total, Target::Gap, fill)
    }

    fn append_checked(
        &mut self,
        total: u64,
        fill: impl FnOnce(&mut AppendWindow<'_>) -> io::Result<()>,
    ) -> io::Result<u64> {
        let start = self.end;
        let end = start
            .checked_add(total)
            .filter(|&n| n <= self.max_bytes && n <= i64::MAX as u64)
            .ok_or_else(|| Error::new(ErrorKind::StorageFull, "segment capacity exceeded"))?;
        self.write_transaction(start, end, Target::Append, fill)
    }

    fn write_transaction(
        &mut self,
        start: u64,
        end: u64,
        target: Target,
        fill: impl FnOnce(&mut AppendWindow<'_>) -> io::Result<()>,
    ) -> io::Result<u64> {
        let mut window = AppendWindow {
            segment: self,
            next: start,
            end,
            target,
            failed: false,
        };
        fill(&mut window)?;
        if window.failed {
            return Err(Error::other("append transaction write failed"));
        }
        if window.next != end {
            return Err(invalid("incomplete append transaction"));
        }
        #[cfg(test)]
        append_fault::check(append_fault::Point::BeforeSync)?;
        self.file.sync_data()?;
        #[cfg(test)]
        append_fault::check(append_fault::Point::AfterSync)?;
        self.fence = None;
        Ok(start)
    }
}

impl AppendWindow<'_> {
    /// Write the next 1–64 chunks (at most 4 MiB) without syncing or retaining
    /// any slices. Any group error prevents publication of the transaction.
    pub fn write_group(&mut self, chunks: &[&[u8]]) -> io::Result<()> {
        self.write_checked(chunks, || group_bytes(chunks.iter().map(|data| data.len())))
    }

    /// Write one contiguous group of 1–64 chunks (at most 4 MiB).
    /// The ordered chunk lengths must account for every byte. Callers verify
    /// their chunk digests before passing the packed data. Any group error
    /// prevents publication of the transaction.
    pub fn write_packed(&mut self, bytes: &[u8], lengths: &[usize]) -> io::Result<()> {
        self.write_checked(&[bytes], || {
            let total = group_bytes(lengths.iter().copied())?;
            if total != bytes.len() as u64 {
                return Err(invalid("packed chunk lengths do not match group bytes"));
            }
            Ok(total)
        })
    }

    fn write_checked(
        &mut self,
        chunks: &[&[u8]],
        validate: impl FnOnce() -> io::Result<u64>,
    ) -> io::Result<()> {
        if self.failed {
            return Err(Error::other("append transaction write failed"));
        }
        let result = validate().and_then(|bytes| {
            if bytes > self.end - self.next {
                return Err(invalid("group exceeds append transaction length"));
            }
            self.write_validated(chunks)
        });
        self.failed = result.is_err();
        result
    }

    fn write_validated(&mut self, chunks: &[&[u8]]) -> io::Result<()> {
        // Install the fence before the first write and keep it through unwind,
        // write, and sync errors. Only appends reserve additional file length.
        if self.segment.fence.is_none() {
            match self.target {
                Target::Append => {
                    self.segment.fence = Some(WriteFence::Prefix(self.next));
                    self.segment.end = self.end;
                }
                Target::Gap => {
                    self.segment.fence = Some(WriteFence::Gap {
                        start: self.next,
                        end: self.end.next_multiple_of(GAP_ALIGNMENT),
                    });
                }
            }
        }
        for data in chunks {
            #[cfg(test)]
            append_fault::check(append_fault::Point::WriteAt(self.next))?;
            self.segment.file.write_all_at(data, self.next)?;
            self.next += data.len() as u64;
        }
        Ok(())
    }
}

#[cfg(test)]
mod packed_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::{cas_dir::Dir, location};

    const BLOCK: usize = GAP_ALIGNMENT as usize;

    #[test]
    fn reuse_transaction_writes_multiple_groups_without_changing_eof_or_neighbors() {
        let dir = Dir::new();
        let path = dir.0.join("segment");
        let start = GAP_ALIGNMENT;
        let mut expected = vec![0xcf; 3 * BLOCK + 5];
        expected[..BLOCK].fill(0x21);
        expected[3 * BLOCK..].copy_from_slice(b"right");
        let end = expected.len() as u64;
        let mut segment = Segment::create(&path, end).unwrap();
        segment.append(&expected).unwrap();
        let old = segment.committed_reader(start).unwrap();

        let page = [0x42; BLOCK];
        let offset = segment
            .reuse_transaction(start, start + 4, |window| {
                window.write_group(&[&page, b"xy"])?;
                window.write_group(&[b"zz"])
            })
            .unwrap();
        assert_eq!(offset, start);
        assert_eq!(segment.len(), end);
        assert_eq!(
            old.read(&location(0, &expected[..BLOCK])).unwrap(),
            &expected[..BLOCK]
        );
        assert!(old.read(&location(start, &page)).is_err());
        drop(old);
        segment.validate_for_maintenance().unwrap();
        drop(segment);

        let segment = Segment::open(&path, end).unwrap();
        assert_eq!(segment.len(), end);
        assert_eq!(segment.read(&location(start, &page)).unwrap(), page);
        assert_eq!(
            segment.read(&location(2 * start, b"xyzz")).unwrap(),
            b"xyzz"
        );
        expected[BLOCK..2 * BLOCK].copy_from_slice(&page);
        expected[2 * BLOCK..2 * BLOCK + 4].copy_from_slice(b"xyzz");
        assert_eq!(std::fs::read(&path).unwrap(), expected);
    }

    #[test]
    fn reuse_transaction_rejects_invalid_ranges_and_groups_before_writing() {
        let dir = Dir::new();
        let path = dir.0.join("segment");
        let original = vec![0x21; BLOCK + 1];
        let mut segment = Segment::create(&path, MAX_TRANSACTION_BYTES).unwrap();
        segment.append(&original).unwrap();
        for (start, total) in [
            (1, 1),
            (0, 0),
            (0, MAX_TRANSACTION_BYTES + 1),
            (0, GAP_ALIGNMENT + 1),
            (GAP_ALIGNMENT, 1),
            (u64::MAX - (GAP_ALIGNMENT - 1), 1),
        ] {
            let error = segment
                .reuse_transaction(start, total, |_| panic!("invalid preflight ran fill"))
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
        }
        let result = segment.reuse_transaction(0, 2, |window| {
            assert_eq!(
                window.write_group(&[b"too long"]).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            assert!(window.write_group(&[b"ok"]).is_err());
            Ok(())
        });
        assert!(result.is_err());
        segment.validate_for_maintenance().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), original);

        // An unexpected external length change cannot make this write extend EOF.
        segment.file.set_len(1).unwrap();
        let error = segment
            .reuse_transaction(0, 1, |_| panic!("inconsistent length ran fill"))
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(segment.file.metadata().unwrap().len(), 1);
    }

    fn assert_gap_fenced(segment: &mut Segment, end: u64) {
        assert_eq!(segment.len(), end);
        assert_eq!(segment.file.metadata().unwrap().len(), end);
        assert!(segment.ensure_writable().is_err());
        assert!(segment.reader().is_err());
        assert!(segment.committed_reader(1).is_err());
        assert_eq!(
            segment
                .reuse_transaction(GAP_ALIGNMENT, 1, |_| panic!("fenced reuse ran fill"))
                .unwrap_err()
                .to_string(),
            "segment requires recovery"
        );
    }

    #[test]
    fn failed_gap_allows_only_disjoint_verified_locations() {
        let dir = Dir::new();
        let end = 3 * GAP_ALIGNMENT;
        let mut segment = Segment::create(&dir.0.join("segment"), end).unwrap();
        segment.append(&vec![0x21; end as usize]).unwrap();
        segment
            .reuse_transaction(GAP_ALIGNMENT, 4, |window| {
                window.write_group(&[b"abc"])?;
                Err(Error::other("replay stopped"))
            })
            .unwrap_err();
        assert_gap_fenced(&mut segment, end);
        assert!(segment.indexed_reader(end + 1).is_err());
        let reader = segment.indexed_reader(end).unwrap();
        let left = location(GAP_ALIGNMENT - 1, b"!");
        let right = location(2 * GAP_ALIGNMENT, b"!");
        assert_eq!(reader.read(&left).unwrap(), b"!");
        assert_eq!(reader.read(&right).unwrap(), b"!");
        for neighbor in [&left, &right] {
            assert_eq!(
                reader
                    .read_verified_range(std::slice::from_ref(neighbor), 1, neighbor.digest, 0..1)
                    .unwrap(),
                b"!"
            );
        }
        for loc in [
            location(GAP_ALIGNMENT - 1, b"!a"),
            location(GAP_ALIGNMENT, b"abc"),
            location(2 * GAP_ALIGNMENT - 1, b"!!"),
        ] {
            // These digests match the actual bytes, including the untouched
            // padding in the last reserved block. None is publishable.
            segment.read(&loc).unwrap();
            let single = reader.read(&loc).unwrap_err();
            let size = loc.len as usize;
            let ranged = reader
                .read_verified_range(std::slice::from_ref(&loc), size, loc.digest, 0..size)
                .unwrap_err();
            assert_eq!(ranged.kind(), single.kind());
            assert_eq!(ranged.to_string(), single.to_string());
            #[cfg(feature = "reference")]
            assert!(reader.read_committed(&loc).is_err());
        }
        // A partial read must also reject a later excluded extent whose
        // bytes match the manifest, even when the requested byte is safe.
        let mixed = [left, location(GAP_ALIGNMENT, b"abc")];
        assert_eq!(
            reader
                .read_verified_range(&mixed, 4, location(0, b"!abc").digest, 0..1)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        assert!(reader.read(&location(end, b"!")).is_err());
        assert!(
            segment
                .indexed_reader(GAP_ALIGNMENT)
                .unwrap()
                .read(&right)
                .is_err()
        );
    }

    #[test]
    fn reuse_transaction_fences_first_or_later_write_and_sync_failures() {
        use append_fault::Point::{AfterSync, BeforeSync, WriteAt};
        let dir = Dir::new();
        let start = GAP_ALIGNMENT;
        for (index, (point, written)) in [
            (WriteAt(start), &b""[..]),
            (WriteAt(start + 2), &b"ab"[..]),
            (BeforeSync, &b"abcd"[..]),
            (AfterSync, &b"abcd"[..]),
        ]
        .into_iter()
        .enumerate()
        {
            let path = dir.0.join(index.to_string());
            let mut expected = vec![0x21; 3 * BLOCK];
            let end = expected.len() as u64;
            let mut segment = Segment::create(&path, end).unwrap();
            segment.append(&expected).unwrap();
            let error = append_fault::at(point, || {
                segment.reuse_transaction(start, 4, |window| {
                    window.write_group(&[b"ab"])?;
                    window.write_group(&[b"cd"])
                })
            })
            .unwrap_err();
            assert_eq!(error.to_string(), "injected append I/O error");
            assert_gap_fenced(&mut segment, end);
            drop(segment);

            let reopened = Segment::open(&path, end).unwrap();
            assert_eq!(reopened.len(), end);
            expected[BLOCK..BLOCK + written.len()].copy_from_slice(written);
            assert_eq!(std::fs::read(&path).unwrap(), expected);
        }
    }

    #[test]
    fn reuse_transaction_fences_incomplete_fill_and_unwind() {
        struct Interrupted;
        let dir = Dir::new();
        let start = GAP_ALIGNMENT;
        for unwind in [false, true] {
            let path = dir.0.join(unwind.to_string());
            let mut expected = vec![0x21; 3 * BLOCK];
            let end = expected.len() as u64;
            let mut segment = Segment::create(&path, end).unwrap();
            segment.append(&expected).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                segment.reuse_transaction(start, 3, |window| {
                    window.write_group(&[b"xy"])?;
                    if unwind {
                        std::panic::panic_any(Interrupted);
                    }
                    Ok(())
                })
            }));
            if unwind {
                assert!(result.is_err_and(|payload| payload.is::<Interrupted>()));
            } else {
                assert_eq!(result.unwrap().unwrap_err().kind(), ErrorKind::InvalidInput);
            }
            assert_gap_fenced(&mut segment, end);
            expected[BLOCK..BLOCK + 2].copy_from_slice(b"xy");
            assert_eq!(std::fs::read(&path).unwrap(), expected);
        }
    }

    #[test]
    fn append_transaction_spans_groups_and_keeps_offsets_after_reopen() {
        let dir = Dir::new();
        let path = dir.0.join("segment");
        let mut segment = Segment::create(&path, MAX_GROUP_BYTES + 7).unwrap();
        let prior = segment.append(b"old").unwrap();
        let data = vec![7; MAX];
        let group = [data.as_slice(); 16];
        let offset = segment
            .append_transaction(MAX_GROUP_BYTES + 4, |window| {
                window.write_group(&group)?;
                window.write_group(&[b"tail"])
            })
            .unwrap();
        assert_eq!(offset, 3);
        assert_eq!(segment.len(), MAX_GROUP_BYTES + 7);
        segment.ensure_writable().unwrap();
        drop(segment);

        let segment = Segment::open(&path, MAX_GROUP_BYTES + 7).unwrap();
        assert_eq!(segment.read(&prior).unwrap(), b"old");
        for index in 0..16 {
            assert_eq!(
                segment
                    .read(&location(offset + index * MAX as u64, &data))
                    .unwrap(),
                data
            );
        }
        assert_eq!(
            segment
                .read(&location(offset + MAX_GROUP_BYTES, b"tail"))
                .unwrap(),
            b"tail"
        );
    }

    #[test]
    fn append_transaction_validates_before_reserving_and_never_retries_a_failed_group() {
        let dir = Dir::new();
        let path = dir.0.join("segment");
        let mut segment = Segment::create(&path, MAX_TRANSACTION_BYTES).unwrap();
        segment.append(b"old").unwrap();
        for (total, expected) in [
            (0, ErrorKind::InvalidInput),
            (MAX_TRANSACTION_BYTES + 1, ErrorKind::InvalidInput),
            (MAX_TRANSACTION_BYTES, ErrorKind::StorageFull),
        ] {
            let error = segment
                .append_transaction(total, |_| panic!("invalid preflight ran fill"))
                .unwrap_err();
            assert_eq!(error.kind(), expected);
        }
        let data = vec![0; MAX];
        for chunks in [&[][..], &[b"x".as_slice(); 65], &[data.as_slice(); 17]] {
            let error = segment
                .append_transaction(5 << 20, |window| window.write_group(chunks))
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
        }
        let error = segment
            .append_transaction(2, |window| {
                assert_eq!(
                    window.write_group(&[b"yes"]).unwrap_err().kind(),
                    ErrorKind::InvalidInput
                );
                assert!(window.write_group(&[b"ok"]).is_err());
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "append transaction write failed");
        assert_eq!(segment.len(), 3);
        assert_eq!(std::fs::read(&path).unwrap(), b"old");
        segment.ensure_writable().unwrap();

        let error = segment
            .append_transaction(3, |window| {
                window.write_group(&[b"x"])?;
                assert!(window.write_group(&[b"", b"yz"]).is_err());
                assert!(window.write_group(&[b"yz"]).is_err());
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "append transaction write failed");
        assert_eq!(segment.len(), 6);
        assert_eq!(std::fs::read(&path).unwrap(), b"oldx");
        assert!(segment.ensure_writable().is_err());
        assert!(segment.committed_reader(4).is_err());
        assert_eq!(
            segment
                .committed_reader(3)
                .unwrap()
                .read(&location(0, b"old"))
                .unwrap(),
            b"old"
        );
    }

    #[test]
    fn append_transaction_fences_mismatched_fill_and_unwind_after_a_group() {
        for unwind in [false, true] {
            let dir = Dir::new();
            let path = dir.0.join("segment");
            let mut segment = Segment::create(&path, 16).unwrap();
            segment.append(b"old").unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                segment.append_transaction(4, |window| {
                    window.write_group(&[b"xy"])?;
                    assert!(!unwind, "fill unwound after writing a group");
                    Ok(())
                })
            }));
            if unwind {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().unwrap_err().kind(), ErrorKind::InvalidInput);
            }
            assert_eq!(segment.len(), 7);
            assert_eq!(std::fs::read(&path).unwrap(), b"oldxy");
            assert!(segment.ensure_writable().is_err());
            assert!(segment.committed_reader(4).is_err());
        }
    }
}
