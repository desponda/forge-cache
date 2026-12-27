use super::Segment;
#[cfg(test)]
use super::append_fault;
use crate::MAX;
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::FileExt;

const MAX_TRANSACTION_BYTES: u64 = 128 << 20;
const MAX_GROUP_BYTES: u64 = 4 << 20;

/// Sequential writes inside a single segment append. A window publishes
/// neither offsets nor a durable result until its enclosing append succeeds.
pub struct AppendWindow<'a> {
    segment: &'a mut Segment,
    next: u64,
    end: u64,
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
        let mut window = AppendWindow {
            segment: self,
            next: start,
            end,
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
        self.fenced_prefix = None;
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
        // Reserve the full transaction before the first attempted write.
        // Leave this fence in place through unwind, write, and sync errors.
        if self.segment.fenced_prefix.is_none() {
            self.segment.fenced_prefix = Some(self.next);
            self.segment.end = self.end;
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
