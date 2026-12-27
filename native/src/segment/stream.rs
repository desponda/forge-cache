use super::{Location, Segment, SegmentReader, validate_manifest, verify_chunk};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Error, ErrorKind},
    ops::Range,
    os::unix::fs::FileExt,
};

const WINDOW_BYTES: usize = 1 << 20;
const _: () = assert!(crate::MAX <= WINDOW_BYTES);

impl Segment {
    /// Authenticate the complete object and return the requested range.
    /// Scratch space is bounded independently of the size of a contiguous run.
    pub fn read_verified_range(
        &self,
        locations: &[Location],
        size: usize,
        digest: [u8; 32],
        range: Range<usize>,
    ) -> io::Result<Vec<u8>> {
        read_verified_range(&self.file, self.end, None, locations, size, digest, range)
    }
}

impl SegmentReader {
    /// Authenticate a complete object of up to 16 MiB and return the requested
    /// range. All locations must fit the pinned end and avoid any excluded gap.
    pub fn read_verified_range(
        &self,
        locations: &[Location],
        size: usize,
        digest: [u8; 32],
        range: Range<usize>,
    ) -> io::Result<Vec<u8>> {
        read_verified_range(
            &self.file,
            self.end,
            self.excluded.as_ref(),
            locations,
            size,
            digest,
            range,
        )
    }
}

fn read_verified_range(
    file: &File,
    limit: u64,
    excluded: Option<&Range<u64>>,
    locations: &[Location],
    size: usize,
    digest: [u8; 32],
    range: Range<usize>,
) -> io::Result<Vec<u8>> {
    if range.start > range.end || range.end > size {
        return Err(Error::new(ErrorKind::InvalidInput, "invalid blob range"));
    }
    validate_manifest(limit, excluded, locations, size)?;

    let mut scratch = vec![0; size.min(WINDOW_BYTES)];
    let mut output = Vec::with_capacity(range.len());
    let mut object_hash = Sha256::new();
    let mut object_offset = 0;
    let mut previous: &[Location] = &[];
    for (window, len) in windows(locations) {
        let bytes = &mut scratch[..len];
        // Scratch still holds the previous verified window. Reuse it
        // only for identical extents and hash it at every logical position.
        if window != previous {
            file.read_exact_at(bytes, window[0].offset)?;
            let mut chunk_offset = 0;
            for loc in window {
                let end = chunk_offset + loc.len as usize;
                verify_chunk(&bytes[chunk_offset..end], loc)?;
                chunk_offset = end;
            }
            previous = window;
        }
        object_hash.update(&*bytes);

        let end = object_offset + len;
        let start = range.start.max(object_offset);
        let stop = range.end.min(end);
        if start < stop {
            output.extend_from_slice(&bytes[start - object_offset..stop - object_offset]);
        }
        object_offset = end;
    }
    if <[u8; 32]>::from(object_hash.finalize()) != digest {
        return Err(Error::new(ErrorKind::InvalidData, "object digest mismatch"));
    }
    Ok(output)
}

// Keep manifest order and stop only at chunk boundaries. Manifest validation
// already bounds every extent end and guarantees a chunk fits in one window.
fn windows(mut locations: &[Location]) -> impl Iterator<Item = (&[Location], usize)> {
    std::iter::from_fn(move || {
        let first = locations.first()?;
        let mut count = 1;
        let mut len = first.len as usize;
        for loc in &locations[1..] {
            let next = len + loc.len as usize;
            if loc.offset != first.offset + len as u64 || next > WINDOW_BYTES {
                break;
            }
            len = next;
            count += 1;
        }
        let (window, rest) = locations.split_at(count);
        locations = rest;
        Some((window, len))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX;
    use std::{
        fs,
        sync::atomic::{AtomicU64, Ordering},
    };

    fn segment(parts: &[&[u8]]) -> (Segment, Vec<Location>) {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "forge-stream-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        let maximum = parts.iter().map(|part| part.len() as u64).sum();
        let mut segment = Segment::create(&path, maximum).unwrap();
        fs::remove_file(path).unwrap();
        let locations = segment.append_batch(parts).unwrap();
        (segment, locations)
    }

    #[test]
    fn physical_runs_stop_at_whole_chunks_within_the_window_limit() {
        let sizes = [MAX, MAX, MAX, MAX - 1, 2, MAX, 19];
        let mut offset = 0;
        let mut locations: Vec<_> = sizes
            .into_iter()
            .map(|len| {
                let location = Location {
                    offset,
                    len: len as u32,
                    digest: [0; 32],
                };
                offset += len as u64;
                location
            })
            .collect();
        locations.last_mut().unwrap().offset += 1;
        locations.push(locations[0].clone());
        let observed: Vec<_> = windows(&locations)
            .map(|(window, len)| (window.len(), window[0].offset, len))
            .collect();
        assert_eq!(
            observed,
            [
                (4, 0, WINDOW_BYTES - 1),
                (2, (WINDOW_BYTES - 1) as u64, 2 + MAX),
                (1, (WINDOW_BYTES + MAX + 2) as u64, 19),
                (1, 0, MAX),
            ],
        );
    }

    #[test]
    fn range_reads_match_manifest_order_across_windows_and_reused_locations() {
        let data: Vec<_> = (0..7).map(|n| vec![n; MAX]).collect();
        let mut parts: Vec<_> = data.iter().map(Vec::as_slice).collect();
        parts.push(b"tail");
        let (segment, locations) = segment(&parts);
        let order = [0, 1, 2, 3, 4, 6, 0, 7];
        let manifest: Vec<_> = order.iter().map(|&i| locations[i].clone()).collect();
        let expected: Vec<_> = order
            .iter()
            .flat_map(|&i| parts[i].iter().copied())
            .collect();
        let digest = Sha256::digest(&expected).into();
        let size = expected.len();
        for range in [
            0..0,
            size..size,
            1..7,
            WINDOW_BYTES - 3..WINDOW_BYTES + 3,
            5 * MAX - 3..5 * MAX + 3,
            size - 7..size,
            0..size,
        ] {
            let output = segment
                .read_verified_range(&manifest, size, digest, range.clone())
                .unwrap();
            assert_eq!(output, expected[range]);
        }
    }

    #[test]
    fn cloned_reader_pins_the_committed_end_across_later_appends() {
        use crate::segment::{cas_dir::Dir, location};

        let dir = Dir::new();
        let path = dir.0.join("segment");
        let mut segment = Segment::create(&path, 32).unwrap();
        let committed = segment.append_batch(&[b"ab", b"cd"]).unwrap();
        let end = segment.len();
        let unpublished = segment.append(b"old").unwrap();
        let reader = segment.committed_reader(end).unwrap();
        let snapshot = reader.clone();
        drop(reader);
        let later = segment.append(b"new").unwrap();

        let digest = Sha256::digest(b"abcd").into();
        assert_eq!(
            snapshot
                .read_verified_range(&committed, 4, digest, 1..3)
                .unwrap(),
            b"bc"
        );
        let mut reordered = committed;
        reordered.swap(0, 1);
        assert_eq!(
            snapshot
                .read_verified_range(&reordered, 4, digest, 0..0)
                .unwrap_err()
                .to_string(),
            "object digest mismatch"
        );
        for loc in [unpublished, later, location(end - 1, b"do")] {
            let manifest = std::slice::from_ref(&loc);
            let size = loc.len as usize;
            segment
                .read_verified_range(manifest, size, loc.digest, 0..0)
                .unwrap();
            let error = snapshot
                .read_verified_range(manifest, size, loc.digest, 0..0)
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            assert_eq!(error.to_string(), "invalid chunk range");
        }

        drop(segment);
        assert!(Segment::open(&path, 32).is_err());
        drop(snapshot);
        assert_eq!(Segment::open(&path, 32).unwrap().len(), 10);
    }

    #[test]
    fn corruption_outside_the_range_rejects_small_and_empty_reads() {
        let data = vec![17; MAX];
        let parts = [data.as_slice(); 5];
        let (segment, locations) = segment(&parts);
        let size = MAX * parts.len();
        let mut hash = Sha256::new();
        for part in parts {
            hash.update(part);
        }
        let digest = hash.finalize().into();
        assert!(
            segment
                .read_verified_range(&locations, size, digest, size..size)
                .unwrap()
                .is_empty()
        );
        let reader = segment.reader().unwrap();
        assert_eq!(
            reader
                .read_verified_range(&locations, size, digest, 0..1)
                .unwrap(),
            [17]
        );
        segment.file.write_all_at(&[0], (size - 1) as u64).unwrap();
        for range in [0..1, 0..0, size..size] {
            for result in [
                segment.read_verified_range(&locations, size, digest, range.clone()),
                reader.read_verified_range(&locations, size, digest, range),
            ] {
                let error = result.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::InvalidData);
                assert_eq!(error.to_string(), "chunk digest mismatch");
            }
        }
    }

    #[test]
    fn valid_chunks_in_the_wrong_order_fail_whole_object_verification() {
        let (segment, mut locations) = segment(&[b"ab", b"cd"]);
        let digest = Sha256::digest(b"abcd").into();
        locations.swap(0, 1);
        let error = segment
            .read_verified_range(&locations, 4, digest, 0..0)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "object digest mismatch");
        assert_eq!(
            segment
                .read_verified_range(&locations, 4, digest, 0..5)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput,
        );
        locations[0].offset = u64::MAX;
        assert_eq!(
            segment
                .read_verified_range(&locations, 4, digest, 0..0)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData,
        );
    }
}
