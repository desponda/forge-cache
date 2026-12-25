//! Count logical bytes requested from the segment, including a whole extent
//! rejected after a digest mismatch. Page-cache and device traffic differ.

use super::*;
use crate::store::{cas_dir::Dir, digest};
use std::{
    cell::Cell,
    fs::OpenOptions,
    io::{Cursor, Read, Seek, SeekFrom},
    os::unix::fs::FileExt,
};

thread_local! {
    static EXTENTS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

pub(super) fn record_extent(len: usize) {
    let (calls, bytes) = EXTENTS.get();
    EXTENTS.set((calls + 1, bytes + len));
}

pub(super) fn take() -> (usize, usize) {
    EXTENTS.replace((0, 0))
}

const PARTS: usize = 64;
const SIZE: usize = PARTS * MAX_CHUNK + 1;

const SHORT_CHUNK: usize = 17_087;
const COPIES: usize = OBJECT_LIMIT.div_ceil(SHORT_CHUNK);
const REPEATED_END: usize = COPIES * SHORT_CHUNK;
const SHORT_TAIL: [u8; 31] = [0xe7; 31];
const REPEATED_SIZE: usize = REPEATED_END + SHORT_TAIL.len();

struct RepeatedInput<'a> {
    chunk: &'a [u8],
    offset: usize,
}

impl Read for RepeatedInput<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let count = output.len().min(REPEATED_SIZE - self.offset);
        for (index, byte) in (self.offset..self.offset + count).zip(&mut output[..count]) {
            *byte = if index < REPEATED_END {
                self.chunk[index % SHORT_CHUNK]
            } else {
                SHORT_TAIL[index - REPEATED_END]
            };
        }
        self.offset += count;
        Ok(count)
    }
}

impl Seek for RepeatedInput<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        match from {
            SeekFrom::Start(offset) if offset <= REPEATED_SIZE as u64 => {
                self.offset = offset as usize;
                Ok(offset)
            }
            _ => Err(io::Error::new(
                ErrorKind::InvalidInput,
                "unsupported fixture seek",
            )),
        }
    }
}

#[test]
fn captures_many_logical_extents_from_a_real_admission_and_discards_on_cancel() {
    // CDC v1 first cuts seed 6's xorshift stream at 17,087 bytes.
    let mut word = 6u32;
    let chunk: Vec<_> = (0..SHORT_CHUNK)
        .map(|_| {
            word ^= word << 13;
            word ^= word >> 17;
            word ^= word << 5;
            word as u8
        })
        .collect();
    let mut whole = Sha256::new();
    for _ in 0..COPIES {
        whole.update(&chunk);
    }
    whole.update(SHORT_TAIL);
    let key = Key::from(whole.finalize());
    let dir = Dir::new();
    let capacity = (SHORT_CHUNK + SHORT_TAIL.len()) as u64;
    let mut store = Store::open_large(&dir.0, capacity, 4, 2048, false).unwrap();
    store
        .put_large(
            key,
            REPEATED_SIZE as u64,
            RepeatedInput {
                chunk: &chunk,
                offset: 0,
            },
        )
        .unwrap();
    drop(store);
    let store = Store::open_large(&dir.0, capacity, 4, 2048, true).unwrap();
    let summary = store.inventory_summary().unwrap();
    assert_eq!(summary.chunks, 2);
    assert_eq!(summary.cas_parts as usize, COPIES + 1);
    assert_eq!(summary.committed_end, capacity);

    let start = SHORT_CHUNK - 7;
    let range = start..start + LARGE_READ_BUFFER_LIMIT;
    // The slice starts in extent zero and ends in extent eight.
    assert_eq!((range.end - 1) / SHORT_CHUNK, 8);
    let read = |range| {
        take();
        let bytes = store
            .large_read_buffered_while(key, REPEATED_SIZE as u64, range, || true)
            .unwrap()
            .unwrap();
        assert_eq!(take(), (2, capacity as usize));
        bytes
    };
    let bytes = read(range.clone());
    assert_eq!(bytes.len(), LARGE_READ_BUFFER_LIMIT);
    assert!(
        bytes
            .iter()
            .zip(range.clone())
            .all(|(&byte, at)| byte == chunk[at % SHORT_CHUNK])
    );
    assert_eq!(read(REPEATED_END..REPEATED_SIZE), SHORT_TAIL);
    assert!(read(REPEATED_SIZE..REPEATED_SIZE).is_empty());

    // Check liveness after the first physical extent starts supplying the
    // slice, but before verification can reach its final distinct extent.
    let checks = Cell::new(0);
    let error = store
        .large_read_buffered_while(key, REPEATED_SIZE as u64, range, || {
            if EXTENTS.get().0 == 1 {
                checks.set(checks.get() + 1);
            }
            checks.get() < 4
        })
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Interrupted);
    assert_eq!(checks.get(), 4);
    assert_eq!(take(), (1, SHORT_CHUNK));
}

#[test]
fn counts_cross_boundary_reads_before_corruption_and_after_repair() {
    for repeated in [false, true] {
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, 32 << 20, 4, 128, false).unwrap();
        let mut data = vec![7; SIZE];
        if !repeated {
            for (i, chunk) in data[..SIZE - 1]
                .as_chunks_mut::<MAX_CHUNK>()
                .0
                .iter_mut()
                .enumerate()
            {
                chunk[0] = i as u8;
            }
        }
        data[SIZE - 1] = 9;
        assert!(
            split(&data)
                .map(<[u8]>::len)
                .eq([MAX_CHUNK; PARTS].into_iter().chain([1]))
        );
        let key = digest(&data);
        store
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap();
        assert_eq!(
            store.payload.len(),
            if repeated { MAX_CHUNK + 1 } else { SIZE } as u64
        );
        let segment = OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap();
        let tail = store.payload.len() - 1;
        let range = MAX_CHUNK - 3..MAX_CHUNK + 5;
        let authenticate = if repeated {
            (2, MAX_CHUNK + 1)
        } else {
            (PARTS + 1, SIZE)
        };
        let read_range = || {
            take();
            let mut read = store
                .large_read(key, SIZE as u64, range.clone())
                .unwrap()
                .unwrap();
            assert_eq!(take(), authenticate, "authentication, repeated={repeated}");
            assert_eq!(
                read.next_chunk().unwrap().unwrap(),
                data[range.start..MAX_CHUNK]
            );
            assert_eq!(
                read.next_chunk().unwrap().unwrap(),
                data[MAX_CHUNK..range.end]
            );
            assert!(read.next_chunk().unwrap().is_none());
            assert_eq!(take(), (2, 2 * MAX_CHUNK), "delivery, repeated={repeated}");
        };
        read_range();

        segment.write_all_at(&[0], tail).unwrap();
        let error = store
            .large_read(key, SIZE as u64, range.clone())
            .err()
            .expect("cold read accepted corrupt tail");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(take(), authenticate, "corrupt tail, repeated={repeated}");
        segment.write_all_at(&[9], tail).unwrap();
        read_range();

        let mut read = store
            .large_read(key, SIZE as u64, range.clone())
            .unwrap()
            .unwrap();
        assert_eq!(take(), authenticate);
        // Delivery still rechecks the full touched extents after the proof.
        segment.write_all_at(&[0xff], 11).unwrap();
        assert_eq!(
            read.next_chunk().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(take(), (1, MAX_CHUNK));
        drop(read);
        let error = store
            .large_read(key, SIZE as u64, range.clone())
            .err()
            .expect("cold read accepted corrupt first extent");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(take(), (1, MAX_CHUNK));
    }
}

#[test]
fn final_run_of_repeats_still_requires_a_nonfinal_cdc_boundary() {
    let dir = Dir::new();
    let mut store = Store::open_large(&dir.0, 32 << 20, 4, 256, false).unwrap();
    let part = vec![7; MAX_CHUNK / 2 + 1];
    const OCCURRENCES: usize = PARTS * 2;
    let size = part.len() * OCCURRENCES;
    let mut whole = Sha256::new();
    for _ in 0..OCCURRENCES {
        whole.update(&part);
    }
    let key = Key::from(whole.finalize());
    assert_eq!(
        split(&[part.as_slice(), &[7]].concat())
            .next()
            .unwrap()
            .len(),
        part.len() + 1
    );
    let location = store.payload.append(&part).unwrap();
    let manifest = vec![location.digest; OCCURRENCES];
    // Correct lengths and digests cannot make this false boundary canonical.
    let tx = store.db.begin_write().unwrap();
    tx.open_table(CHUNKS)
        .unwrap()
        .insert(&location.digest, (location.offset, location.len))
        .unwrap();
    tx.open_table(OBJECTS)
        .unwrap()
        .insert(&key, (size as u32, manifest.as_flattened()))
        .unwrap();
    tx.open_table(USAGE)
        .unwrap()
        .insert(0, (OCCURRENCES as u64, store.payload.len()))
        .unwrap();
    store.commit(tx).unwrap();
    take();
    let error = store
        .large_read(key, size as u64, 0..5)
        .err()
        .expect("repeated final extent masked a false nonfinal cut");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(take(), (1, part.len()));
}
