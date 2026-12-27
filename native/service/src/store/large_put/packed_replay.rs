//! Count scratch traffic at the replay boundary, independently of device I/O.
use super::{Part, Plan, digest, replay_missing};
use crate::store::cas_dir::Dir;
use forge_storage::segment::Segment;
use std::{
    fs,
    io::{self, Cursor, ErrorKind, Read, Seek, SeekFrom},
};

const KIB: usize = 1024;
const MAX_CHUNK: usize = 256 * KIB;

struct Scratch<'a> {
    source: Cursor<&'a [u8]>,
    max_read: usize,
    seeks: Vec<u64>,
    reads: Vec<(u64, usize)>,
}

impl<'a> Scratch<'a> {
    fn new(bytes: &'a [u8], max_read: usize) -> Self {
        let mut source = Cursor::new(bytes);
        source.set_position(bytes.len() as u64);
        Self {
            source,
            max_read,
            seeks: Vec::new(),
            reads: Vec::new(),
        }
    }
}

impl Read for Scratch<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reads.push((self.source.position(), buf.len()));
        let len = buf.len().min(self.max_read);
        self.source.read(&mut buf[..len])
    }
}

impl Seek for Scratch<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let SeekFrom::Start(offset) = from else {
            panic!("expected an absolute replay seek");
        };
        self.seeks.push(offset);
        self.source.seek(from)
    }
}

fn layout(parts: impl IntoIterator<Item = (usize, bool)>) -> (Vec<u8>, Plan) {
    let mut bytes = Vec::new();
    let mut plan = Plan::default();
    for (i, (len, missing)) in parts.into_iter().enumerate() {
        let offset = bytes.len();
        bytes.resize(offset + len, (i + 11) as u8);
        if missing {
            plan.missing.push(Part {
                hash: digest(&bytes[offset..]),
                offset: offset as u64,
                len,
            });
            plan.missing_bytes += len as u64;
        }
    }
    (bytes, plan)
}

#[test]
fn replay_seeks_and_reads_once_per_run_at_a_hole_and_byte_limit() {
    let (input, plan) = layout(
        [(MAX_CHUNK, true); 2]
            .into_iter()
            .chain([(19 * KIB, false)])
            .chain([(MAX_CHUNK, true); 15]),
    );
    let first_end = 2 * MAX_CHUNK;
    let after_hole = first_end + 19 * KIB;
    let byte_limit = (4 << 20) + 19 * KIB;
    let expected = [&input[..first_end], &input[after_hole..]].concat();
    let mut scratch = Scratch::new(&input, usize::MAX);
    let dir = Dir::new();
    let path = dir.0.join("segment");
    let mut segment = Segment::create(&path, expected.len() as u64).unwrap();
    assert_eq!(
        segment
            .append_transaction(plan.missing_bytes, |window| {
                replay_missing(&mut scratch, &plan, window)
            })
            .unwrap(),
        0
    );
    assert_eq!(fs::read(&path).unwrap(), expected);
    assert_eq!(scratch.seeks, [0, after_hole as u64, byte_limit as u64]);
    assert_eq!(
        scratch.reads,
        [
            (0, first_end),
            (after_hole as u64, 14 * MAX_CHUNK),
            (byte_limit as u64, MAX_CHUNK),
        ]
    );
}

#[test]
fn replay_respects_the_chunk_limit_even_without_a_hole() {
    let chunk = 16 * KIB;
    let (input, plan) = layout([(chunk, true); 65]);
    let cut = 64 * chunk;
    let mut scratch = Scratch::new(&input, usize::MAX);
    let dir = Dir::new();
    let path = dir.0.join("segment");
    let mut segment = Segment::create(&path, input.len() as u64).unwrap();
    segment
        .append_transaction(plan.missing_bytes, |window| {
            replay_missing(&mut scratch, &plan, window)
        })
        .unwrap();
    assert_eq!(fs::read(&path).unwrap(), input);
    assert_eq!(scratch.seeks, [0, cut as u64]);
    assert_eq!(scratch.reads, [(0, cut), (cut as u64, chunk)]);
}

#[test]
fn fragmented_reads_append_exactly_after_the_committed_prefix() {
    let (input, plan) = layout([
        (16 * KIB, true),
        (20 * KIB, true),
        (19 * KIB + 23, false),
        (28 * KIB, true),
    ]);
    let after_hole = 55 * KIB + 23;
    let expected = [&input[..36 * KIB], &input[after_hole..]].concat();
    let prefix = b"committed prefix";
    let start = prefix.len() as u64;
    let end = start + expected.len() as u64;
    let dir = Dir::new();
    let path = dir.0.join("segment");
    let mut segment = Segment::create(&path, end + 1).unwrap();
    let committed = segment.append(prefix).unwrap();

    // Short reads cross chunk boundaries and stop at each run's end.
    let mut scratch = Scratch::new(&input, 7501);
    assert_eq!(
        segment
            .append_transaction(plan.missing_bytes, |window| {
                replay_missing(&mut scratch, &plan, window)
            })
            .unwrap(),
        start
    );
    assert_eq!(scratch.seeks, [0, after_hole as u64]);
    assert!(scratch.reads.len() > scratch.seeks.len());
    assert_eq!(segment.len(), end);
    drop(segment);

    let reopened = Segment::open(&path, end + 1).unwrap();
    assert_eq!(reopened.len(), end);
    assert_eq!(reopened.read(&committed).unwrap(), prefix);
    assert_eq!(
        fs::read(&path).unwrap(),
        [prefix.as_slice(), expected.as_slice()].concat()
    );
}

#[test]
fn replay_never_writes_a_group_with_a_changed_chunk_or_short_input() {
    let chunk = 16 * KIB;
    let (input, plan) = layout([(chunk, true); 3]);
    let mut changed = input.clone();
    changed[2 * chunk + 17] ^= 1;
    for (bytes, error_kind) in [
        (changed.as_slice(), ErrorKind::InvalidData),
        (&input[..input.len() - 1], ErrorKind::UnexpectedEof),
    ] {
        let mut scratch = Scratch::new(bytes, 7501);
        let dir = Dir::new();
        let path = dir.0.join("segment");
        let prefix = b"committed prefix";
        let mut segment = Segment::create(&path, (prefix.len() + input.len()) as u64).unwrap();
        segment.append(prefix).unwrap();
        let error = segment
            .append_transaction(plan.missing_bytes, |window| {
                replay_missing(&mut scratch, &plan, window)
            })
            .unwrap_err();
        assert_eq!(error.kind(), error_kind);
        assert_eq!(segment.len(), prefix.len() as u64);
        assert!(segment.ensure_writable().is_ok());
        assert_eq!(fs::read(&path).unwrap(), prefix);
    }
}
