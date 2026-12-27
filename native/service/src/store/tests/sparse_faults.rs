//! A failed replay may alter the free gap but cannot publish any of its extents.

use crate::store::{
    LargeRetirement, OBJECT_LIMIT, STORE_SEGMENT_FILE, Store, cas_dir::Dir, digest,
};
use std::{
    cell::Cell,
    fs,
    io::{self, Cursor, ErrorKind, Read, Seek, SeekFrom},
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const FIRST_GROUP: usize = 4 << 20;
const NOVEL_CHUNKS: usize = FIRST_GROUP / CHUNK + 1;
const LARGE: usize = OBJECT_LIMIT + 1;
const GAP: usize = NOVEL_CHUNKS * CHUNK + BLOCK;
const CAPACITY: u64 = (GAP + 2 * BLOCK) as u64;
const OBJECTS: u64 = 8;
const PARTS: u64 = 128;
const LEFT: [u8; BLOCK] = [21; BLOCK];
const RIGHT: [u8; BLOCK] = [23; BLOCK];

#[derive(Clone, Copy, Debug)]
enum Fault {
    ChangedByte,
    EarlyEof,
}

struct FaultySource<'a> {
    input: Cursor<&'a [u8]>,
    started: bool,
    replaying: bool,
    injected: &'a Cell<bool>,
    fault: Fault,
}

impl Seek for FaultySource<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        if from == SeekFrom::Start(0) {
            self.replaying = self.started;
            self.started = true;
        }
        self.input.seek(from)
    }
}

impl Read for FaultySource<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.replaying && self.input.position() == FIRST_GROUP as u64 {
            self.injected.set(true);
            return match self.fault {
                Fault::ChangedByte => {
                    let n = self.input.read(bytes)?;
                    assert!(n > 0);
                    bytes[0] ^= 1;
                    Ok(n)
                }
                Fault::EarlyEof => Ok(0),
            };
        }
        self.input.read(bytes)
    }
}

fn open(dir: &Dir, existing: bool) -> Store {
    Store::open_large(&dir.0, CAPACITY, OBJECTS, PARTS, existing).unwrap()
}

fn require_neighbors(store: &Store) {
    for expected in [&LEFT[..], &RIGHT[..]] {
        assert_eq!(
            store
                .get(digest(expected), BLOCK as u64)
                .unwrap()
                .as_deref(),
            Some(expected)
        );
    }
}

fn check_second_pass(fault: Fault) {
    let dir = Dir::new();
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let mut victim = vec![11; GAP];
    for (i, chunk) in victim[..NOVEL_CHUNKS * CHUNK]
        .as_chunks_mut::<CHUNK>()
        .0
        .iter_mut()
        .enumerate()
    {
        chunk[0] = 64 + i as u8;
    }
    assert!(
        forge_storage::split(&victim)
            .map(<[u8]>::len)
            .eq(std::iter::repeat_n(CHUNK, NOVEL_CHUNKS).chain([BLOCK]))
    );

    let mut store = open(&dir, false);
    let member = store.ensure_member_id().unwrap();
    for bytes in [&LEFT[..], victim.as_slice(), &RIGHT[..]] {
        store.put(digest(bytes), bytes).unwrap();
    }
    let retired = (digest(&victim), GAP as u64);
    drop(victim);
    drop(store);
    assert_eq!(fs::metadata(&segment).unwrap().len(), CAPACITY);
    assert_eq!(
        LargeRetirement::inspect(&dir.0, member, CAPACITY, OBJECTS, PARTS, &[retired])
            .unwrap()
            .apply()
            .unwrap(),
        (1, 0),
        "the final live extent must prevent trimming the gap"
    );

    let mut data = vec![7; LARGE];
    for (index, chunk) in data[..OBJECT_LIMIT]
        .as_chunks_mut::<CHUNK>()
        .0
        .iter_mut()
        .enumerate()
    {
        chunk[0] = (index % NOVEL_CHUNKS) as u8;
    }
    assert!(
        forge_storage::split(&data)
            .map(<[u8]>::len)
            .eq(std::iter::repeat_n(CHUNK, OBJECT_LIMIT / CHUNK).chain([1]))
    );
    let key = digest(&data);
    let mut store = open(&dir, true);
    let before = store.inventory_summary().unwrap();
    assert_eq!((before.objects, before.chunks, before.cas_parts), (2, 2, 2));
    assert_eq!(before.committed_end, CAPACITY);
    require_neighbors(&store);

    let injected = Cell::new(false);
    let source = FaultySource {
        input: Cursor::new(data.as_slice()),
        started: false,
        replaying: false,
        injected: &injected,
        fault,
    };
    let (result, kind) = match fault {
        Fault::ChangedByte => {
            let admit = Store::prepare_large(key, LARGE as u64, source).unwrap();
            assert!(!injected.get(), "preparation must read the original source");
            (admit(&mut store), ErrorKind::InvalidData)
        }
        Fault::EarlyEof => (
            store.put_large(key, LARGE as u64, source),
            ErrorKind::UnexpectedEof,
        ),
    };
    assert_eq!(
        result.expect_err("faulty replay was acknowledged").kind(),
        kind
    );
    assert!(injected.get(), "never reached the second replay group");
    assert_eq!(fs::metadata(&segment).unwrap().len(), CAPACITY);
    let physical = fs::read(&segment).unwrap();
    assert_eq!(&physical[..BLOCK], LEFT.as_slice());
    assert_eq!(&physical[BLOCK + GAP..], RIGHT.as_slice());
    assert_eq!(
        &physical[BLOCK..BLOCK + FIRST_GROUP],
        &data[..FIRST_GROUP],
        "the first replay group must have actually written inside the gap"
    );
    drop(physical);

    assert!(!store.contains(key, LARGE as u64).unwrap());
    let mut failed = store.inventory_summary().unwrap();
    // An I/O fence can require strict reopen even when the index and
    // live extents are intact. Compare the accounting independently.
    failed.segment_writable = before.segment_writable;
    assert_eq!(failed, before);
    require_neighbors(&store);
    drop(store);

    let mut reopened = open(&dir, true);
    assert_eq!(reopened.member_id().unwrap(), Some(member));
    assert_eq!(reopened.inventory_summary().unwrap(), before);
    assert!(!reopened.contains(key, LARGE as u64).unwrap());
    assert!(!reopened.contains(retired.0, retired.1).unwrap());
    require_neighbors(&reopened);
    let admit = Store::prepare_large(key, LARGE as u64, Cursor::new(data.as_slice())).unwrap();
    admit(&mut reopened).unwrap();
    assert_eq!(fs::metadata(&segment).unwrap().len(), CAPACITY);
    drop(reopened);

    let reopened = open(&dir, true);
    let summary = reopened.inventory_summary().unwrap();
    assert_eq!(summary.committed_end, CAPACITY);
    assert_eq!(summary.objects, 3);
    assert_eq!(summary.chunks, (2 + NOVEL_CHUNKS + 1) as u64);
    assert_eq!(summary.cas_parts, (2 + OBJECT_LIMIT / CHUNK + 1) as u64);
    assert_eq!(reopened.member_id().unwrap(), Some(member));
    assert!(!reopened.contains(retired.0, retired.1).unwrap());
    require_neighbors(&reopened);
    let mut reader = reopened
        .large_read(key, LARGE as u64, 0..LARGE)
        .unwrap()
        .unwrap();
    let mut remaining = data.as_slice();
    while let Some(part) = reader.next_chunk().unwrap() {
        assert!(!part.is_empty());
        remaining = remaining
            .strip_prefix(part.as_slice())
            .expect("wrong reopened bytes");
    }
    assert!(remaining.is_empty());
}

#[test]
fn sparse_prepared_replay_rejects_changed_bytes_after_writing_the_first_group() {
    check_second_pass(Fault::ChangedByte);
}

#[test]
fn sparse_direct_replay_rejects_short_source_after_writing_the_first_group() {
    check_second_pass(Fault::EarlyEof);
}
