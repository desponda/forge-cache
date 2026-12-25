use super::*;
use crate::store::{cas_dir::Dir, failed_sync::inject_with_cache_size};
use std::{
    cell::Cell,
    fs,
    io::Cursor,
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

const CHUNK: usize = 256 << 10;
const SIZE: usize = OBJECT_LIMIT + 1;
const PARTS: u64 = SIZE.div_ceil(CHUNK) as u64;

fn assert_large(store: &Store, bytes: &[u8]) {
    let mut stream = store
        .large_read(digest(bytes), bytes.len() as u64, 0..bytes.len())
        .unwrap()
        .unwrap();
    let mut offset = 0;
    while let Some(chunk) = stream.next_chunk().unwrap() {
        assert!(
            bytes[offset..].starts_with(&chunk),
            "wrong bytes at {offset}"
        );
        offset += chunk.len();
    }
    assert_eq!(offset, bytes.len());
}

fn charges(store: &Store) -> (u64, u64, u64) {
    let tx = store.db.begin_read().unwrap();
    let usage = tx.open_table(USAGE).unwrap();
    let (parts, end) = usage.get(0).unwrap().unwrap().value();
    let unique = tx.open_table(CHUNKS).unwrap().len().unwrap();
    (parts, end, unique)
}

#[test]
fn concurrent_preparation_resolves_overlap_at_admission() {
    let dir = Dir::new();
    let first = vec![7; SIZE];
    let mut second = first.clone();
    second[SIZE - 1] = 8;
    // The constant run has 64 references to one max-size chunk. Each object
    // adds its own short tail, so charging the common chunk twice cannot fit.
    let capacity = CHUNK as u64 + 2;
    let ready = Barrier::new(2);
    let (first_plan, second_plan) = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            ready.wait();
            Store::prepare_large(digest(&first), SIZE as u64, Cursor::new(&first)).unwrap()
        });
        let b = scope.spawn(|| {
            ready.wait();
            Store::prepare_large(digest(&second), SIZE as u64, Cursor::new(&second)).unwrap()
        });
        (a.join().unwrap(), b.join().unwrap())
    });

    let mut store = Store::open_large(&dir.0, capacity, 2, 2 * PARTS, false).unwrap();
    assert_eq!(charges(&store), (0, 0, 0));
    first_plan(&mut store).unwrap();
    assert_eq!(charges(&store), (PARTS, CHUNK as u64 + 1, 2));
    second_plan(&mut store).unwrap();
    assert_eq!(charges(&store), (2 * PARTS, capacity, 3));
    assert_eq!(store.payload.len(), capacity);
    drop(store);

    let store = Store::open_large(&dir.0, capacity, 2, 2 * PARTS, true).unwrap();
    assert_large(&store, &first);
    assert_large(&store, &second);
}

struct Scratch<'a> {
    bytes: Cursor<&'a [u8]>,
    reject_reads: &'a Cell<bool>,
}

impl Read for Scratch<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.reject_reads.get() {
            return Err(Error::other("fixture scratch read failed"));
        }
        self.bytes.read(buffer)
    }
}

impl Seek for Scratch<'_> {
    fn seek(&mut self, origin: SeekFrom) -> io::Result<u64> {
        self.bytes.seek(origin)
    }
}

#[test]
fn prepared_replay_scratch_error_leaves_writer_usable() {
    let dir = Dir::new();
    let data = vec![7; SIZE];
    let key = digest(&data);
    let mut store = Store::open_large(&dir.0, CHUNK as u64 + 2, 2, PARTS + 1, false).unwrap();
    let notices = Arc::new(AtomicUsize::new(0));
    let signal = notices.clone();
    store.on_commit_failure(move || {
        signal.fetch_add(1, SeqCst);
    });
    let reject_reads = Cell::new(false);
    let scratch = Scratch {
        bytes: Cursor::new(&data),
        reject_reads: &reject_reads,
    };
    let prepared = Store::prepare_large(key, SIZE as u64, scratch).unwrap();
    reject_reads.set(true);
    let error = prepared(&mut store).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Other);
    assert_eq!(error.to_string(), "fixture scratch read failed");
    assert_eq!(notices.load(SeqCst), 0);
    assert_eq!(charges(&store), (0, 0, 0));
    assert_eq!(store.payload.len(), 0);
    assert!(!store.contains(key, SIZE as u64).unwrap());

    store.put(digest(b"x"), b"x").unwrap();
    Store::prepare_large(key, SIZE as u64, Cursor::new(&data)).unwrap()(&mut store).unwrap();
    assert_eq!(charges(&store), (PARTS + 1, CHUNK as u64 + 2, 3));
    assert_eq!(notices.load(SeqCst), 0);
    assert_large(&store, &data);
}

#[test]
fn prepared_post_payload_index_error_fences_until_strict_recovery() {
    let dir = Dir::new();
    let payload = dir.0.join("payload.v1.seg");
    let prior = b"acknowledged";
    let prior_key = digest(prior);
    let prior_end = prior.len() as u64;
    let data = vec![7; SIZE];
    let key = digest(&data);
    let capacity = prior_end + CHUNK as u64 + 1;
    let reopen = || Store::open_large(&dir.0, capacity, 2, PARTS + 1, true).unwrap();
    let mut store = Store::open_large(&dir.0, capacity, 2, PARTS + 1, false).unwrap();
    store.put(prior_key, prior).unwrap();
    store.enable_occupancy().unwrap();
    let failed = Store::prepare_large(key, SIZE as u64, Cursor::new(&data)).unwrap();
    let retry = Store::prepare_large(key, SIZE as u64, Cursor::new(&data)).unwrap();
    let trigger = inject_with_cache_size(&mut store, &dir.0, 0);
    let notices = Arc::new(AtomicUsize::new(0));
    let signal = notices.clone();
    store.on_commit_failure(move || {
        signal.fetch_add(1, SeqCst);
    });

    let (_, syncs) = trigger.io_counts();
    trigger.arm_post_payload_write(&payload, capacity);
    let error = failed(&mut store).unwrap_err();
    assert!(error.to_string().contains("injected redb write"), "{error}");
    assert!(trigger.write_failed());
    assert_eq!(trigger.io_counts().1, syncs);
    assert_eq!(store.indexed_bytes, Some(prior_end), "fault reached commit");
    assert_eq!(
        notices.load(SeqCst),
        1,
        "prepared index fault must request restart"
    );
    assert_eq!(fs::metadata(&payload).unwrap().len(), capacity);
    assert!(store.get(prior_key, prior_end).is_err());
    assert!(store.put(digest(b"x"), b"x").is_err());
    assert_eq!(notices.load(SeqCst), 1);
    assert_eq!(fs::metadata(&payload).unwrap().len(), capacity);
    drop(store);

    let mut store = reopen();
    assert_eq!(fs::metadata(&payload).unwrap().len(), prior_end);
    assert_eq!(charges(&store), (1, prior_end, 1));
    assert_eq!(
        store.get(prior_key, prior_end).unwrap().as_deref(),
        Some(prior.as_slice())
    );
    assert!(!store.contains(key, SIZE as u64).unwrap());
    retry(&mut store).unwrap();
    assert_eq!(charges(&store), (PARTS + 1, capacity, 3));
    drop(store);

    let store = reopen();
    assert_eq!(
        store.get(prior_key, prior_end).unwrap().as_deref(),
        Some(prior.as_slice())
    );
    assert_large(&store, &data);
}
