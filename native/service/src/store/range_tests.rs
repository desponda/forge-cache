use super::*;
use crate::store::cas_dir::Dir;
use std::{fs::OpenOptions, ops::Range, os::unix::fs::FileExt};

const CHUNK: usize = 256 * 1024;
const TAIL: [u8; 29] = [9; 29];

struct Fixture {
    // Keep the store ahead of the directory so it closes before cleanup.
    store: Store,
    dir: Dir,
    data: Vec<u8>,
    key: Key,
    hashes: [Key; 4],
}

impl Fixture {
    fn open(dir: &Dir) -> Store {
        Store::open(&dir.0, 2 << 20, 8, 16).unwrap()
    }

    fn new() -> Self {
        let a = vec![7; CHUNK];
        let b = vec![8; CHUNK];
        let data = [a.as_slice(), b.as_slice(), a.as_slice(), &TAIL].concat();
        let key = digest(&data);
        let hashes = [digest(&a), digest(&b), digest(&a), digest(&TAIL)];
        let dir = Dir::new();
        let mut store = Self::open(&dir);
        store.put(key, &data).unwrap();
        let fixture = Self {
            store,
            dir,
            data,
            key,
            hashes,
        };
        // Assert the actual persisted boundaries and repeat used by fault injection.
        let tx = fixture.store.db.begin_read().unwrap();
        let objects = tx.open_table(OBJECTS).unwrap();
        let object = objects.get(&key).unwrap().unwrap();
        let (len, keys) = object.value();
        assert_eq!(u64::from(len), fixture.size());
        assert_eq!(keys, hashes.as_flattened());
        let chunks = tx.open_table(CHUNKS).unwrap();
        for (key, expected) in hashes.iter().zip([CHUNK, CHUNK, CHUNK, TAIL.len()]) {
            assert_eq!(
                chunks.get(key).unwrap().unwrap().value().1 as usize,
                expected
            );
        }
        fixture
    }

    fn size(&self) -> u64 {
        self.data.len() as u64
    }

    fn assert_bytes(&self, range: Range<usize>) {
        let expected = &self.data[range.clone()];
        let actual = self
            .store
            .get_range(self.key, self.size(), range.clone())
            .unwrap();
        assert!(
            actual.as_deref() == Some(expected),
            "wrong bytes for {range:?}"
        );
    }

    fn assert_corrupt(&self, store: &Store, range: Range<usize>) {
        let error = store.get_range(self.key, self.size(), range).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
    }

    fn overwrite_byte(&self, part: usize, offset: u64, byte: u8) {
        let tx = self.store.db.begin_read().unwrap();
        let chunks = tx.open_table(CHUNKS).unwrap();
        let (start, len) = chunks.get(&self.hashes[part]).unwrap().unwrap().value();
        assert!(offset < u64::from(len));
        OpenOptions::new()
            .write(true)
            .open(self.dir.0.join("payload.v1.seg"))
            .unwrap()
            .write_all_at(&[byte], start + offset)
            .unwrap();
    }
}

#[test]
fn range_bytes_match_original_input_across_repeated_and_short_chunks() {
    let fixture = Fixture::new();
    let end = fixture.data.len();
    for range in [
        0..0,
        4..17,
        CHUNK..CHUNK,
        CHUNK..CHUNK + 1,
        CHUNK - 5..CHUNK + 7,
        2 * CHUNK - 7..2 * CHUNK + 5,
        2 * CHUNK + 4..2 * CHUNK + 17,
        3 * CHUNK - 3..3 * CHUNK + 3,
        end - 1..end,
        end..end,
        0..end,
    ] {
        fixture.assert_bytes(range);
    }
}

#[test]
fn single_chunk_empty_wrong_size_and_missing_are_distinct() {
    let dir = Dir::new();
    let mut store = Fixture::open(&dir);
    let data = b"0123456789";
    let key = digest(data);
    store.put(key, data).unwrap();

    assert_eq!(
        store
            .get_range(key, data.len() as u64, 2..7)
            .unwrap()
            .as_deref(),
        Some(&data[2..7]),
    );
    assert_eq!(
        store.get_range(digest(&[]), 0, 0..0).unwrap(),
        Some(Vec::new()),
    );
    assert_eq!(store.get_range(key, 0, 0..0).unwrap(), None);
    for (key, size) in [(key, 9), (digest(b"absent"), 6)] {
        assert_eq!(store.get_range(key, size, 1..4).unwrap(), None);
        assert_eq!(store.get_range(key, size, 0..0).unwrap(), None);
    }
}

#[test]
fn a_warm_range_rehashes_the_whole_touched_chunk() {
    let fixture = Fixture::new();
    let range = 2 * CHUNK + 113..2 * CHUNK + 126;
    fixture.assert_bytes(range.clone());
    // Damage an earlier byte in the shared physical extent, outside the slice.
    fixture.overwrite_byte(0, 17, b'x');
    fixture.assert_corrupt(&fixture.store, range);
}

#[test]
fn warm_skips_unrelated_payload_but_reopen_requires_whole_object_proof() {
    let mut fixture = Fixture::new();
    let prefix = 3..11;
    fixture.assert_bytes(prefix.clone());
    fixture.overwrite_byte(3, 2, b'x');
    fixture.assert_bytes(prefix.clone());
    fixture.assert_corrupt(&fixture.store, 3 * CHUNK..3 * CHUNK + 1);

    // Reopen drops the cached proof without repairing the damaged payload.
    drop(fixture.store);
    fixture.store = Fixture::open(&fixture.dir);
    fixture.assert_corrupt(&fixture.store, prefix.clone());
    fixture.assert_corrupt(&fixture.store, prefix.clone());
    fixture.overwrite_byte(3, 2, TAIL[2]);
    fixture.assert_bytes(prefix);
}

#[test]
fn warm_proof_rejects_changed_lengths_with_unchanged_object_size() {
    let mut fixture = Fixture::new();
    // Put another object after the tail so both forged extents still fit.
    fixture.store.put(digest(b"guard"), b"guard").unwrap();
    let prefix = 3..11;
    fixture.assert_bytes(prefix.clone());

    let tx = fixture.store.db.begin_write().unwrap();
    {
        let mut chunks = tx.open_table(CHUNKS).unwrap();
        let second = &fixture.hashes[1];
        let tail = &fixture.hashes[3];
        let (second_start, second_len) = chunks.get(second).unwrap().unwrap().value();
        let (tail_start, tail_len) = chunks.get(tail).unwrap().unwrap().value();
        assert!(tail_start + u64::from(tail_len) < fixture.store.payload.len());
        chunks
            .insert(second, (second_start, second_len - 1))
            .unwrap();
        chunks.insert(tail, (tail_start, tail_len + 1)).unwrap();
    }
    tx.commit().unwrap();

    // The requested chunk and total size still match. The proof must bind the
    // individual logical lengths before returning even this unaffected range.
    fixture.assert_corrupt(&fixture.store, prefix);
}

#[test]
fn cold_range_rejects_valid_chunks_in_the_wrong_order() {
    let fixture = Fixture::new();
    let mut hashes = fixture.hashes;
    hashes.swap(1, 2);
    let tx = fixture.store.db.begin_write().unwrap();
    {
        let mut objects = tx.open_table(OBJECTS).unwrap();
        objects
            .insert(&fixture.key, (fixture.size() as u32, hashes.as_flattened()))
            .unwrap();
    }
    tx.commit().unwrap();

    // The first requested bytes and every chunk digest still match. Only the
    // whole-object digest establishes which order belongs to this key.
    fixture.assert_corrupt(&fixture.store, 3..11);
}
