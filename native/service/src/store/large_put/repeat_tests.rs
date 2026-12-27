use crate::store::{
    CHUNKS, Key, LargeRepeat, OBJECT_LIMIT, OBJECTS, STORE_SEGMENT_FILE, Store, USAGE,
    cas_dir::Dir, digest, failed_sync::inject,
};
use forge_storage::split;
use redb::ReadableTableMetadata;
use std::{
    fs::{self, OpenOptions},
    io::{self, Cursor, ErrorKind},
    os::unix::fs::FileExt,
};

const CUT: usize = 17_840;
const FRAME: usize = 47 << 10;
const TAIL: &[u8] = b"a distinct final chunk";

// A fixed CDC vector with an interior cut and many references to one
// physical chunk. The independent whole-buffer splitter checks the layout.
fn input() -> Vec<u8> {
    let mut seed = 0x1234_5678_u32;
    let part: Vec<_> = (0..CUT)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed.to_le_bytes()[0]
        })
        .collect();
    let mut bytes = part.repeat(OBJECT_LIMIT.div_ceil(CUT));
    bytes.extend_from_slice(TAIL);
    let mut parts = split(&bytes);
    assert_eq!(parts.next(), Some(part.as_slice()));
    assert_eq!(parts.last(), Some(TAIL));
    bytes
}

fn repeat(
    key: Key,
    bytes: &[u8],
) -> io::Result<impl FnOnce(&mut Store) -> io::Result<()> + Send + 'static> {
    let mut repeat = LargeRepeat::new(key, bytes.len() as u64)?;
    for frame in bytes.chunks(FRAME) {
        repeat.push(frame)?;
    }
    repeat.prepare()
}

fn open(dir: &Dir, existing: bool) -> Store {
    Store::open_large(&dir.0, (CUT + TAIL.len() + 4) as u64, 4, 2048, existing).unwrap()
}

fn seed(store: &mut Store, bytes: &[u8]) -> Key {
    let key = digest(bytes);
    store
        .put_large(key, bytes.len() as u64, Cursor::new(bytes))
        .unwrap();
    key
}

fn charges(store: &Store) -> (u64, u64, (u64, u64)) {
    let tx = store.db.begin_read().unwrap();
    let objects = tx.open_table(OBJECTS).unwrap();
    let chunks = tx.open_table(CHUNKS).unwrap();
    let usage = tx.open_table(USAGE).unwrap();
    (
        objects.len().unwrap(),
        chunks.len().unwrap(),
        usage.get(0).unwrap().unwrap().value(),
    )
}

fn assert_exact(store: &Store, key: Key, bytes: &[u8]) {
    let mut stream = store
        .large_read(key, bytes.len() as u64, 0..bytes.len())
        .unwrap()
        .unwrap();
    let mut offset = 0;
    while let Some(chunk) = stream.next_chunk().unwrap() {
        assert!(bytes[offset..].starts_with(&chunk), "offset {offset}");
        offset += chunk.len();
    }
    assert_eq!(offset, bytes.len());
}

#[test]
fn exact_repeat_does_not_write_and_requires_a_clean_tail() {
    let bytes = input();
    let dir = Dir::new();
    let path = dir.0.join(STORE_SEGMENT_FILE);
    let mut store = open(&dir, false);
    let key = seed(&mut store, &bytes);
    let end = (CUT + TAIL.len()) as u64;
    let expected = (1, 2, (split(&bytes).count() as u64, end));
    assert_eq!(charges(&store), expected);

    let index = inject(&mut store, &dir.0);
    let traffic = index.io_counts();
    repeat(key, &bytes).unwrap()(&mut store).unwrap();
    assert_eq!(index.io_counts(), traffic, "repeat wrote or synced redb");
    assert_eq!(charges(&store), expected);
    assert_eq!(fs::metadata(&path).unwrap().len(), end);

    // Stage a legitimate unpublished tail after preparation, before the
    // operation acquires the Store. A valid existing manifest still refuses.
    let prepared = repeat(key, &bytes).unwrap();
    store.payload.append(b"tail").unwrap();
    let error = prepared(&mut store).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(error.to_string().contains("reopen"));
    assert_eq!(charges(&store), expected);
    assert_eq!(fs::metadata(&path).unwrap().len(), end + 4);
    drop(store);

    let mut reopened = open(&dir, true);
    assert_eq!(fs::metadata(&path).unwrap().len(), end);
    repeat(key, &bytes).unwrap()(&mut reopened).unwrap();
    assert_eq!(charges(&reopened), expected);
    assert_exact(&reopened, key, &bytes);
}

#[test]
fn prepared_repeat_rechecks_a_damaged_resident_chunk() {
    let bytes = input();
    let dir = Dir::new();
    let mut store = open(&dir, false);
    let key = seed(&mut store, &bytes);
    assert_exact(&store, key, &bytes);
    let prepared = repeat(key, &bytes).unwrap();
    let before = charges(&store);
    let path = dir.0.join(STORE_SEGMENT_FILE);
    let segment = OpenOptions::new().write(true).open(&path).unwrap();
    // The last unique chunk follows the first repeated extent.
    segment.write_all_at(b"!", CUT as u64).unwrap();

    assert!(store.contains(key, bytes.len() as u64).unwrap());
    assert_eq!(
        prepared(&mut store).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(charges(&store), before);
    let (_, _, (_, end)) = before;
    assert_eq!(fs::metadata(&path).unwrap().len(), end);
}

#[test]
fn prepared_repeat_cannot_create_a_manifest_from_reusable_chunks() {
    let bytes = input();
    let source_dir = Dir::new();
    let mut source = open(&source_dir, false);
    let key = seed(&mut source, &bytes);
    assert!(source.contains(key, bytes.len() as u64).unwrap());
    let prepared = repeat(key, &bytes).unwrap();

    let dest_dir = Dir::new();
    let mut dest = open(&dest_dir, false);
    let first = &bytes[..CUT];
    for part in [first, TAIL] {
        dest.put(digest(part), part).unwrap();
    }
    let end = (CUT + TAIL.len()) as u64;
    let expected = (2, 2, (2, end));
    assert_eq!(charges(&dest), expected);
    assert!(prepared(&mut dest).is_err());
    assert!(!dest.contains(key, bytes.len() as u64).unwrap());
    assert_eq!(charges(&dest), expected);
    assert_eq!(
        fs::metadata(dest_dir.0.join(STORE_SEGMENT_FILE))
            .unwrap()
            .len(),
        end
    );
}

#[test]
fn repeat_rejects_wrong_bytes_before_admission() {
    let mut bytes = input();
    let key = digest(&bytes);
    // Flip a byte in the middle while preserving the size and final chunk.
    bytes[OBJECT_LIMIT / 2] ^= 1;
    let error = repeat(key, &bytes)
        .err()
        .expect("wrong bytes yielded a store operation");
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
}
