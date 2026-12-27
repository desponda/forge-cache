//! Verify the segment lease and immutable extents across large-owner reuse.
use crate::store::{
    LargeRead, LargeRetirement, OBJECT_LIMIT, STORE_SEGMENT_FILE, Store, cas_dir::Dir, digest,
};
use std::{
    fs::{self, OpenOptions, TryLockError},
    io::Cursor,
    path::Path,
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const SIZE: usize = OBJECT_LIMIT + BLOCK;
const CAPACITY: u64 = (2 * CHUNK + 2 * BLOCK) as u64;
const OBJECTS: u64 = 8;
const PARTS: u64 = 256;

fn open(dir: &Path, existing: bool) -> Store {
    Store::open_large(dir, CAPACITY, OBJECTS, PARTS, existing).unwrap()
}

fn boundary(store: &Store, key: [u8; 32]) -> LargeRead {
    store
        .large_read(key, SIZE as u64, OBJECT_LIMIT - BLOCK..SIZE)
        .unwrap()
        .expect("whole object must authenticate before exposing the boundary")
}

fn verify_boundary(mut reader: LargeRead, repeated: u8, tail: u8) {
    // The range crosses the last repeated extent into the unique tail.
    assert_eq!(reader.next_chunk().unwrap().unwrap(), [repeated; BLOCK]);
    assert_eq!(reader.next_chunk().unwrap().unwrap(), [tail; BLOCK]);
    assert!(reader.next_chunk().unwrap().is_none());
}

#[test]
fn sparse_stream_pins_retirement_and_survives_disjoint_gap_reuse() {
    let dir = Dir::new();
    let mut store = open(&dir.0, false);
    let member = store.ensure_member_id().unwrap();
    let segment = dir.0.join(STORE_SEGMENT_FILE);

    // Force the retained stream's two physical extents to straddle the
    // victim. Its repeated CDC chunk is already present, so only the
    // unique tail is appended during the large upload.
    let shared = vec![7; CHUNK];
    let victim = vec![11; CHUNK + BLOCK];
    let selected = [(digest(&victim), victim.len() as u64)];
    store.put(digest(&shared), &shared).unwrap();
    store.put(selected[0].0, &victim).unwrap();
    let mut upload = vec![7; SIZE];
    upload[OBJECT_LIMIT..].fill(9);
    let retained = digest(&upload);
    store
        .put_large(retained, SIZE as u64, Cursor::new(&upload))
        .unwrap();
    let original = fs::read(&segment).unwrap();
    assert_eq!(original.len() as u64, CAPACITY);
    assert_eq!(&original[..CHUNK], shared.as_slice());
    assert_eq!(&original[CHUNK..2 * CHUNK + BLOCK], victim.as_slice());
    assert_eq!(original[2 * CHUNK + BLOCK..], [9; BLOCK]);

    let inspect = || LargeRetirement::inspect(&dir.0, member, CAPACITY, OBJECTS, PARTS, &selected);
    let reader = boundary(&store, retained);
    drop(store);
    let probe = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&segment)
        .unwrap();
    assert!(matches!(probe.try_lock(), Err(TryLockError::WouldBlock)));
    assert!(
        inspect().is_err(),
        "retirement bypassed a live stream lease"
    );
    assert_eq!(fs::read(&segment).unwrap(), original);
    drop(probe);
    verify_boundary(reader, 7, 9);

    // The same request now succeeds. The last extent is still live and
    // the segment is at its byte cap, so only an interior reuse can fit.
    assert_eq!(inspect().unwrap().apply().unwrap(), (1, 0));
    let mut sparse = open(&dir.0, true);
    assert_eq!(sparse.member_id().unwrap(), Some(member));
    assert!(!sparse.contains(selected[0].0, selected[0].1).unwrap());
    let in_flight = boundary(&sparse, retained);
    // A staged writer can publish this view before changing the store.
    // Resolve a new read from its old index only *after* overwriting the gap.
    let before = sparse.large_snapshot().unwrap();
    upload[..OBJECT_LIMIT].fill(13);
    upload[OBJECT_LIMIT..].fill(17);
    let replacement = digest(&upload);
    sparse
        .put_large(replacement, SIZE as u64, Cursor::new(&upload))
        .unwrap();

    let reused = fs::read(&segment).unwrap();
    assert_eq!(reused.len(), original.len());
    let gap = CHUNK..2 * CHUNK + BLOCK;
    assert_eq!(reused[..gap.start], original[..gap.start]);
    assert_eq!(reused[gap.end..], original[gap.end..]);
    assert_ne!(reused[gap.clone()], original[gap]);
    verify_boundary(in_flight, 7, 9);
    assert_eq!(before.member_id().unwrap(), Some(member));
    assert!(!before.contains(replacement, SIZE as u64).unwrap());
    assert!(!before.contains(selected[0].0, selected[0].1).unwrap());
    assert_eq!(
        before
            .get_range(digest(&shared), CHUNK as u64, 0..CHUNK)
            .unwrap()
            .unwrap(),
        shared
    );
    verify_boundary(
        before
            .large_read_while(retained, SIZE as u64, OBJECT_LIMIT - BLOCK..SIZE, || true)
            .unwrap()
            .unwrap(),
        7,
        9,
    );
    assert!(
        sparse
            .large_snapshot()
            .unwrap()
            .contains(replacement, SIZE as u64)
            .unwrap()
    );
    drop(before);
    drop(sparse);

    let reopened = open(&dir.0, true);
    assert_eq!(reopened.member_id().unwrap(), Some(member));
    assert!(!reopened.contains(selected[0].0, selected[0].1).unwrap());
    verify_boundary(boundary(&reopened, retained), 7, 9);
    verify_boundary(boundary(&reopened, replacement), 13, 17);
}
