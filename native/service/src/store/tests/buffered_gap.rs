//! Capacity and commit-order regressions for buffered puts on sparse large owners.

use crate::store::{
    LargeRetirement, OBJECT_LIMIT, STORE_SEGMENT_FILE, Store, cas_dir::Dir, digest, failed_sync,
};
use forge_storage::segment::Location;
use std::{fs, io::Cursor, ops::Range};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const OBJECTS: u64 = 16;
const PARTS: u64 = 256;
const LEFT: [u8; BLOCK] = [21; BLOCK];
const RIGHT: [u8; BLOCK] = [23; BLOCK];

struct Retired {
    dir: Dir,
    member: [u8; 32],
    key: [u8; 32],
    size: u64,
    capacity: u64,
}

impl Retired {
    fn new(victim: &[u8]) -> Self {
        let dir = Dir::new();
        let capacity = (2 * BLOCK + victim.len()) as u64;
        let mut store = Store::open_large(&dir.0, capacity, OBJECTS, PARTS, false).unwrap();
        let member = store.ensure_member_id().unwrap();
        for data in [&LEFT[..], victim, &RIGHT[..]] {
            store.put(digest(data), data).unwrap();
        }
        drop(store);

        let (key, size) = (digest(victim), victim.len() as u64);
        assert_eq!(
            LargeRetirement::inspect(&dir.0, member, capacity, OBJECTS, PARTS, &[(key, size)])
                .unwrap()
                .apply()
                .unwrap(),
            (1, 0),
            "the right neighbor must keep EOF at quota"
        );
        Self {
            dir,
            member,
            key,
            size,
            capacity,
        }
    }

    fn open(&self) -> Store {
        Store::open_large(&self.dir.0, self.capacity, OBJECTS, PARTS, true).unwrap()
    }

    fn gap(&self, consumed: usize) -> Range<u64> {
        (BLOCK + consumed) as u64..BLOCK as u64 + self.size
    }

    fn check_base(&self, store: &Store) {
        assert_eq!(store.member_id().unwrap(), Some(self.member));
        assert_eq!(
            store.inventory_summary().unwrap().committed_end,
            self.capacity
        );
        assert_eq!(
            fs::metadata(self.dir.0.join(STORE_SEGMENT_FILE))
                .unwrap()
                .len(),
            self.capacity
        );
        assert!(!store.contains(self.key, self.size).unwrap());
        check(store, &LEFT);
        check(store, &RIGHT);
    }
}

fn check(store: &Store, data: &[u8]) {
    assert_eq!(
        store
            .get(digest(data), data.len() as u64)
            .unwrap()
            .as_deref(),
        Some(data)
    );
}

fn unique_chunks(size: usize, fill: u8) -> Vec<u8> {
    let mut data = vec![fill; size];
    for (i, chunk) in data.chunks_exact_mut(CHUNK).enumerate() {
        chunk[0] = i as u8;
    }
    assert!(
        forge_storage::split(&data)
            .map(<[u8]>::len)
            .eq(std::iter::repeat_n(CHUNK, size / CHUNK))
    );
    data
}

#[test]
fn buffered_puts_and_batch_reuse_retired_large_gap_at_quota() {
    let disk = Retired::new(&unique_chunks(7 << 20, 11));
    let mut store = disk.open();
    disk.check_base(&store);
    assert_eq!(store.large_gap, Some(disk.gap(0)));
    let reader = store.payload.committed_reader(disk.capacity).unwrap();

    let unique = unique_chunks(5 << 20, 9);
    store
        .put(digest(&unique), &unique)
        .expect("5 MiB buffered put must fit only in the gap");
    assert_eq!(store.large_gap, Some(disk.gap(unique.len())));
    check(&store, &unique);

    let repeated = vec![7; CHUNK];
    assert!(forge_storage::split(&unique).all(|chunk| chunk != repeated));
    let first = [&unique[..CHUNK], &repeated[..], &[31; BLOCK]].concat();
    let second = [&repeated[..], &[32; BLOCK]].concat();
    assert!(
        forge_storage::split(&first)
            .map(<[u8]>::len)
            .eq([CHUNK, CHUNK, BLOCK])
    );
    assert!(
        forge_storage::split(&second)
            .map(<[u8]>::len)
            .eq([CHUNK, BLOCK])
    );
    let batch = [
        (digest(&first), first.as_slice()),
        (digest(&second), second.as_slice()),
    ];
    for outcome in store.put_batch(&batch).unwrap() {
        outcome.expect("both buffered objects must fit in the same gap");
    }
    let mut consumed = unique.len() + CHUNK + 2 * BLOCK;
    assert_eq!(
        store.large_gap,
        Some(disk.gap(consumed)),
        "charge the shared new extent once"
    );
    check(&store, &first);
    check(&store, &second);

    let one = [41];
    store.put(digest(&one), &one).unwrap();
    consumed += BLOCK;
    assert_eq!(
        store.large_gap,
        Some(disk.gap(consumed)),
        "reserve the entire touched block"
    );

    let mut stream = vec![7; OBJECT_LIMIT + BLOCK];
    let max_buffered = &stream[..OBJECT_LIMIT];
    store.put(digest(max_buffered), max_buffered).unwrap();
    assert_eq!(
        store.large_gap,
        Some(disk.gap(consumed)),
        "all extents already exist"
    );

    stream[OBJECT_LIMIT..].fill(55);
    let stream_key = digest(&stream);
    store
        .put_large(stream_key, stream.len() as u64, Cursor::new(&stream))
        .unwrap();
    consumed += BLOCK;
    assert_eq!(store.large_gap, Some(disk.gap(consumed)));

    for (offset, data) in [(0, &LEFT), (disk.capacity - BLOCK as u64, &RIGHT)] {
        assert_eq!(
            reader
                .read(&Location {
                    offset,
                    len: BLOCK as u32,
                    digest: digest(data)
                })
                .unwrap(),
            data.as_slice()
        );
    }
    disk.check_base(&store);
    drop(reader);
    drop(store);

    let store = disk.open();
    disk.check_base(&store);
    assert_eq!(store.large_gap, Some(disk.gap(consumed)));
    let inventory = store.inventory_summary().unwrap();
    assert_eq!(
        (inventory.objects, inventory.chunks, inventory.cas_parts),
        (
            8,
            27,
            2 + 20 + 3 + 2 + 1 + 2 * (OBJECT_LIMIT / CHUNK) as u64 + 1
        )
    );
    for data in [&unique[..], &first, &second, &one, &stream[..OBJECT_LIMIT]] {
        check(&store, data);
    }
    let mut remaining = stream.as_slice();
    let mut read = store
        .large_read(stream_key, stream.len() as u64, 0..stream.len())
        .unwrap()
        .unwrap();
    while let Some(chunk) = read.next_chunk().unwrap() {
        remaining = remaining
            .strip_prefix(chunk.as_slice())
            .expect("exact streamed refill");
    }
    assert!(remaining.is_empty());
}

#[test]
fn buffered_gap_index_sync_error_fences_batch_without_advancing_gap() {
    let disk = Retired::new(&[11; 4 * BLOCK]);
    let mut store = disk.open();
    assert_eq!(store.large_gap, Some(disk.gap(0)));
    let fault = failed_sync::inject(&mut store, &disk.dir.0);
    fault.arm(1, failed_sync::Timing::Before);
    let first = [31; BLOCK];
    let second = [32; BLOCK];
    let batch = [(digest(&first), &first[..]), (digest(&second), &second[..])];
    assert!(
        store.put_batch(&batch).is_err(),
        "index sync failure is a whole-batch error"
    );
    assert!(fault.fired());
    assert_eq!(
        store.large_gap,
        Some(disk.gap(0)),
        "advance only after index commit"
    );
    let raw = fs::read(disk.dir.0.join(STORE_SEGMENT_FILE)).unwrap();
    assert_eq!(raw.len() as u64, disk.capacity);
    assert_eq!(&raw[..BLOCK], &LEFT);
    let mut written: Vec<_> = raw[BLOCK..3 * BLOCK].chunks_exact(BLOCK).collect();
    written.sort_unstable();
    assert_eq!(written, [&first[..], &second[..]]);
    assert_eq!(&raw[raw.len() - BLOCK..], &RIGHT);
    assert!(
        store.put(digest(&[99]), &[99]).is_err(),
        "uncertain owner must refuse writes"
    );
    drop(store);

    // A failed sync leaves the durable outcome uncertain. Strict recovery
    // may see either index cut, but it must never see a partially published batch.
    let mut store = disk.open();
    disk.check_base(&store);
    let first_present = store.contains(batch[0].0, BLOCK as u64).unwrap();
    assert_eq!(
        first_present,
        store.contains(batch[1].0, BLOCK as u64).unwrap()
    );
    if !first_present {
        assert_eq!(store.large_gap, Some(disk.gap(0)));
        for outcome in store.put_batch(&batch).unwrap() {
            outcome.expect("unpublished gap must be reusable after strict reopen");
        }
    }
    assert_eq!(store.large_gap, Some(disk.gap(2 * BLOCK)));
    check(&store, &first);
    check(&store, &second);
    disk.check_base(&store);
}
