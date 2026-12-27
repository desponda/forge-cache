use crate::store::{
    LargeRetirement, STORE_SEGMENT_FILE, Store,
    cas_dir::Dir,
    digest,
    failed_sync::{Timing, inject},
};
use forge_storage::segment::Location;
use std::{
    fs,
    io::ErrorKind,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const MIB: usize = 1 << 20;
const OBJECTS: u64 = 8;
const PARTS: u64 = 128;
const LEFT: &[u8] = &[1; 17];
const RIGHT: &[u8] = &[2; 31];

struct Sparse {
    dir: Dir,
    capacity: u64,
    pin: [u8; 32],
    retired: ([u8; 32], u64),
    original: Vec<u8>,
}

impl Sparse {
    fn new(victim: &[u8]) -> Self {
        let dir = Dir::new();
        let original = [LEFT, victim, RIGHT].concat();
        let capacity = original.len() as u64;
        let mut store = Store::open_large(&dir.0, capacity, OBJECTS, PARTS, false).unwrap();
        let pin = store.ensure_member_id().unwrap();
        for data in [LEFT, victim, RIGHT] {
            store.put(digest(data), data).unwrap();
        }
        drop(store);
        let retired = (digest(victim), victim.len() as u64);
        assert_eq!(
            LargeRetirement::inspect(&dir.0, pin, capacity, OBJECTS, PARTS, &[retired])
                .unwrap()
                .apply()
                .unwrap(),
            (1, 0)
        );
        let fixture = Self {
            dir,
            capacity,
            pin,
            retired,
            original,
        };
        fixture.check_segment(&fixture.original);
        fixture
    }

    fn reopen(&self) -> Store {
        let store = Store::open_large(&self.dir.0, self.capacity, OBJECTS, PARTS, true).unwrap();
        assert_eq!(store.member_id().unwrap(), Some(self.pin));
        assert!(!store.contains(self.retired.0, self.retired.1).unwrap());
        assert_exact(&store, LEFT);
        assert_exact(&store, RIGHT);
        store
    }

    fn segment(&self) -> PathBuf {
        self.dir.0.join(STORE_SEGMENT_FILE)
    }

    fn check_segment(&self, expected: &[u8]) {
        assert!(
            fs::read(self.segment()).unwrap() == expected,
            "segment bytes changed outside the expected write ranges"
        );
    }

    fn check_usage(&self, store: &Store, objects: u64, parts: u64) {
        let usage = store.inventory_summary().unwrap();
        assert_eq!(
            (usage.objects, usage.chunks, usage.cas_parts),
            (objects, parts, parts)
        );
        assert_eq!((usage.committed_end, usage.tail_bytes), (self.capacity, 0));
        assert_eq!(usage.bytes_quota.limit, self.capacity);
        assert_eq!(usage.bytes_quota.used, self.capacity);
        assert_eq!(usage.bytes_quota.remaining, 0);
        assert_eq!(usage.objects_quota.used, objects);
        assert_eq!(usage.parts_quota.used, parts);
    }
}

fn assert_exact(store: &Store, bytes: &[u8]) {
    let actual = store.get(digest(bytes), bytes.len() as u64).unwrap();
    assert!(
        actual.as_deref() == Some(bytes),
        "indexed object bytes differ"
    );
}

#[test]
fn buffered_gap_reuse_keeps_a_committed_reader_and_respects_aligned_room() {
    let mut victim: Vec<u8> = (7..11)
        .flat_map(|tag| std::iter::repeat_n(tag, CHUNK))
        .collect();
    victim.extend(std::iter::repeat_n(17, 4 * BLOCK));
    let fixture = Sparse::new(&victim);
    let mut store = fixture.reopen();
    fixture.check_usage(&store, 2, 2);

    let reader = store.payload.committed_reader(fixture.capacity).unwrap();
    let existing = [(0, LEFT), ((LEFT.len() + victim.len()) as u64, RIGHT)];
    let check_reader = || {
        for (offset, bytes) in existing {
            let location = Location {
                offset,
                len: bytes.len() as u32,
                digest: digest(bytes),
            };
            assert_eq!(reader.read(&location).unwrap(), bytes);
        }
    };
    check_reader();

    let mut first: Vec<u8> = (31..35)
        .flat_map(|tag| std::iter::repeat_n(tag, CHUNK))
        .collect();
    first.push(35);
    assert_eq!(forge_storage::split(&first).count(), 5);
    store.put(digest(&first), &first).unwrap();
    let mut expected = fixture.original.clone();
    expected[BLOCK..BLOCK + first.len()].copy_from_slice(&first);
    fixture.check_segment(&expected);
    check_reader();

    // Rounding the first write up leaves exactly two whole blocks.
    // The oversized item must preserve both blocks for its fitting neighbor.
    let next = vec![36; 2 * BLOCK];
    let oversized = vec![37; next.len() + 1];
    let results = store
        .put_batch(&[(digest(&oversized), &oversized), (digest(&next), &next)])
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(
        results[0].as_ref().unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert!(results[1].is_ok(), "{:?}", results[1]);
    let start = MIB + 2 * BLOCK;
    expected[start..start + next.len()].copy_from_slice(&next);
    fixture.check_segment(&expected);
    assert!(
        !store
            .contains(digest(&oversized), oversized.len() as u64)
            .unwrap()
    );

    let extra = [38];
    assert_eq!(
        store.put(digest(&extra), &extra).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    fixture.check_segment(&expected);
    check_reader();
    fixture.check_usage(&store, 4, 8);
    drop(reader);
    drop(store);

    let store = fixture.reopen();
    assert_exact(&store, &first);
    assert_exact(&store, &next);
    assert!(!store.contains(digest(&extra), extra.len() as u64).unwrap());
    fixture.check_usage(&store, 4, 8);
    fixture.check_segment(&expected);
}

#[test]
fn buffered_gap_index_failure_fences_until_strict_reopen() {
    for lose_sync_reply in [false, true] {
        let fixture = Sparse::new(&[7; 4 * BLOCK]);
        let mut store = fixture.reopen();
        let candidate = vec![31; 2 * BLOCK + 1];
        let key = digest(&candidate);
        let fault = inject(&mut store, &fixture.dir.0);
        let failures = Arc::new(AtomicUsize::new(0));
        let signal = Arc::clone(&failures);
        store.on_commit_failure(move || {
            signal.fetch_add(1, Ordering::Relaxed);
        });
        let message = if lose_sync_reply {
            fault.arm(1, Timing::After);
            "injected redb sync failure"
        } else {
            // The gap write leaves EOF unchanged. The exact segment check
            // below independently proves the payload was written first.
            fault.arm_post_payload_write(&fixture.segment(), fixture.capacity);
            "injected redb write after payload sync"
        };
        let error = store.put(key, &candidate).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        assert!(if lose_sync_reply {
            fault.fired()
        } else {
            fault.write_failed()
        });
        let mut expected = fixture.original.clone();
        expected[BLOCK..BLOCK + candidate.len()].copy_from_slice(&candidate);
        fixture.check_segment(&expected);
        assert!(store.get(digest(LEFT), LEFT.len() as u64).is_err());
        assert!(store.put(digest(&[39]), &[39]).is_err());
        assert_eq!(failures.load(Ordering::Relaxed), 1);
        fixture.check_segment(&expected);
        drop(store);

        let mut store = fixture.reopen();
        let retry = if lose_sync_reply {
            fixture.check_usage(&store, 3, 3);
            assert_exact(&store, &candidate);
            candidate
        } else {
            fixture.check_usage(&store, 2, 2);
            assert!(!store.contains(key, candidate.len() as u64).unwrap());
            // Reuse the unpublished blocks for a different object.
            vec![32; candidate.len()]
        };
        store.put(digest(&retry), &retry).unwrap();
        expected[BLOCK..BLOCK + retry.len()].copy_from_slice(&retry);
        fixture.check_segment(&expected);
        drop(store);

        let store = fixture.reopen();
        assert_exact(&store, &retry);
        assert_eq!(
            store.contains(key, retry.len() as u64).unwrap(),
            lose_sync_reply
        );
        fixture.check_usage(&store, 3, 3);
    }
}
