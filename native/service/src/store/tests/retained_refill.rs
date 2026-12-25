//! Fail the refill commit after a real retaining-owner replacement.
use super::*;
use failed_sync::{Timing, inject};

const CHUNK: usize = 256 << 10;
const SEGMENT: &str = "payload.v1.seg";
const ACTION: &[u8] = b"retained action";

fn decode(bytes: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let (keys, rest) = bytes.as_chunks::<32>();
    if !rest.is_empty() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(keys.iter().map(|&key| (key, CHUNK as u64)).collect())
}

fn blob(chunks: &[&[u8]]) -> Vec<u8> {
    chunks.concat()
}

fn publish(retained: &mut RetainingStore, bytes: &[u8]) {
    assert_eq!(
        retained.put(digest(bytes), bytes).unwrap().placement,
        Placement::Stored
    );
}

fn read(store: &Store, bytes: &[u8], present: bool) {
    let actual = store.get(digest(bytes), bytes.len() as u64).unwrap();
    assert_eq!(actual.is_some(), present);
    assert!(actual.is_none_or(|actual| actual == bytes));
}

struct Fixture {
    dir: Dir,
    cap: u64,
    action: Vec<u8>,
}

impl Fixture {
    fn new(chunks: usize, closure: &[&[u8]]) -> Self {
        let action: Vec<_> = closure.iter().flat_map(|bytes| digest(bytes)).collect();
        Self {
            dir: Dir::new(),
            cap: (chunks * CHUNK + action.len()) as u64,
            action,
        }
    }

    fn open(&self) -> Store {
        Store::open(&self.dir.0, self.cap, 12, 24).unwrap()
    }

    fn track(&self, store: Store) -> RetainingStore {
        store.into_retaining(decode, RetentionPolicy::Fifo).unwrap()
    }

    fn payload(&self) -> Vec<u8> {
        std::fs::read(self.dir.0.join(SEGMENT)).unwrap()
    }

    fn install_action(&self, retained: &mut RetainingStore) {
        retained
            .put_action(digest(ACTION), ACTION.len() as u64, &self.action)
            .unwrap();
    }

    fn check_closure(&self, store: &Store) {
        assert_eq!(
            store
                .get_action(digest(ACTION), ACTION.len() as u64)
                .unwrap()
                .as_deref(),
            Some(self.action.as_slice())
        );
        for (key, size) in decode(&self.action).unwrap() {
            let bytes = store.get(key, size).unwrap().unwrap();
            assert_eq!((digest(&bytes), bytes.len() as u64), (key, size));
            if store.owners.is_some() {
                let ownership = store.ownership(key).unwrap().unwrap();
                assert_eq!(ownership.dependent_actions, Some(1));
            }
        }
    }

    fn check_accounting(&self, store: &Store, objects: u64, parts: u64, chunks: u64, end: usize) {
        let audit = store.audit(None).unwrap();
        let summary = store.inventory_summary().unwrap();
        assert_eq!((summary.objects, summary.chunks), (objects, chunks));
        assert_eq!(
            (audit.parts, audit.indexed_bytes, audit.end),
            (parts, chunks * CHUNK as u64, (end * CHUNK) as u64)
        );
        assert_eq!(
            (audit.actions, audit.action_bytes),
            (1, self.action.len() as u64)
        );
        self.check_closure(store);
    }
}

fn interrupt_refill(
    retained: &mut RetainingStore,
    fault: &failed_sync::Trigger,
    timing: Timing,
    replacement: &[u8],
) {
    let (_, syncs) = fault.io_counts();
    // A tracked eviction syncs both phases. Fail the next sync, when the
    // replacement payload has been written but its new manifest is uncertain.
    fault.arm(3, timing);
    let batch = [(digest(replacement), replacement)];
    assert!(retained.put_batch(&batch).is_err(), "refill acknowledged");
    assert!(fault.fired());
    assert_eq!(fault.io_counts().1 - syncs, 3);
    assert!(retained.requires_reopen());
    assert!(retained.store().inventory().is_err());
    assert!(retained.put_batch(&batch).is_err());
}

fn recovered(store: &Store, bytes: &[u8], timing: Option<Timing>) -> bool {
    let present = store.contains(digest(bytes), bytes.len() as u64).unwrap();
    match timing {
        None => assert!(!present, "unpublished payload became indexed"),
        Some(Timing::After) => assert!(present, "a lost acknowledgement erased a synced refill"),
        Some(Timing::Before) => {}
    }
    read(store, bytes, present);
    present
}

#[test]
fn interrupted_retained_tail_refill_resolves_repeated_and_reused_chunks() {
    for timing in [Some(Timing::Before), Some(Timing::After), None] {
        let [shared, reused, removed, fresh] = [7, 8, 9, 10].map(|byte| vec![byte; CHUNK]);
        let old = blob(&[&shared, &reused, &reused, &removed]);
        let replacement = blob(&[&shared, &fresh, &reused, &fresh]);
        let fixture = Fixture::new(3, &[&shared, &shared]);
        let mut store = fixture.open();
        let fault = inject(&mut store, &fixture.dir.0);
        let mut retained = fixture.track(store);
        publish(&mut retained, &shared);
        publish(&mut retained, &old);
        fixture.install_action(&mut retained);
        assert!(fixture.payload() == blob(&[&shared, &reused, &removed]));
        fixture.check_accounting(retained.store(), 2, 5, 3, 3);

        if let Some(timing) = timing {
            interrupt_refill(&mut retained, &fault, timing, &replacement);
            drop(retained);
        } else {
            // Model loss after the payload sync and before any refill index
            // write. Failed redb syncs may still leave the new index visible.
            drop(retained);
            let mut store = fixture.open();
            store.enable_ownership_with_actions(decode).unwrap();
            assert_eq!(
                store.evict_tail(digest(&old), (2 * CHUNK) as u64).unwrap(),
                Some((2 * CHUNK) as u64)
            );
            assert_eq!(
                store.payload.append_slices(&[&fresh, &reused]).unwrap(),
                CHUNK as u64
            );
        }

        // Reusing an input chunk that lost its final old reference must
        // reinsert it at the new offset, never consult its retired location.
        assert!(fixture.payload() == blob(&[&shared, &fresh, &reused]));
        let mut store = fixture.open();
        read(&store, &old, false);
        read(&store, &shared, true);
        let present = recovered(&store, &replacement, timing);
        let units = u64::from(present);
        fixture.check_accounting(
            &store,
            1 + units,
            1 + 4 * units,
            1 + 2 * units,
            1 + 2 * usize::from(present),
        );
        assert_eq!(
            store.trim().unwrap(),
            if present { 0 } else { (2 * CHUNK) as u64 }
        );
        let mut retained = fixture.track(store);
        retained
            .put_batch(&[(digest(&replacement), &replacement)])
            .unwrap()
            .remove(0)
            .unwrap();
        drop(retained);

        let retained = fixture.track(fixture.open());
        read(retained.store(), &old, false);
        read(retained.store(), &shared, true);
        read(retained.store(), &replacement, true);
        fixture.check_accounting(retained.store(), 2, 5, 3, 3);
        assert!(fixture.payload() == blob(&[&shared, &fresh, &reused]));
    }
}

#[test]
fn interrupted_joined_gap_refill_resolves_without_trusting_the_old_cursor() {
    for timing in [Some(Timing::Before), Some(Timing::After), None] {
        let [shared, x, y, reused, removed, guard, first, fresh, extra] =
            [7, 8, 9, 10, 11, 12, 13, 14, 15].map(|byte| vec![byte; CHUNK]);
        let old_gap = blob(&[&shared, &x, &x, &y]);
        let neighbor = blob(&[&shared, &reused, &reused, &removed]);
        let replacement = blob(&[&shared, &fresh, &reused, &extra, &fresh]);
        let fixture = Fixture::new(6, &[&shared, &guard, &shared]);
        let mut store = fixture.open();
        let fault = inject(&mut store, &fixture.dir.0);
        let mut retained = fixture.track(store);
        for data in [&shared, &old_gap, &neighbor, &guard] {
            publish(&mut retained, data);
        }
        fixture.install_action(&mut retained);
        assert_eq!(
            retained.put(digest(&first), &first).unwrap().placement,
            Placement::Gap(digest(&old_gap))
        );
        assert!(fixture.payload() == blob(&[&shared, &first, &y, &reused, &removed, &guard]));
        // One cached gap block and two adjacent victim blocks are needed.
        // Neither by itself can hold both fresh chunks and the dropped reuse.
        fixture.check_accounting(retained.store(), 4, 7, 5, 6);

        if let Some(timing) = timing {
            interrupt_refill(&mut retained, &fault, timing, &replacement);
            drop(retained);
        } else {
            drop(retained);
            let mut store = fixture.open();
            store.enable_ownership_with_actions(decode).unwrap();
            assert_eq!(
                store
                    .evict_for_gap(digest(&neighbor), (2 * CHUNK) as u64)
                    .unwrap(),
                Some((2 * CHUNK) as u64)
            );
            // The earlier retired run and this adjacent release leave the
            // three-block hole. Model its synced bytes without publishing.
            fixture.check_accounting(&store, 3, 3, 3, 6);
            assert_eq!(
                store.audit(None).unwrap().gap,
                Some(((2 * CHUNK) as u64, (5 * CHUNK) as u64))
            );
            let chunks = [&fresh[..], &reused, &extra].map(|bytes| (digest(bytes), bytes));
            store
                .payload
                .write_verified_gap_group((2 * CHUNK) as u64, &chunks)
                .unwrap();
        }

        let joined = blob(&[&shared, &first, &fresh, &reused, &extra, &guard]);
        assert!(fixture.payload() == joined);
        let mut retained = fixture.track(fixture.open());
        let store = retained.store();
        let present = recovered(store, &replacement, timing);
        for data in [&old_gap, &neighbor] {
            read(store, data, false);
        }
        for data in [&shared, &first, &guard] {
            read(store, data, true);
        }
        let units = u64::from(present);
        fixture.check_accounting(store, 3 + units, 3 + 5 * units, 3 + 3 * units, 6);
        // Reopening reconstructs a reservation from authoritative live
        // extents. Orphan bytes in that reservation do not prove a hit.
        assert_eq!(
            store.owners.as_ref().unwrap().gap,
            (!present).then_some(((2 * CHUNK) as u64, (5 * CHUNK) as u64))
        );
        publish(&mut retained, &replacement);
        drop(retained);

        let retained = fixture.track(fixture.open());
        for data in [&old_gap, &neighbor] {
            read(retained.store(), data, false);
        }
        for data in [&shared, &first, &guard, &replacement] {
            read(retained.store(), data, true);
        }
        fixture.check_accounting(retained.store(), 4, 8, 6, 6);
        assert!(fixture.payload() == joined);
    }
}
