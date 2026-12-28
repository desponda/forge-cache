//! Fixed CDC boundaries expose an interior gap plus an append-only remainder.
use super::*;
use crate::store::cas_dir::Dir;
use std::fs;

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const REST: usize = 128 << 10;
const OBJECT: usize = CHUNK + REST;
const PARTS: u64 = 16;
const COMMAND: [u8; 335] = [11; 335];
const GUARD: [u8; 148] = [12; 148];

fn content(tag: u8) -> Vec<u8> {
    let data = vec![tag; OBJECT];
    assert!(split(&data).map(<[u8]>::len).eq([CHUNK, REST]));
    data
}

fn retain(store: Store) -> RetainingStore {
    store
        .into_retaining(|_| panic!("CAS-only test"), RetentionPolicy::Fifo)
        .unwrap()
}

fn committed(store: &Store, data: &[u8]) {
    assert!(
        store
            .get(digest(data), data.len() as u64)
            .unwrap()
            .as_deref()
            == Some(data),
        "expected exact committed bytes for {}-byte object",
        data.len()
    );
}

fn absent(store: &Store, data: &[u8]) {
    assert!(
        store
            .get(digest(data), data.len() as u64)
            .unwrap()
            .is_none()
    );
}

fn check_usage(store: &Store, pin: Key, objects: u64, parts: u64, end: usize, indexed: usize) {
    check_usage_with_chunks(store, pin, objects, parts, parts, end, indexed);
}

fn check_usage_with_chunks(
    store: &Store,
    pin: Key,
    objects: u64,
    chunks: u64,
    parts: u64,
    end: usize,
    indexed: usize,
) {
    assert_eq!(store.member_id().unwrap(), Some(pin));
    let summary = store.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.chunks, summary.cas_parts),
        (objects, chunks, parts)
    );
    assert_eq!(summary.bytes_quota.used, end as u64);
    assert_eq!(summary.objects_quota.used, objects);
    assert_eq!(summary.parts_quota.used, parts);
    assert_eq!(summary.committed_end, end as u64);
    assert_eq!(summary.indexed_bytes, Some(indexed as u64));
    assert_eq!(
        (summary.actions, summary.action_bytes, summary.tail_bytes),
        (0, 0, 0)
    );
    assert!(summary.segment_writable);
    let audit = store.audit(None).unwrap();
    assert_eq!((audit.parts, audit.end), (parts, end as u64));
}

fn location(store: &Store, bytes: &[u8]) -> (usize, usize) {
    let tx = store.index().unwrap().begin_read().unwrap();
    let chunks = tx.open_table(CHUNKS).unwrap();
    let (offset, len) = chunks.get(&digest(bytes)).unwrap().unwrap().value();
    (offset as usize, len as usize)
}

fn check_mixed(store: &Store, segment: &Path, before: &[u8], victim_start: usize, incoming: &[u8]) {
    let lo = victim_start.next_multiple_of(BLOCK);
    let hi = (victim_start + OBJECT) / BLOCK * BLOCK;
    assert_eq!(hi - lo, OBJECT - BLOCK);
    let (reused, len) = location(store, &incoming[..CHUNK]);
    assert_eq!(len, CHUNK);
    assert!(reused.is_multiple_of(BLOCK) && reused >= lo && reused + len <= hi);
    assert_eq!(location(store, &incoming[CHUNK..]), (before.len(), REST));

    let after = fs::read(segment).unwrap();
    assert_eq!(after.len(), before.len() + REST);
    assert_eq!(&after[..lo], &before[..lo], "left partial block changed");
    assert_eq!(
        &after[hi..before.len()],
        &before[hi..],
        "right partial block changed"
    );
    assert_eq!(&after[reused..reused + CHUNK], &incoming[..CHUNK]);
    assert_eq!(&after[before.len()..], &incoming[CHUNK..]);
}

#[test]
fn bounded_admission_merges_sub_block_holes_without_reopen() {
    let dir = Dir::new();
    let open = |strict| Store::open_disposable(&dir.0, 8192, 2, PARTS, strict).unwrap();
    let store = open(false);
    let pin = store.member_id().unwrap().unwrap();
    let mut cache = retain(store);
    // At every step two small objects remain live. No single eviction
    // releases an aligned block, but consecutive holes cover the first one.
    for i in 0..64 {
        let bytes = [i; 127];
        assert_ne!(
            cache.put(digest(&bytes), &bytes).unwrap().placement,
            Placement::Full
        );
    }
    let large = [73; BLOCK];
    assert_ne!(
        cache.put(digest(&large), &large).unwrap().placement,
        Placement::Full
    );
    let check = |store: &Store| {
        committed(store, &[63; 127]);
        committed(store, &large);
        absent(store, &[62; 127]);
        check_usage(store, pin, 2, 2, 8128, BLOCK + 127);
        assert_eq!(location(store, &large), (0, BLOCK));
    };
    check(cache.store());
    drop(cache);
    check(retain(open(true)).store());
}

#[test]
fn two_slots_merge_a_dead_prefix_and_reuse_the_whole_payload() {
    exercise_prefix(false);
}

#[test]
fn a_live_prefix_keeps_the_unaligned_victim_and_append_split() {
    exercise_prefix(true);
}

fn exercise_prefix(live: bool) {
    let dir = Dir::new();
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let old = content(16);
    let incoming = content(23);
    let end = COMMAND.len() + OBJECT + GUARD.len();
    let capacity = end + REST;
    let slots = if live { 3 } else { 2 };
    let indexed = OBJECT + GUARD.len() + if live { COMMAND.len() } else { 0 };
    let open = |strict| Store::open_disposable(&dir.0, capacity as u64, slots, PARTS, strict);
    let store = open(false).expect("create mixed turnover store");
    let pin = store.member_id().unwrap().unwrap();
    let mut cache = retain(store);
    for body in [COMMAND.as_slice(), &old, &GUARD] {
        assert_ne!(
            cache.put(digest(body), body).unwrap().placement,
            Placement::Full
        );
    }
    // At two slots the prefix is already dead. At three slots those
    // same bytes remain live and the first block is off limits.
    let check_prefix = |store: &Store| {
        if live {
            committed(store, &COMMAND);
        } else {
            absent(store, &COMMAND);
        }
    };
    check_prefix(cache.store());
    check_usage(cache.store(), pin, slots, slots + 1, end, indexed);
    let before = fs::read(&segment).unwrap();
    assert!(before == [COMMAND.as_slice(), &old, &GUARD].concat());

    let result = cache.put(digest(&incoming), &incoming).unwrap();
    assert_eq!(result.placement, Placement::Gap(digest(&old)));
    let check = |store: &Store| {
        check_usage(
            store,
            pin,
            slots,
            slots + 1,
            if live { capacity } else { end },
            indexed,
        );
        if live {
            check_mixed(store, &segment, &before, COMMAND.len(), &incoming);
        } else {
            let after = fs::read(&segment).unwrap();
            assert_eq!(location(store, &incoming[..CHUNK]), (0, CHUNK));
            assert_eq!(location(store, &incoming[CHUNK..]), (CHUNK, REST));
            assert_eq!(&after[..OBJECT], incoming.as_slice());
            assert_eq!(&after[OBJECT..], &before[OBJECT..]);
        }
        committed(store, &GUARD);
        committed(store, &incoming);
        absent(store, &old);
        check_prefix(store);
    };
    check(cache.store());
    drop(cache);
    let reopened = open(true).expect("strict reopen after dropping mixed turnover store");
    check(retain(reopened).store());
}

const CAPACITY: usize = 1 << 20;
const WIDE_OBJECTS: u64 = 8;
const LEFT: usize = CAPACITY - OBJECT - GUARD.len() - REST;
const OLD_END: usize = LEFT + OBJECT + GUARD.len();

struct Wide {
    dir: Dir,
    left: Vec<u8>,
    old: Vec<u8>,
    incoming: Vec<u8>,
}

impl Wide {
    fn new() -> Self {
        let left = vec![31; LEFT];
        assert!(split(&left).map(<[u8]>::len).eq([CHUNK, LEFT - CHUNK]));
        Self {
            dir: Dir::new(),
            left,
            old: content(16),
            incoming: content(23),
        }
    }

    fn segment(&self) -> std::path::PathBuf {
        self.dir.0.join(STORE_SEGMENT_FILE)
    }

    fn open(&self, disposable: bool, capacity: usize, strict: bool) -> Store {
        let path = &self.dir.0;
        let capacity = capacity as u64;
        if disposable {
            Store::open_disposable(path, capacity, WIDE_OBJECTS, PARTS, strict)
        } else if strict {
            Store::open_existing(path, capacity, WIDE_OBJECTS, PARTS)
        } else {
            Store::open(path, capacity, WIDE_OBJECTS, PARTS)
        }
        .unwrap()
    }

    fn seed(&self, store: &mut Store) -> Key {
        let pin = store.ensure_member_id().unwrap();
        for body in [self.left.as_slice(), &self.old, &GUARD] {
            store.put(digest(body), body).unwrap();
        }
        pin
    }

    fn submit(&self, cache: &mut RetainingStore) -> io::Result<io::Result<()>> {
        submit_with_guards(cache, &self.incoming, &self.left)
    }

    fn guards(&self, store: &Store) {
        committed(store, &self.left);
        committed(store, &GUARD);
    }
}

#[test]
fn wide_disposable_batch_uses_mixed_space_and_reopens_exactly_at_quota() {
    let fixture = Wide::new();
    let mut store = fixture.open(true, CAPACITY, false);
    let pin = fixture.seed(&mut store);
    let segment = fixture.segment();
    let before = fs::read(&segment).unwrap();
    assert_eq!(before.len(), OLD_END);
    let mut cache = retain(store);
    fixture.submit(&mut cache).unwrap().unwrap();
    let check = |store: &Store| {
        check_usage(store, pin, 3, 5, CAPACITY, OLD_END);
        check_mixed(store, &segment, &before, LEFT, &fixture.incoming);
        fixture.guards(store);
        committed(store, &fixture.incoming);
        absent(store, &fixture.old);
    };
    check(cache.store());
    drop(cache);
    check(retain(fixture.open(true, CAPACITY, true)).store());
}

#[test]
fn insufficient_append_space_or_ordinary_profile_preserves_the_whole_old_cut() {
    for (disposable, capacity) in [(true, CAPACITY - 1), (false, CAPACITY)] {
        let fixture = Wide::new();
        let mut store = fixture.open(disposable, capacity, false);
        let pin = fixture.seed(&mut store);
        let segment = fixture.segment();
        let before = fs::read(&segment).unwrap();
        let mut cache = retain(store);
        let refusal = fixture.submit(&mut cache).unwrap().unwrap_err();
        assert_eq!(refusal.kind(), ErrorKind::StorageFull);
        assert!(!cache.requires_reopen());
        assert!(fs::read(&segment).unwrap() == before);
        drop(cache);

        let cache = retain(fixture.open(disposable, capacity, true));
        check_usage(cache.store(), pin, 3, 5, OLD_END, OLD_END);
        fixture.guards(cache.store());
        committed(cache.store(), &fixture.old);
        absent(cache.store(), &fixture.incoming);
        assert!(fs::read(&segment).unwrap() == before);
    }
}

#[test]
fn uncertain_retirement_commit_stops_before_any_payload_reuse() {
    use super::failed_sync::{Timing, inject};

    for sync in [1, 2] {
        for timing in [Timing::Before, Timing::After] {
            let fixture = Wide::new();
            let mut store = fixture.open(true, CAPACITY, false);
            let pin = fixture.seed(&mut store);
            let segment = fixture.segment();
            let before = fs::read(&segment).unwrap();
            let fault = inject(&mut store, &fixture.dir.0);
            let mut cache = retain(store);
            fault.arm(sync, timing);
            assert!(fixture.submit(&mut cache).is_err());
            assert!(fault.fired() && cache.requires_reopen());
            assert!(fixture.submit(&mut cache).is_err());
            assert!(fs::read(&segment).unwrap() == before);
            drop(cache);

            let mut cache = retain(fixture.open(true, CAPACITY, true));
            let store = cache.store();
            fixture.guards(store);
            absent(store, &fixture.incoming);
            if store
                .get(digest(&fixture.old), OBJECT as u64)
                .unwrap()
                .is_some()
            {
                committed(store, &fixture.old);
                check_usage(store, pin, 3, 5, OLD_END, OLD_END);
            } else {
                check_usage(store, pin, 2, 3, OLD_END, LEFT + GUARD.len());
            }
            assert!(fs::read(&segment).unwrap() == before);
            fixture.submit(&mut cache).unwrap().unwrap();
            fixture.guards(cache.store());
            committed(cache.store(), &fixture.incoming);
            absent(cache.store(), &fixture.old);
        }
    }
}

#[test]
fn mixed_refill_index_failure_after_append_leaves_the_new_manifest_unpublished() {
    let fixture = Wide::new();
    let mut store = fixture.open(true, CAPACITY, false);
    let pin = fixture.seed(&mut store);
    let segment = fixture.segment();
    let before = fs::read(&segment).unwrap();
    let fault = super::failed_sync::inject(&mut store, &fixture.dir.0);
    let mut cache = retain(store);
    fault.arm_post_payload_write(&segment, CAPACITY as u64);
    let failure = fixture.submit(&mut cache).unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("injected redb write after payload sync")
    );
    assert!(fault.write_failed() && cache.requires_reopen());
    drop(cache);

    let physical = fs::read(&segment).unwrap();
    assert_eq!(physical.len(), CAPACITY);
    assert_eq!(&physical[OLD_END..], &fixture.incoming[CHUNK..]);
    let lo = LEFT.next_multiple_of(BLOCK);
    let hi = (LEFT + OBJECT) / BLOCK * BLOCK;
    assert!(
        (lo..=hi - CHUNK)
            .step_by(BLOCK)
            .any(|offset| { physical[offset..offset + CHUNK] == fixture.incoming[..CHUNK] })
    );
    let cache = retain(fixture.open(true, CAPACITY, true));
    check_usage(cache.store(), pin, 2, 3, OLD_END, LEFT + GUARD.len());
    fixture.guards(cache.store());
    absent(cache.store(), &fixture.old);
    absent(cache.store(), &fixture.incoming);
    let recovered = fs::read(&segment).unwrap();
    assert_eq!(recovered.len(), OLD_END);
    assert_eq!(&recovered[..lo], &before[..lo]);
    assert_eq!(&recovered[hi..], &before[hi..]);
}

fn submit_with_guards(
    cache: &mut RetainingStore,
    incoming: &[u8],
    left: &[u8],
) -> io::Result<io::Result<()>> {
    // Same-flush acknowledged duplicates protect both live guards.
    // Only the middle object is eligible for turnover.
    let mut result = cache.put_batch(&[
        (digest(incoming), incoming),
        (digest(left), left),
        (digest(&GUARD), &GUARD),
    ])?;
    assert_eq!(result.len(), 3);
    result.pop().unwrap().unwrap();
    result.pop().unwrap().unwrap();
    Ok(result.pop().unwrap())
}

#[cfg(target_os = "linux")]
#[path = "tests/disposable_append.rs"]
mod short_append;

#[test]
fn mixed_refill_recounts_repeated_and_last_reference_chunks_without_moving_the_shared_neighbor() {
    let dir = Dir::new();
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    const END: usize = 2 * CHUNK + GUARD.len();
    const LIMIT: usize = END + REST;
    let open = |strict| Store::open_disposable(&dir.0, LIMIT as u64, 2, PARTS, strict).unwrap();
    let mut cache = retain(open(false));
    let pin = cache.store().member_id().unwrap().unwrap();
    let exclusive = vec![51; CHUNK];
    let shared = vec![52; CHUNK];
    let novel = vec![53; REST];
    let victim = [exclusive.as_slice(), &shared].concat();
    let survivor = [shared.as_slice(), &GUARD].concat();
    let incoming = [exclusive.as_slice(), &exclusive, &shared, &novel].concat();
    for (body, parts) in [
        (victim.as_slice(), &[CHUNK, CHUNK][..]),
        (&survivor, &[CHUNK, GUARD.len()]),
        (&incoming, &[CHUNK, CHUNK, CHUNK, REST]),
    ] {
        assert!(split(body).map(<[u8]>::len).eq(parts.iter().copied()));
    }
    for body in [&victim, &survivor] {
        assert_eq!(
            cache.put(digest(body), body).unwrap().placement,
            Placement::Stored
        );
    }
    check_usage_with_chunks(cache.store(), pin, 2, 3, 4, END, END);
    check_extent(cache.store(), &exclusive, 0, 1);
    check_extent(cache.store(), &shared, CHUNK, 2);
    check_extent(cache.store(), &GUARD, 2 * CHUNK, 1);
    assert!(fs::read(&segment).unwrap() == [victim.as_slice(), &GUARD].concat());

    // Two full slots force removal despite append room for the novel
    // suffix. The victim owns the only reference to the repeated chunk.
    let placed = cache.put(digest(&incoming), &incoming).unwrap().placement;
    assert_eq!(placed, Placement::Gap(digest(&victim)));
    let check = |store: &Store| {
        check_usage_with_chunks(store, pin, 2, 4, 6, LIMIT, LIMIT);
        committed(store, &survivor);
        committed(store, &incoming);
        absent(store, &victim);
        check_extent(store, &exclusive, 0, 2);
        check_extent(store, &shared, CHUNK, 2);
        check_extent(store, &GUARD, 2 * CHUNK, 1);
        check_extent(store, &novel, END, 1);
        assert!(fs::read(&segment).unwrap() == [victim.as_slice(), &GUARD, &novel].concat());
    };
    check(cache.store());
    drop(cache);
    check(retain(open(true)).store());
}

// Part pressure drops the first manifest. Its bytes stay live in the
// two-part object, which now owns both ends of the physical segment.
fn reclaim_both_ends(together: bool) {
    const LIMIT: usize = CHUNK * 2 + REST;
    let dir = Dir::new();
    let open = |strict| retain(Store::open_disposable(&dir.0, LIMIT as u64, 4, 5, strict).unwrap());
    let mut cache = open(false);
    let pin = cache.store().member_id().unwrap().unwrap();
    let old = content(54);
    let left = &old[..CHUNK];
    let middle = vec![55; CHUNK];
    let repeated = middle.repeat(2);
    let new = content(56);
    assert!(split(&repeated).map(<[u8]>::len).eq([CHUNK, CHUNK]));
    for bytes in [left, &middle, &old] {
        assert_eq!(
            cache.put(digest(bytes), bytes).unwrap().placement,
            Placement::Stored
        );
    }
    cache.put(digest(&repeated), &repeated).unwrap();
    absent(cache.store(), left);
    committed(cache.store(), &repeated);
    check_extent(cache.store(), left, 0, 1);
    check_extent(cache.store(), &middle, CHUNK, 3);
    check_extent(cache.store(), &old[CHUNK..], 2 * CHUNK, 1);
    check_usage_with_chunks(cache.store(), pin, 3, 3, 5, LIMIT, LIMIT);

    let first = if together { &new[..] } else { &new[CHUNK..] };
    // The two same-batch duplicates must survive this admission.
    let replies = cache
        .put_batch(&[
            (digest(first), first),
            (digest(&middle), &middle),
            (digest(&repeated), &repeated),
        ])
        .unwrap();
    assert_eq!(replies.len(), 3);
    for reply in replies {
        reply.unwrap();
    }
    if !together {
        let second = &new[..CHUNK];
        assert_eq!(
            cache.put(digest(second), second).unwrap().placement,
            Placement::Stored
        );
    }
    let verify = |store: &Store| {
        absent(store, &old);
        absent(store, left);
        for bytes in [first, &middle, &repeated] {
            committed(store, bytes);
        }
        if !together {
            committed(store, &new[..CHUNK]);
        }
        check_extent(store, &new[..CHUNK], 0, 1);
        check_extent(store, &middle, CHUNK, 3);
        check_extent(store, &new[CHUNK..], 2 * CHUNK, 1);
        check_usage_with_chunks(store, pin, if together { 3 } else { 4 }, 3, 5, LIMIT, LIMIT);
    };
    verify(cache.store());
    drop(cache);
    verify(open(true).store());
}

#[test]
fn both_ends_refill_one_object_around_a_shared_chunk() {
    reclaim_both_ends(true);
}

#[test]
fn both_ends_keep_the_interior_space_after_a_tail_only_refill() {
    reclaim_both_ends(false);
}

fn check_extent(store: &Store, body: &[u8], start: usize, references: u32) {
    assert_eq!(location(store, body), (start, body.len()));
    let end = (start + body.len()) as u64;
    let extent = store.owners.as_ref().unwrap().refs.get(&end).unwrap();
    assert_eq!(extent.digest, digest(body));
    assert_eq!(extent.len as usize, body.len());
    assert_eq!(extent.count, references);
}
