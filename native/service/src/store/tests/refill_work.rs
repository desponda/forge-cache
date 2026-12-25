//! Count immutable input work through pressure, excluding storage verification.
use super::*;

const BLOCK: usize = 256 * 1024;

fn verify_refill_work(fits: bool, batch: bool) {
    let dir = Dir::new();
    let blocks = if fits { 2 } else { 1 };
    let db = Store::open(&dir.0, (blocks * BLOCK) as u64, 8, 8).unwrap();
    let mut db = db
        .into_retaining(|_| unreachable!(), RetentionPolicy::Fifo)
        .unwrap();
    let [fresh, shared, victim_only] = [1, 2, 3].map(|id| vec![id; BLOCK]);
    let old = if fits {
        [&shared[..], &victim_only].concat()
    } else {
        shared.clone()
    };
    let old_key = digest(&old);
    assert_eq!(db.put(old_key, &old).unwrap().placement, Placement::Stored);

    // Initial append stops at the fresh chunk. Demand examines all three
    // ordered chunks, including the repeated reference to the victim's sole
    // copy. Removing the victim makes that chunk missing as well.
    let input = [&fresh[..], &shared, &shared].concat();
    assert!(split(&input).eq(input.chunks(BLOCK)));
    let key = digest(&input);
    let before = db.store().input_work.snapshot();
    if batch {
        let mut statuses = db.put_batch(&[(key, &input)]).unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(
            statuses.remove(0).map_err(|error| error.kind()),
            if fits {
                Ok(())
            } else {
                Err(ErrorKind::StorageFull)
            }
        );
    } else {
        let result = db.put(key, &input).unwrap();
        assert_eq!(
            result.placement,
            if fits {
                Placement::Tail(old_key)
            } else {
                Placement::Full
            }
        );
    }

    let after = db.store().input_work.snapshot();
    let [split_bytes, chunk_hash_bytes, object_hash_bytes] =
        std::array::from_fn(|i| after[i] - before[i]);
    assert_eq!(
        split_bytes,
        BLOCK + input.len(),
        "append and demand CDC bytes"
    );
    assert_eq!(
        chunk_hash_bytes,
        BLOCK + input.len(),
        "append and demand chunk hash bytes"
    );
    assert_eq!(
        object_hash_bytes,
        input.len() * (1 + usize::from(fits)),
        "one append validation plus one only after eviction"
    );

    let counts = db.monitor().snapshot();
    assert_eq!((counts.candidates, counts.tail), (1, u64::from(fits)));
    let store = db.store();
    assert_eq!(
        store.get(key, input.len() as u64).unwrap().as_deref(),
        fits.then_some(input.as_slice())
    );
    assert_eq!(
        store.get(old_key, old.len() as u64).unwrap().as_deref(),
        (!fits).then_some(old.as_slice())
    );
    assert_eq!(store.audit(None).unwrap().end, (blocks * BLOCK) as u64);
}

#[test]
fn refill_work_does_not_redo_cdc_or_chunk_hashes_after_eviction() {
    for batch in [false, true] {
        verify_refill_work(true, batch);
    }
}

#[test]
fn refill_work_does_not_rehash_the_whole_object_when_all_candidates_refuse() {
    for batch in [false, true] {
        verify_refill_work(false, batch);
    }
}
