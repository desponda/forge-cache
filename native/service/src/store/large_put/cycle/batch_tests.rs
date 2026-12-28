use super::*;
use crate::store::{cas_dir::Dir, failed_sync::inject};
use std::io::Cursor;

const BLOCK: usize = 4096;

#[test]
fn duplicate_is_reverified_and_pinned_without_io_or_read_credit() {
    let dir = Dir::new();
    let mut owner = LargeCycle::create(&dir.0, BLOCK as u64, 1, 1).unwrap();
    let a = [1; BLOCK];
    let b = [2; BLOCK];
    let first = (digest(&a), a.as_slice());
    let other = (digest(&b), b.as_slice());
    owner.put(first.0, &a).unwrap();
    let trigger = inject(&mut owner.store, &dir.0);
    let io = trigger.io_counts();
    assert!(owner.contains(first.0, BLOCK as u64).unwrap());
    assert!(!owner.contains(first.0, BLOCK as u64 + 1).unwrap());
    assert!(!owner.contains(other.0, BLOCK as u64).unwrap());
    assert!(owner.contains(digest(&[]), 0).unwrap());
    assert!(!owner.contains(first.0, 0).unwrap());
    let result = owner
        .put_batch(&[first, other, (first.0, &b), first, other])
        .unwrap();
    let codes: Vec<_> = result
        .into_iter()
        .map(|r| r.err().map(|e| e.kind()))
        .collect();
    assert_eq!(
        codes,
        [
            None,
            Some(ErrorKind::StorageFull),
            Some(ErrorKind::InvalidInput),
            None,
            Some(ErrorKind::StorageFull)
        ]
    );
    assert_eq!(trigger.io_counts(), io);
    assert!(owner.contains(first.0, BLOCK as u64).unwrap());
    assert!(!owner.contains(other.0, BLOCK as u64).unwrap());
    // No read popularity or lingering batch pins: a new writer can reuse immediately.
    owner.put(other.0, &b).unwrap();
    assert!(!owner.contains(first.0, BLOCK as u64).unwrap());
    assert_eq!(owner.get(other.0, BLOCK as u64).unwrap().unwrap(), b);
}

#[test]
fn batch_cannot_recycle_earlier_success_or_active_stream() {
    let dir = Dir::new();
    let len = OBJECT_LIMIT + 1;
    let file = vec![7; len];
    let key = digest(&file);
    let cap = ((256 << 10) + 1 + BLOCK) as u64;
    let mut owner = LargeCycle::create(&dir.0, cap, 2, 66).unwrap();
    let id = owner.member_id();
    // Keep the small allocation at the front, independently reusable.
    let old = [0; BLOCK];
    owner.put(digest(&old), &old).unwrap();
    LargeCycle::prepare_large(key, len as u64, Cursor::new(&file)).unwrap()(&mut owner).unwrap();
    assert!(owner.contains(key, len as u64).unwrap());
    assert!(!owner.contains(key, (len - 1) as u64).unwrap());
    let mut held = owner
        .large_read_while(key, len as u64, len - 3..len, || true)
        .unwrap()
        .unwrap();
    let a = [1; BLOCK];
    let b = [2; BLOCK];
    let first = (digest(&a), a.as_slice());
    let second = (digest(&b), b.as_slice());
    let rows = owner
        .put_batch(&[first, second, second, first, (digest(&[]), &[])])
        .unwrap();
    assert_eq!(rows.len(), 5);
    assert!(rows[0].is_ok() && rows[3].is_ok() && rows[4].is_ok());
    for row in &rows[1..3] {
        assert_eq!(row.as_ref().unwrap_err().kind(), ErrorKind::StorageFull);
    }
    assert!(!owner.contains(digest(&old), BLOCK as u64).unwrap());
    assert!(owner.contains(first.0, BLOCK as u64).unwrap());
    assert!(!owner.contains(second.0, BLOCK as u64).unwrap());
    assert_eq!(held.next_chunk().unwrap().unwrap(), [7; 2]);
    assert_eq!(held.next_chunk().unwrap().unwrap(), [7; 1]);
    assert!(held.next_chunk().unwrap().is_none());
    drop(held);
    drop(owner);
    let owner = LargeCycle::open(&dir.0, id, cap, 2, 66).unwrap();
    assert_eq!(owner.get(first.0, BLOCK as u64).unwrap().unwrap(), a);
    assert!(!owner.contains(second.0, BLOCK as u64).unwrap());
    assert!(owner.contains(key, len as u64).unwrap());
}

#[test]
fn oversized_batch_and_hard_errors_cannot_lend_success() {
    use std::os::unix::fs::FileExt;
    let dir = Dir::new();
    let mut owner = LargeCycle::create(&dir.0, 2 * BLOCK as u64, 2, 2).unwrap();
    let a = [7; BLOCK];
    let first = (digest(&a), a.as_slice());
    let mut many = vec![(digest(&[]), &[][..]); 4097];
    many[0] = first;
    for batch in [many, vec![first; 769]] {
        assert_eq!(
            owner.put_batch(&batch).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(owner.inventory_summary().unwrap().objects, 0);
    }
    owner.put(first.0, &a).unwrap();
    let file = fs::OpenOptions::new()
        .write(true)
        .open(dir.0.join(STORE_SEGMENT_FILE))
        .unwrap();
    file.write_all_at(b"x", 1).unwrap();
    assert!(owner.contains(first.0, BLOCK as u64).unwrap());
    assert_eq!(
        owner
            .put_batch(&[first, (digest(b"later"), b"later")])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert!(!owner.contains(digest(b"later"), 5).unwrap());
}

#[test]
fn victim_budget_is_per_rpc_and_does_not_block_later_duplicates() {
    let dir = Dir::new();
    let mut owner = LargeCycle::create(&dir.0, 5 * BLOCK as u64, 5, 5).unwrap();
    let mut old = [[1; BLOCK], [2; BLOCK], [3; BLOCK], [4; BLOCK], [5; BLOCK]];
    old.sort_by_key(|item| digest(item));
    for item in &old {
        owner.put(digest(item), item).unwrap();
    }
    // The first four digest-ordered candidates form one interior span.
    let big = [6; 4 * BLOCK];
    let first = (digest(&big), big.as_slice());
    let small = [7; BLOCK];
    let last = (digest(&small), small.as_slice());
    let rows = owner.put_batch(&[first, last, first]).unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows[0].is_ok() && rows[2].is_ok());
    assert_eq!(rows[1].as_ref().unwrap_err().kind(), ErrorKind::StorageFull);
    assert!(owner.contains(digest(&old[4]), BLOCK as u64).unwrap());
    assert!(!owner.contains(last.0, BLOCK as u64).unwrap());
    owner.put(last.0, last.1).unwrap();
    assert_eq!(owner.get(first.0, big.len() as u64).unwrap().unwrap(), big);
    assert_eq!(owner.get(last.0, BLOCK as u64).unwrap().unwrap(), small);
}
