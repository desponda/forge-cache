use super::*;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::FileExt;

#[test]
fn shared_chunk_compaction_checkpoint_recovers_exact_aliases_and_charges_old_tail() {
    const BLOCK: usize = 256 << 10;
    const SHORT: usize = 7 << 10;
    const OLD_END: u64 = (4 * BLOCK + SHORT) as u64;
    const NEW_END: u64 = (3 * BLOCK) as u64;
    const LIVE_BYTES: u64 = (2 * BLOCK + SHORT) as u64;
    const RECLAIMED: u64 = OLD_END - NEW_END;

    let hole_alias = vec![7; BLOCK];
    let hole = [hole_alias.as_slice(), &vec![8; BLOCK]].concat();
    let anchor = vec![9; BLOCK];
    let x = vec![10; BLOCK];
    let y = vec![11; SHORT];
    let repeated_parent = [anchor.as_slice(), &x, &x, &y].concat();
    let overlapping_parent = [x.as_slice(), &y].concat();
    let refill = [vec![12; BLOCK], vec![13; SHORT]].concat();
    let refused = b"new object before tail recovery";
    let refused_key = digest(refused);
    let x_new = 8 << 10; // One aligned slot for y precedes x in the free prefix.
    let x_old = 3 * BLOCK;
    let y_old = 4 * BLOCK;
    assert!(split(&repeated_parent).eq([anchor.as_slice(), &x, &x, &y]));
    assert!(split(&overlapping_parent).eq([x.as_slice(), &y]));
    assert_eq!(
        split(&refill).map(<[u8]>::len).collect::<Vec<_>>(),
        [BLOCK, SHORT]
    );

    let removed = [&hole, &hole_alias].map(|bytes| (digest(bytes), bytes.len() as u64));
    let live = [&repeated_parent, &overlapping_parent, &x, &y].map(|bytes| (digest(bytes), bytes));
    let check_objects = |store: &Store| {
        for (key, bytes) in live {
            assert_eq!(
                store.get(key, bytes.len() as u64).unwrap().as_deref(),
                Some(bytes.as_slice())
            );
        }
        for (key, size) in removed {
            assert_eq!(store.get(key, size).unwrap(), None);
        }
    };

    for published in [false, true] {
        let dir = Dir::new();
        let path = dir.0.join("payload.v1.seg");
        let mut store = Store::open(&dir.0, OLD_END, 8, 16).unwrap();
        let reopen = || Store::open_existing(&dir.0, OLD_END, 8, 16).unwrap();
        for bytes in [
            &hole,
            &repeated_parent,
            &overlapping_parent,
            &hole_alias,
            &x,
            &y,
        ] {
            store.put(digest(bytes), bytes).unwrap();
        }
        assert_eq!(
            store.evict(removed[0].0, |_| unreachable!()).unwrap(),
            Some((0, 0))
        );
        assert_eq!(
            store.evict(removed[1].0, |_| unreachable!()).unwrap(),
            Some((0, 0))
        );

        let mut observed = Vec::new();
        let interrupted = store.compact_inner(|after| {
            observed.push(after);
            if after == published {
                return Err(io::Error::other("cut at compaction checkpoint"));
            }
            Ok(())
        });
        assert_eq!(
            interrupted.unwrap_err().to_string(),
            "cut at compaction checkpoint"
        );
        assert_eq!(
            observed,
            if published {
                vec![false, true]
            } else {
                vec![false]
            }
        );

        // A checkpoint leaves both physical copies. Damage both abandoned
        // copies before reopen so each parent and each alias must resolve
        // through the same published CHUNKS revision.
        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len() as u64, OLD_END);
        assert_eq!(&bytes[x_old..x_old + BLOCK], x.as_slice());
        assert_eq!(&bytes[y_old..], y.as_slice());
        assert_eq!(&bytes[x_new..x_new + BLOCK], x.as_slice());
        assert_eq!(&bytes[..SHORT], y.as_slice());
        drop(bytes);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        let stale = if published {
            [x_old, y_old]
        } else {
            [x_new, 0]
        };
        for offset in stale {
            file.write_all_at(&[0xff], offset as u64).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);

        let mut store = reopen();
        store.enable_ownership().unwrap(); // Full canonical audit rejects extra or orphaned chunk rows.
        check_objects(&store);
        let info = store.inventory_summary().unwrap();
        assert_eq!((info.objects, info.chunks, info.cas_parts), (4, 3, 8));
        assert_eq!(info.indexed_bytes, Some(LIVE_BYTES));
        assert_eq!(
            info.committed_end,
            if published { NEW_END } else { OLD_END }
        );
        assert_eq!(info.tail_bytes, if published { RECLAIMED } else { 0 });
        assert_eq!(info.bytes_quota.used, OLD_END);
        assert_eq!(
            store.put(refused_key, refused).unwrap_err().kind(),
            ErrorKind::StorageFull
        );

        if published {
            assert_eq!(store.trim().unwrap(), RECLAIMED);
            assert_eq!(store.trim().unwrap(), 0);
            drop(store);
        } else {
            assert_eq!(store.trim().unwrap(), 0);
            assert_eq!(store.compact().unwrap(), (RECLAIMED, RECLAIMED));
        }

        let mut store = reopen();
        store.enable_ownership().unwrap();
        check_objects(&store);
        let info = store.inventory_summary().unwrap();
        assert_eq!((info.committed_end, info.tail_bytes), (NEW_END, 0));
        assert_eq!(info.indexed_bytes, Some(LIVE_BYTES));
        assert_eq!(info.bytes_quota.remaining, RECLAIMED);

        let refill_key = digest(&refill);
        store.put(refill_key, &refill).unwrap();
        assert_eq!(
            store.put(refused_key, refused).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        drop(store);

        let mut store = reopen();
        store.enable_ownership().unwrap();
        check_objects(&store);
        assert_eq!(
            store.get(refill_key, RECLAIMED).unwrap().as_deref(),
            Some(refill.as_slice())
        );
        assert_eq!(store.get(refused_key, refused.len() as u64).unwrap(), None);
        let info = store.inventory_summary().unwrap();
        assert_eq!((info.objects, info.chunks, info.cas_parts), (5, 5, 10));
        assert_eq!(info.indexed_bytes, Some(LIVE_BYTES + RECLAIMED));
        assert_eq!(
            (
                info.committed_end,
                info.tail_bytes,
                info.bytes_quota.remaining
            ),
            (OLD_END, 0, 0)
        );
    }
}
