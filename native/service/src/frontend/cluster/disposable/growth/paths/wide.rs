//! Roster v3. The order within each donor is part of the durable algorithm.
//! Rebuild it from the bounded list of published widths, never from a sorted
//! copy of the last writer map or an unserved intermediate width.
use super::Paths;

const BUCKETS: usize = 1 << 16;
const _: () = assert!(super::ROLLING_LIMIT < u16::MAX as usize);

fn quota(width: usize, slot: usize) -> usize {
    BUCKETS / width + usize::from(slot < BUCKETS % width)
}

// SplitMix64 permutation of (target width, donor, last vector index).
fn draw(width: usize, donor: usize, len: usize) -> usize {
    let seed = ((width as u64) << 32) | ((donor as u64) << 16) | (len - 1) as u64;
    let mut x = seed.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    ((x ^ (x >> 31)) % len as u64) as usize
}

pub(super) fn expand(legacy: Paths, later: &[usize], preparing: bool) -> Paths {
    let Paths::Legacy { ref writes, .. } = legacy else {
        unreachable!()
    };
    let initial = writes.weights().len();
    let mut ids = Vec::with_capacity(*later.last().unwrap());
    ids.extend((0..initial).map(|i| Vec::with_capacity(quota(initial, i))));
    let mut pairs = Vec::with_capacity(BUCKETS);
    for (bucket, &writer) in writes.buckets().iter().enumerate() {
        ids[usize::from(writer)].push(bucket as u16);
        let mut key = [0; 32];
        key[..2].copy_from_slice(&(bucket as u16).to_le_bytes());
        let previous = legacy
            .alternatives(&key)
            .next()
            .map_or(u16::MAX, |slot| slot as u16);
        pairs.push([u16::from(writer), previous]);
    }
    for (step, &width) in later.iter().enumerate() {
        let pending = preparing && step + 1 == later.len();
        let old = ids.len();
        ids.extend((old..width).map(|i| Vec::with_capacity(quota(width, i))));
        // Equal quotas with earlier slots winning ties never increase for
        // an existing owner. The excess exactly fills the incoming slots.
        let mut target = old;
        for donor in 0..old {
            let keep = quota(width, donor);
            while ids[donor].len() > keep {
                let offset = draw(width, donor, ids[donor].len());
                let bucket = ids[donor].swap_remove(offset);
                pairs[usize::from(bucket)] = if pending {
                    [donor as u16, target as u16]
                } else {
                    [target as u16, donor as u16]
                };
                ids[target].push(bucket);
                if ids[target].len() == quota(width, target) {
                    target += 1;
                }
            }
        }
        debug_assert_eq!(target, width);
    }
    drop(ids);
    Paths::Wide(pairs.into())
}

#[cfg(test)]
mod tests {
    use super::super::{Placement, ROLLING_LIMIT};
    use super::*;
    use std::{sync::Arc, time::Instant};

    #[test]
    fn rolling_scale_quota_order_and_recent_distinct_writer() {
        for widths in [
            vec![1, 9],
            vec![2, 4, 7, 15, 16, 24],
            (1..=ROLLING_LIMIT).collect(),
            (8..=ROLLING_LIMIT).step_by(8).collect(),
        ] {
            let base = Arc::new(Placement::initial(widths[0]).unwrap());
            let (&width, prior) = widths.split_last().unwrap();
            let old = Paths::replay(base.clone(), prior, false).unwrap();
            let prepared = Paths::replay(base.clone(), &widths, true).unwrap();
            let retained = prepared.clone();
            let promoted = prepared
                .activate_wide_append(*prior.last().unwrap())
                .unwrap();
            assert!(retained.same_map(&prepared));
            assert!(!retained.same_map(&promoted));
            let start = Instant::now();
            let active = Paths::replay(base, &widths, false).unwrap();
            eprintln!(
                "{} widths to {width}, cold map {:?}",
                widths.len(),
                start.elapsed()
            );
            let mut counts = vec![0; width];
            for id in 0..=u16::MAX {
                let mut key = [0; 32];
                key[..2].copy_from_slice(&id.to_le_bytes());
                let before = old.index(&key);
                let after = active.index(&key);
                assert_eq!(promoted.index(&key), after);
                assert!(promoted.alternatives(&key).eq(active.alternatives(&key)));
                assert_eq!(retained.index(&key), before);
                assert!(retained.alternatives(&key).eq(prepared.alternatives(&key)));
                counts[after] += 1;
                assert_eq!(prepared.index(&key), before);
                let mut first = prepared.alternatives(&key);
                let mut last = active.alternatives(&key);
                if before != after {
                    assert!(after >= *prior.last().unwrap());
                    assert_eq!(first.next(), Some(after));
                    assert_eq!(last.next(), Some(before));
                } else {
                    let expected = old.alternatives(&key).next();
                    assert_eq!(first.next(), expected);
                    assert_eq!(last.next(), expected);
                }
                assert_eq!(first.next(), None);
                assert_eq!(last.next(), None);
            }
            for (i, count) in counts.into_iter().enumerate() {
                assert_eq!(count, (BUCKETS + width - 1 - i) / width);
            }
        }
    }
}
