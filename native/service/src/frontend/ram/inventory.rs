use super::{Cache, Key, ResidentPage};
use std::collections::BinaryHeap;

impl Cache {
    /// Capture one metadata page and its counters under a single clock lock.
    /// A later page sees the residency at the time of that request.
    pub(in crate::frontend) fn residents(
        &self,
        after: Option<Key>,
        limit: usize,
    ) -> Option<ResidentPage> {
        if !(1..=32).contains(&limit) {
            return None;
        }
        let mut rows = BinaryHeap::with_capacity(limit);
        let mut more = false;
        let (resident_keys, resident_bytes, capacity) = {
            let clock = self.0.try_lock().ok()?;
            // Scan at most the fixed slot count. Keep only the smallest page
            // of keys after the cursor and do the final ordering outside the lock.
            for entry in clock.slots.iter().flatten() {
                let key = entry.key;
                if after.is_some_and(|after| key <= after) {
                    continue;
                }
                if rows.len() < limit {
                    rows.push(key);
                } else {
                    more = true;
                    let mut last = rows.peek_mut().expect("full page");
                    if key < *last {
                        *last = key;
                    }
                }
            }
            (clock.index.len(), clock.used, clock.capacity)
        };
        Some(ResidentPage {
            rows: rows.into_sorted_vec(),
            more,
            resident_keys,
            resident_bytes,
            capacity,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::ram::{Clock, SLOTS};
    use prost::bytes::Bytes;
    use std::sync::Mutex;

    fn key(id: u32, size: u64) -> Key {
        let mut hash = [0; 32];
        hash[..4].copy_from_slice(&id.to_be_bytes());
        (hash, size)
    }

    #[test]
    fn pages_by_hash_then_size_and_excludes_the_cursor() {
        let mut clock = Clock::new(32, 8);
        let a = key(2, 1);
        let b = key(2, 3);
        let c = key(4, 2);
        let d = key(5, 0);
        // Synthetic dual-size keys exercise the size tie-breaker.
        for key in [d, b, c, a] {
            clock.retain(key, Bytes::from_static(&b"abc"[..key.1 as usize]));
        }
        let cache = Cache(Mutex::new(clock), false);
        let page = cache.residents(None, 2).unwrap();
        assert_eq!(page.rows, [a, b]);
        assert!(page.more);
        assert_eq!(
            (page.resident_keys, page.resident_bytes, page.capacity),
            (4, 6, 32)
        );

        let page = cache.residents(Some(key(2, 2)), 2).unwrap();
        assert_eq!(page.rows, [b, c]);
        assert!(page.more);
        let page = cache.residents(Some(b), 2).unwrap();
        assert_eq!(page.rows, [c, d]);
        assert!(!page.more);
        let page = cache.residents(Some(d), 32).unwrap();
        assert!(page.rows.is_empty());
        assert!(!page.more);
        assert_eq!(
            (page.resident_keys, page.resident_bytes, page.capacity),
            (4, 6, 32)
        );
    }

    #[test]
    fn pages_a_full_clock_without_skips() {
        let mut clock = Clock::new(SLOTS, SLOTS);
        for id in (0..SLOTS as u32).rev() {
            clock.retain(key(id, 1), Bytes::from_static(b"x"));
        }
        let cache = Cache(Mutex::new(clock), false);
        let mut after = None;
        for start in (0..SLOTS as u32).step_by(32) {
            let page = cache.residents(after, 32).unwrap();
            let end = (start + 32).min(SLOTS as u32);
            assert!(
                page.rows
                    .iter()
                    .copied()
                    .eq((start..end).map(|id| key(id, 1)))
            );
            assert_eq!(page.more, end < SLOTS as u32);
            assert_eq!(page.resident_keys, SLOTS);
            assert_eq!(page.resident_bytes, SLOTS);
            after = page.rows.last().copied();
        }
    }

    #[test]
    fn inventory_keeps_clock_order_and_reference_bits() {
        let mut clock = Clock::new(2, 2);
        let a = key(1, 1);
        let b = key(2, 1);
        clock.retain(a, Bytes::from_static(b"a"));
        clock.retain(b, Bytes::from_static(b"b"));
        assert!(clock.get(b).is_some());
        let order = clock.occupied.clone();
        let cache = Cache(Mutex::new(clock), false);
        assert_eq!(cache.residents(None, 1).unwrap().rows, [a]);

        let mut clock = cache.0.lock().unwrap();
        assert_eq!(clock.occupied, order);
        assert!(!clock.slots[clock.index[&a]].as_ref().unwrap().referenced);
        assert!(clock.slots[clock.index[&b]].as_ref().unwrap().referenced);
        clock.retain(key(3, 1), Bytes::from_static(b"c"));
        assert!(!clock.index.contains_key(&a));
        assert!(clock.index.contains_key(&b));
    }

    #[test]
    fn rejects_busy_clock_and_invalid_page_sizes() {
        let cache = Cache(Mutex::new(Clock::new(32, 8)), false);
        assert!(cache.residents(None, 0).is_none());
        assert!(cache.residents(None, 33).is_none());
        let guard = cache.0.lock().unwrap();
        assert!(cache.residents(None, 1).is_none());
        drop(guard);
        let page = cache.residents(None, 1).unwrap();
        assert!(page.rows.is_empty());
        assert!(!page.more);
        assert_eq!(
            (page.resident_keys, page.resident_bytes, page.capacity),
            (0, 0, 32)
        );
    }
}
