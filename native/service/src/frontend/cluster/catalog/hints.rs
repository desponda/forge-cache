//! Bounded hints about receipt keys for a specific action row revision.
//! A hit only chooses which keys to query. Readers still need the current
//! action, receipt and placement checks, and fresh verification at the owners.

use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::{Arc, Mutex},
};

const SLOTS: usize = 512;
pub(super) const MAX_OUTPUTS: usize = 16;
const MAX_DIGEST_SIZE: u64 = i64::MAX as u64;

pub(super) type Blob = ([u8; 32], u64);

struct Entry {
    action: Blob,
    revision: i64,
    outputs: Arc<[Blob]>,
}

pub(super) struct Hints {
    slots: Box<[Mutex<Option<Entry>>]>,
}

impl Default for Hints {
    fn default() -> Self {
        Self {
            slots: (0..SLOTS).map(|_| Mutex::new(None)).collect(),
        }
    }
}

fn slot(action: Blob) -> usize {
    let mut hash = DefaultHasher::new();
    action.hash(&mut hash);
    hash.finish() as usize % SLOTS
}

impl Hints {
    pub(super) fn get(&self, action: Blob) -> Option<(i64, Arc<[Blob]>)> {
        let slot = self.slots[slot(action)].try_lock().ok()?;
        let entry = slot.as_ref().filter(|entry| entry.action == action)?;
        Some((entry.revision, Arc::clone(&entry.outputs)))
    }

    pub(super) fn discard(&self, action: Blob, revision: i64) {
        // A completed newer lookup or a collision can already own this slot.
        if let Ok(mut slot) = self.slots[slot(action)].try_lock()
            && slot
                .as_ref()
                .is_some_and(|entry| entry.action == action && entry.revision == revision)
        {
            *slot = None;
        }
    }

    pub(super) fn remember(&self, action: Blob, revision: i64, outputs: &[Blob]) {
        // Empty blobs have no receipt. Match the signed wire size domain.
        if revision <= 0
            || action.1 > MAX_DIGEST_SIZE
            || !(1..=MAX_OUTPUTS).contains(&outputs.len())
            || outputs.iter().enumerate().any(|(i, output)| {
                !(1..=MAX_DIGEST_SIZE).contains(&output.1) || outputs[..i].contains(output)
            })
        {
            return;
        }
        // Skip updates to busy or poisoned slots. Allocation and copy are
        // bounded to one small slice and a failed lock allocates nothing.
        if let Ok(mut slot) = self.slots[slot(action)].try_lock() {
            *slot = Some(Entry {
                action,
                revision,
                outputs: Arc::from(outputs),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{panic::catch_unwind, sync::mpsc, thread, time::Duration};

    fn blob(id: u16, size: u64) -> Blob {
        let mut hash = [0; 32];
        hash[..2].copy_from_slice(&id.to_le_bytes());
        (hash, size)
    }

    fn colliding(keys: impl Iterator<Item = Blob>) -> (Blob, Blob) {
        let mut seen = vec![None; SLOTS];
        for key in keys {
            if let Some(previous) = seen[slot(key)].replace(key) {
                return (previous, key);
            }
        }
        panic!("expected a collision for more keys than slots");
    }

    #[test]
    fn retains_only_bounded_ordered_receipt_keys() {
        let hints = Hints::default();
        assert_eq!(hints.slots.len(), 512);
        let action = blob(0, 7);
        let candidates: Vec<_> = (1..=17).rev().map(|id| blob(id, 123)).collect();
        let outputs = &candidates[..16];
        hints.remember(action, 7, outputs);
        let (revision, cached) = hints.get(action).unwrap();
        assert_eq!(revision, 7);
        assert_eq!(cached.as_ref(), outputs);
        assert!(Arc::ptr_eq(&cached, &hints.get(action).unwrap().1));

        for (key, revision, keys) in [
            (action, 8, &candidates[..]),
            (action, 8, &[]),
            (action, 8, &[candidates[0], candidates[0]]),
            (action, 8, &[blob(1, 0)]),
            (action, 8, &[blob(1, u64::MAX)]),
            (blob(0, u64::MAX), 8, outputs),
            (action, 0, outputs),
            (action, -1, outputs),
        ] {
            let prior = hints.get(key);
            hints.remember(key, revision, keys);
            assert_eq!(hints.get(key), prior);
        }

        hints.remember(action, 9, &[candidates[16]]);
        let (revision, latest) = hints.get(action).unwrap();
        assert_eq!(revision, 9);
        assert_eq!(latest.as_ref(), &[candidates[16]]);
        assert_eq!(cached.as_ref(), outputs);
    }

    #[test]
    fn collisions_compare_both_digest_and_size_and_replace_one_slot() {
        let hints = Hints::default();
        let cases = [
            colliding((0..=SLOTS as u16).map(|id| blob(id, 1))),
            colliding((0..=SLOTS as u64).map(|size| blob(0, size))),
        ];
        for (first, second) in cases {
            let output = blob(999, 12);
            hints.remember(first, 17, &[output]);
            assert!(hints.get(second).is_none());
            hints.remember(second, 18, &[output]);
            hints.discard(first, 18);
            hints.discard(second, 17);
            assert!(hints.get(first).is_none());
            assert_eq!(hints.get(second).unwrap().0, 18);
        }
    }

    #[test]
    fn busy_slot_does_not_stall_another_thread_or_other_slots() {
        let hints = Hints::default();
        let busy = blob(1, 4);
        let other = (2..=SLOTS as u16)
            .map(|id| blob(id, 4))
            .find(|&action| slot(action) != slot(busy))
            .unwrap();
        let output = blob(900, 3);
        hints.remember(busy, 1, &[output]);
        let guard = hints.slots[slot(busy)].lock().unwrap();
        let (send, receive) = mpsc::channel();

        thread::scope(|scope| {
            scope.spawn(|| {
                let missed = hints.get(busy).is_none();
                hints.remember(busy, 2, &[output]);
                hints.remember(other, 3, &[output]);
                send.send((missed, hints.get(other).map(|hint| hint.0)))
                    .unwrap();
            });
            let outcome = receive.recv_timeout(Duration::from_secs(2));
            drop(guard);
            assert_eq!(outcome, Ok((true, Some(3))));
        });
        assert_eq!(hints.get(busy).unwrap().0, 1);
    }

    #[test]
    fn poisoned_slot_is_a_miss_for_reads_and_writes() {
        let hints = Hints::default();
        let action = blob(1, 4);
        let output = blob(900, 3);
        hints.remember(action, 5, &[output]);
        let unwind = catch_unwind(|| {
            let _guard = hints.slots[slot(action)].lock().unwrap();
            panic!("poison the private slot");
        });
        assert!(unwind.is_err());
        assert!(hints.get(action).is_none());
        hints.remember(action, 6, &[output]);
        assert!(hints.get(action).is_none());
    }
}
