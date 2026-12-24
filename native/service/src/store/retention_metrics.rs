//! Coherent process counters for completed retention decisions.
use super::{Placement, RetentionResult};
use std::sync::{Arc, Mutex};

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionCounters {
    pub stored: u64,
    pub tail: u64,
    pub gap: u64,
    pub full: u64,
    pub invalid: u64,
    pub inspections: u64,
    pub candidates: u64,
    pub rotations: u64,
}

impl RetentionCounters {
    pub(super) fn observe(&mut self, result: &RetentionResult, inspected: u64) {
        self.candidates += result.attempts;
        self.rotations += result.rotations;
        self.inspections += inspected;
        match result.placement {
            Placement::Stored => self.stored += 1,
            Placement::Gap(_) => self.gap += 1,
            Placement::Tail(_) => self.tail += 1,
            Placement::Full => self.full += 1,
        }
    }
}

/// Never retains the store or acquires its reader/writer lock.
#[derive(Clone, Default)]
pub struct RetentionMonitor(Arc<Mutex<RetentionCounters>>);

impl RetentionMonitor {
    pub fn snapshot(&self) -> RetentionCounters {
        *self.0.lock().unwrap()
    }

    pub(super) fn add(&self, delta: RetentionCounters) {
        // A single critical section per completed flush. All iteration,
        // formatting, hashing and storage I/O happen outside this lock.
        let mut total = self.0.lock().unwrap();
        total.stored = total.stored.wrapping_add(delta.stored);
        total.tail = total.tail.wrapping_add(delta.tail);
        total.gap = total.gap.wrapping_add(delta.gap);
        total.full = total.full.wrapping_add(delta.full);
        total.invalid = total.invalid.wrapping_add(delta.invalid);
        total.inspections = total.inspections.wrapping_add(delta.inspections);
        total.candidates = total.candidates.wrapping_add(delta.candidates);
        total.rotations = total.rotations.wrapping_add(delta.rotations);
    }
}
