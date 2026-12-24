use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

const MEMBERS: usize = 3;
const UNAVAILABLE_MS: u64 = 1_000;

pub(super) struct Rotation {
    started: Instant,
    groups: Vec<Group>,
}

#[derive(Default)]
struct Group {
    turn: AtomicU64,
    unavailable_until: [AtomicU64; MEMBERS],
}

impl Rotation {
    pub(super) fn new(groups: usize) -> Self {
        Self {
            started: Instant::now(),
            groups: (0..groups).map(|_| Group::default()).collect(),
        }
    }

    pub(super) fn order(&self, group: usize) -> [usize; MEMBERS] {
        self.groups[group].order(self.now_ms())
    }

    pub(super) fn unavailable(&self, group: usize, member: usize) {
        self.groups[group].unavailable(member, self.now_ms());
    }

    fn now_ms(&self) -> u64 {
        self.started
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }
}

impl Group {
    fn unavailable(&self, member: usize, now_ms: u64) {
        // Concurrent observations may publish in a different order than they occurred.
        self.unavailable_until[member].fetch_max(now_ms.saturating_add(UNAVAILABLE_MS), Relaxed);
    }

    fn order(&self, now_ms: u64) -> [usize; MEMBERS] {
        let healthy = self
            .unavailable_until
            .each_ref()
            .map(|deadline| deadline.load(Relaxed) <= now_ms);
        let mut preferred = [0; MEMBERS];
        let mut count = 0;
        for (member, healthy) in healthy.into_iter().enumerate() {
            if healthy {
                preferred[count] = member;
                count += 1;
            }
        }

        let turn = self.turn.fetch_add(1, Relaxed);
        // With a single preferred member, still rotate the order of the fallbacks.
        let start = if count > 1 {
            preferred[(turn % count as u64) as usize]
        } else {
            (turn % MEMBERS as u64) as usize
        };
        let mut order = [0; MEMBERS];
        let mut next_preferred = 0;
        let mut next_fallback = count;
        for step in 0..MEMBERS {
            let member = (start + step) % MEMBERS;
            if healthy[member] {
                order[next_preferred] = member;
                next_preferred += 1;
            } else {
                order[next_fallback] = member;
                next_fallback += 1;
            }
        }
        order
    }
}

#[cfg(test)]
mod tests {
    use super::Rotation;

    #[test]
    fn rotates_each_group_independently() {
        let rotation = Rotation::new(2);
        assert_eq!(rotation.order(0), [0, 1, 2]);
        assert_eq!(rotation.order(0), [1, 2, 0]);
        assert_eq!(rotation.order(1), [0, 1, 2]);
        assert_eq!(rotation.order(0), [2, 0, 1]);
        assert_eq!(rotation.order(0), [0, 1, 2]);
    }

    #[test]
    fn balances_preferred_members_and_expires_hints() {
        let rotation = Rotation::new(2);
        let group = &rotation.groups[0];
        group.unavailable(1, 10);
        group.unavailable(1, 0);
        assert_eq!(group.order(10), [0, 2, 1]);
        assert_eq!(group.order(1009), [2, 0, 1]);
        assert_eq!(rotation.groups[1].order(1009), [0, 1, 2]);
        assert_eq!(group.order(1009), [0, 2, 1]);
        assert_eq!(group.order(1009), [2, 0, 1]);
        assert_eq!(group.order(1010), [1, 2, 0]);
    }

    #[test]
    fn keeps_all_fallbacks_and_rotates_when_all_are_unavailable() {
        let rotation = Rotation::new(1);
        rotation.unavailable(0, 0);
        rotation.unavailable(0, 2);
        let group = &rotation.groups[0];
        assert_eq!(group.order(0), [1, 0, 2]);
        assert_eq!(group.order(0), [1, 2, 0]);
        assert_eq!(group.order(0), [1, 2, 0]);
        group.unavailable(1, 0);
        assert_eq!(group.order(0), [0, 1, 2]);
        assert_eq!(group.order(0), [1, 2, 0]);
        assert_eq!(group.order(0), [2, 0, 1]);
    }
}
