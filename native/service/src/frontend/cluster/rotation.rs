use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

const MEMBERS: usize = 3;
const UNAVAILABLE_MS: u64 = 1_000;
const COOLDOWN_MS: u64 = 10_000;

pub(super) struct Rotation {
    started: Instant,
    groups: Vec<Group>,
}

#[derive(Default)]
struct Group {
    nearby: u8,
    turn: AtomicU64,
    unavailable_until: [AtomicU64; MEMBERS],
    cooldown_until: [AtomicU64; MEMBERS],
}

impl Rotation {
    pub(super) fn new(groups: usize) -> Self {
        Self {
            started: Instant::now(),
            groups: (0..groups).map(|_| Group::default()).collect(),
        }
    }

    pub(super) fn with_nearby(masks: &[u8]) -> Self {
        let mut rotation = Self::new(masks.len());
        for (group, mask) in rotation.groups.iter_mut().zip(masks) {
            group.nearby = *mask;
        }
        rotation
    }

    pub(super) fn order(&self, group: usize) -> [usize; MEMBERS] {
        self.groups[group].order(self.now_ms())
    }

    pub(super) fn unavailable(&self, group: usize, member: usize) {
        self.groups[group].unavailable(member, self.now_ms());
    }

    pub(super) fn cool_down(&self, group: usize, member: usize) {
        self.groups[group].cool_down(member, self.now_ms());
    }

    pub(super) fn cooling(&self, group: usize, member: usize) -> bool {
        self.groups[group].cooling(member, self.now_ms())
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

    fn cool_down(&self, member: usize, now_ms: u64) {
        self.cooldown_until[member].fetch_max(now_ms.saturating_add(COOLDOWN_MS), Relaxed);
    }

    fn cooling(&self, member: usize, now_ms: u64) -> bool {
        self.cooldown_until[member].load(Relaxed) > now_ms
    }

    fn order(&self, now_ms: u64) -> [usize; MEMBERS] {
        // Healthy peers lead, followed by ordinary failures and then cooling peers.
        let priority: [usize; MEMBERS] = std::array::from_fn(|member| {
            if self.cooling(member, now_ms) {
                2
            } else {
                usize::from(self.unavailable_until[member].load(Relaxed) > now_ms)
            }
        });
        let turn = self.turn.fetch_add(1, Relaxed);
        if self.nearby != 0 && self.nearby != 0b111 {
            // Only catalog reads can carry a locality hint. Rank health
            // first. With three members, at most one tier can have a tie.
            // Alternate that pair even when it consists of two fallbacks.
            let rank = |member: usize| (priority[member], self.nearby & (1 << member) == 0);
            let mut order = [0, 1, 2];
            order.sort_unstable_by_key(|&member| (rank(member), member));
            if turn % 2 != 0 {
                for i in 0..2 {
                    if rank(order[i]) == rank(order[i + 1]) {
                        order.swap(i, i + 1);
                        break;
                    }
                }
            }
            return order;
        }
        let mut counts = [0; 3];
        for rank in priority {
            counts[rank] += 1;
        }
        let best = *priority.iter().min().unwrap();
        let preferred = counts[best];
        // With a single preferred member, still rotate the order of the fallbacks.
        let start = if preferred > 1 {
            (0..MEMBERS)
                .filter(|&member| priority[member] == best)
                .nth((turn % preferred as u64) as usize)
                .unwrap()
        } else {
            (turn % MEMBERS as u64) as usize
        };
        let mut order = [0; MEMBERS];
        let mut next = [0, counts[0], counts[0] + counts[1]];
        for step in 0..MEMBERS {
            let member = (start + step) % MEMBERS;
            let slot = &mut next[priority[member]];
            order[*slot] = member;
            *slot += 1;
        }
        order
    }
}

#[cfg(test)]
mod nearby_tests;

#[cfg(test)]
mod tests {
    use super::{COOLDOWN_MS, Rotation};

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

    #[test]
    fn cooldown_preserves_newer_deadline_when_older_observation_publishes_last() {
        let rotation = Rotation::new(2);
        let group = &rotation.groups[0];
        std::thread::scope(|scope| {
            scope.spawn(|| group.cool_down(1, 50)).join().unwrap();
            group.cool_down(1, 20);
        });
        assert!(group.cooling(1, 49 + COOLDOWN_MS));
        assert!(!group.cooling(1, 50 + COOLDOWN_MS));
        assert!(!rotation.groups[1].cooling(1, 50));
        assert_eq!(rotation.groups[1].order(50), [0, 1, 2]);
    }

    #[test]
    fn timeout_ranks_below_ordinary_failure_until_exact_expiry() {
        let rotation = Rotation::new(1);
        let group = &rotation.groups[0];
        group.cool_down(0, 0);
        group.unavailable(2, COOLDOWN_MS - 1);
        assert!(!group.cooling(2, COOLDOWN_MS - 1));
        assert_eq!(group.order(COOLDOWN_MS - 1), [1, 2, 0]);
        assert_eq!(group.order(COOLDOWN_MS), [1, 0, 2]);
    }

    #[test]
    fn retains_and_rotates_all_cooled_fallbacks() {
        let rotation = Rotation::new(1);
        let group = &rotation.groups[0];
        group.cool_down(0, 0);
        group.cool_down(2, 0);
        assert_eq!(group.order(0), [1, 0, 2]);
        assert_eq!(group.order(0), [1, 2, 0]);
        group.cool_down(1, 0);
        assert_eq!(group.order(0), [2, 0, 1]);
        assert_eq!(group.order(0), [0, 1, 2]);
        assert_eq!(group.order(0), [1, 2, 0]);
    }
}
