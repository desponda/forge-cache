use super::{COOLDOWN_MS, MEMBERS, Rotation, UNAVAILABLE_MS};

const OBSERVED: u64 = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Health {
    Healthy,
    Unavailable,
    Cooling,
}

fn check_orders(mask: u8, health: [Health; MEMBERS]) {
    let rotation = Rotation::with_nearby(&[mask]);
    let group = &rotation.groups[0];
    for (member, rank) in health.into_iter().enumerate() {
        match rank {
            Health::Healthy => {}
            Health::Unavailable => group.unavailable(member, OBSERVED),
            Health::Cooling => group.cool_down(member, OBSERVED),
        }
    }

    // Use a pair per member as the oracle. It requires health to dominate
    // every locality tie-break and leaves the order within a tier free.
    let priority: [_; MEMBERS] =
        std::array::from_fn(|member| (health[member], mask & (1 << member) == 0));
    let best = *priority.iter().min().unwrap();
    let expected = priority.map(|rank| usize::from(rank == best));
    let cycle = expected.iter().sum::<usize>();
    for _ in 0..3 {
        let mut first = [0; MEMBERS];
        for _ in 0..cycle {
            let order = group.order(OBSERVED);
            let mut members = order;
            members.sort_unstable();
            assert_eq!(members, [0, 1, 2], "mask {mask:03b}, ranks {health:?}");
            let ranks = order.map(|member| priority[member]);
            assert!(
                ranks.is_sorted(),
                "mask {mask:03b}, ranks {health:?}, order {order:?}"
            );
            first[order[0]] += 1;
        }
        assert_eq!(first, expected, "mask {mask:03b}, ranks {health:?}");
    }
}

#[test]
fn health_precedes_nearby_and_each_best_tier_balances() {
    use Health::{Cooling, Healthy, Unavailable};

    let ranks = [Healthy, Unavailable, Cooling];
    // The zero and all-nearby masks are part of the same 216-case matrix.
    for mask in 0..=0b111 {
        for first in ranks {
            for second in ranks {
                for third in ranks {
                    check_orders(mask, [first, second, third]);
                }
            }
        }
    }
}

#[test]
fn zero_mask_preserves_the_ordinary_order() {
    let nearby = Rotation::with_nearby(&[0]);
    let ordinary = Rotation::new(1);
    let [nearby, ordinary] = [&nearby.groups[0], &ordinary.groups[0]];
    for group in [nearby, ordinary] {
        group.unavailable(0, OBSERVED);
        group.cool_down(1, OBSERVED);
    }

    for now in [OBSERVED, OBSERVED + UNAVAILABLE_MS, OBSERVED + COOLDOWN_MS] {
        for _ in 0..6 {
            assert_eq!(nearby.order(now), ordinary.order(now), "time {now}");
        }
    }
}

#[test]
fn groups_keep_their_own_masks_hints_and_turns() {
    let rotation = Rotation::with_nearby(&[0b101, 0b011]);
    let control = Rotation::with_nearby(&[0b101, 0b011]);
    let [first, second] = [&rotation.groups[0], &rotation.groups[1]];
    first.cool_down(0, OBSERVED);

    for _ in 0..6 {
        // Owner 2 is local only to the first group. Cooling owner 0 there
        // must leave owner 0 in the second group's best-tier rotation.
        assert_eq!(first.order(OBSERVED), [2, 1, 0]);
        assert_eq!(second.order(OBSERVED), control.groups[1].order(OBSERVED));
    }
}

#[test]
fn unavailable_nearby_owner_regains_preference_at_exact_expiry() {
    let rotation = Rotation::with_nearby(&[0b001]);
    let group = &rotation.groups[0];
    group.unavailable(0, OBSERVED);
    group.unavailable(0, OBSERVED - 1);

    let expiry = OBSERVED + UNAVAILABLE_MS;
    let a = group.order(expiry - 1);
    let b = group.order(expiry - 1);
    let mut primaries = [a[0], b[0]];
    primaries.sort_unstable();
    assert_eq!(primaries, [1, 2]);
    assert_eq!([a[2], b[2]], [0, 0]);
    assert_eq!(group.order(expiry)[0], 0);
}

#[test]
fn near_cooled_owner_returns_to_its_still_unavailable_tier_first() {
    let rotation = Rotation::with_nearby(&[0b001]);
    let group = &rotation.groups[0];
    group.cool_down(0, OBSERVED);
    group.cool_down(0, OBSERVED - 1);

    let cooling_ends = OBSERVED + COOLDOWN_MS;
    group.unavailable(0, cooling_ends - 1);
    group.unavailable(1, cooling_ends - 1);
    assert_eq!(group.order(cooling_ends - 1), [2, 1, 0]);
    assert_eq!(group.order(cooling_ends), [2, 0, 1]);
    assert_eq!(group.order(cooling_ends + UNAVAILABLE_MS - 2), [2, 0, 1]);
    assert_eq!(group.order(cooling_ends + UNAVAILABLE_MS - 1)[0], 0);
}
