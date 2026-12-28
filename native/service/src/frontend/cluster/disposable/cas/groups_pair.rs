#[path = "groups-base.rs"]
mod base;
#[path = "groups-candidate.rs"]
mod candidate;

use std::{hint::black_box, time::Instant};

fn slot(key: &[u8; 32]) -> usize {
    usize::from(key[0])
}

fn misses(lookups: &[Option<[u8; 32]>]) -> impl Iterator<Item = (usize, [u8; 32])> {
    lookups
        .iter()
        .enumerate()
        .filter_map(|(position, key)| black_box(*key).map(|key| (position, key)))
}

fn consume(groups: impl Iterator<Item = (usize, Vec<usize>)>) {
    for (slot, positions) in groups {
        black_box((slot, positions));
    }
}

fn timed(
    owners: usize,
    lookups: &[Option<[u8; 32]>],
    trial: impl Fn(usize, &[Option<[u8; 32]>]),
) -> u128 {
    let start = Instant::now();
    for _ in 0..500_000 {
        trial(black_box(owners), black_box(lookups));
    }
    start.elapsed().as_nanos()
}

fn main() {
    println!("owners,positions,misses,round,iterations,base_ns,candidate_ns");
    for owners in [1, 8, 64] {
        for (positions, missed) in [(1, 0), (4, 0), (4, 1), (4, 4)] {
            let lookups: Vec<_> = (0..positions)
                .map(|i| {
                    let mut key = [0; 32];
                    key[0] = ((positions - i - 1) % owners) as u8;
                    (i >= positions - missed).then_some(key)
                })
                .collect();
            let before = |owners, keys: &[Option<[u8; 32]>]| {
                consume(base::Groups::assign(owners, slot, misses(keys)).ordered())
            };
            let after = |owners, keys: &[Option<[u8; 32]>]| {
                consume(candidate::Groups::assign(owners, slot, misses(keys)).ordered())
            };
            let expected: Vec<_> = (0..owners)
                .filter_map(|owner| {
                    let positions: Vec<_> = (positions - missed..positions)
                        .filter(|i| (positions - i - 1) % owners == owner)
                        .collect();
                    (!positions.is_empty()).then_some((owner, positions))
                })
                .collect();
            assert_eq!(
                base::Groups::assign(owners, slot, misses(&lookups))
                    .ordered()
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                candidate::Groups::assign(owners, slot, misses(&lookups))
                    .ordered()
                    .collect::<Vec<_>>(),
                expected
            );
            before(owners, &lookups);
            after(owners, &lookups);
            for round in 0..8 {
                let (baseline, candidate) = if round % 2 == 0 {
                    (
                        timed(owners, &lookups, &before),
                        timed(owners, &lookups, &after),
                    )
                } else {
                    let candidate = timed(owners, &lookups, &after);
                    (timed(owners, &lookups, &before), candidate)
                };
                println!("{owners},{positions},{missed},{round},500000,{baseline},{candidate}");
            }
        }
    }
}
