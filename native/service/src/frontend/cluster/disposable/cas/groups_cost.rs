//! Standalone bounded grouping microbenchmark. See docs/DISPOSABLE_BATCH_GROUPING.md.
mod groups;

use groups::Groups;
use std::{
    hint::black_box,
    time::{Duration, Instant},
};

type Entry = (usize, [u8; 32]);

fn slot(key: &[u8; 32]) -> usize {
    usize::from(u16::from_le_bytes([key[0], key[1]]))
}

fn dense(owners: usize, entries: &[Entry]) -> impl Iterator<Item = (usize, Vec<usize>)> {
    // The original allocation and full membership scan.
    let mut groups = vec![Vec::new(); owners];
    for (position, key) in entries.iter().copied() {
        groups[slot(&key)].push(position);
    }
    groups
        .into_iter()
        .enumerate()
        .filter(|(_, positions)| !positions.is_empty())
}

fn touched(owners: usize, entries: &[Entry]) -> impl Iterator<Item = (usize, Vec<usize>)> {
    Groups::assign(owners, slot, entries.iter().copied()).ordered()
}

fn timed(
    owners: usize,
    entries: &[Entry],
    repetitions: usize,
    group: impl Fn(usize, &[Entry]) -> u64,
) -> Duration {
    let start = Instant::now();
    for _ in 0..repetitions {
        black_box(group(black_box(owners), black_box(entries)));
    }
    start.elapsed()
}

fn consume(groups: impl Iterator<Item = (usize, Vec<usize>)>) -> u64 {
    groups.fold(0_u64, |acc, (owner, positions)| {
        black_box(&positions);
        acc.wrapping_add(owner as u64 ^ positions.len() as u64)
    })
}

fn main() {
    println!("owners,entries,touched,iterations,baseline_ns,candidate_ns");
    for owners in [1, 8, 64, 1024] {
        for count in [1, 16, 256, 4096] {
            for width in [1, owners.min(count)] {
                let input: Vec<Entry> = (0..count)
                    .rev()
                    .map(|i| {
                        let owner = owners - 1 - (37 * i % width);
                        let mut key = [0; 32];
                        key[..2].copy_from_slice(&(owner as u16).to_le_bytes());
                        (i, key)
                    })
                    .collect();
                assert_eq!(
                    dense(owners, &input).collect::<Vec<_>>(),
                    touched(owners, &input).collect::<Vec<_>>()
                );
                let runs = 200_000 / count + 128;
                let baseline = |owners, entries: &[Entry]| consume(dense(owners, entries));
                let candidate = |owners, entries: &[Entry]| consume(touched(owners, entries));
                black_box(baseline(owners, &input));
                black_box(candidate(owners, &input));
                for round in 0..8 {
                    let (before, after) = if round % 2 == 0 {
                        (
                            timed(owners, &input, runs, baseline),
                            timed(owners, &input, runs, candidate),
                        )
                    } else {
                        let after = timed(owners, &input, runs, candidate);
                        (timed(owners, &input, runs, baseline), after)
                    };
                    println!(
                        "{owners},{count},{width},{runs},{},{}",
                        before.as_nanos(),
                        after.as_nanos()
                    );
                }
                if owners.min(count) == 1 {
                    break;
                }
            }
        }
    }
}
