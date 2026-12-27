//! Placement v1. Replay the original group count and ordered weight appends.
//! The final weights alone do not identify a layout.
use std::io;

const BUCKETS: usize = 1 << 16;
pub(super) const MAX_GROUPS: usize = 8;

pub(crate) struct Placement {
    weights: Vec<u16>,
    buckets: Vec<u8>,
}

impl Placement {
    pub(crate) fn initial(groups: usize) -> io::Result<Self> {
        if !matches!(groups, 1 | 2 | 4 | 8) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected 1, 2, 4 or 8 initial groups",
            ));
        }
        Ok(Self {
            weights: vec![1; groups],
            buckets: (0..BUCKETS).map(|i| (i % groups) as u8).collect(),
        })
    }

    pub(crate) fn route(&self, key: &[u8; 32]) -> usize {
        let bucket = u16::from_le_bytes([key[0], key[1]]);
        usize::from(self.buckets[usize::from(bucket)])
    }

    pub(crate) fn weights(&self) -> &[u16] {
        &self.weights
    }

    pub(crate) fn buckets(&self) -> &[u8] {
        &self.buckets
    }

    pub(crate) fn append(&self, weight: u16) -> io::Result<Self> {
        if self.weights.len() == MAX_GROUPS || !(1..=256).contains(&weight) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected at most 8 groups with weights 1..=256",
            ));
        }
        let groups = self.weights.len();
        let weights: Vec<_> = self.weights.iter().copied().chain([weight]).collect();
        let target = quotas(&weights);
        let current = quotas(&self.weights);
        let mut buckets = self.buckets.clone();

        // Each old group occupies one contiguous slice of scratch. Its exact
        // length follows from the previous placement's D'Hondt allocation.
        let mut ends = [0; MAX_GROUPS];
        let mut start = 0;
        for (end, &count) in ends.iter_mut().zip(&current[..groups]) {
            *end = start;
            start += count;
        }
        let mut ids: Vec<u16> = if groups == 1 {
            ends[0] = BUCKETS;
            (0..=u16::MAX).collect()
        } else if let Some(dense) = current.iter().position(|&count| count >= BUCKETS * 7 / 8) {
            // Pack the sparse groups into the prefix. A swap only touches
            // IDs we have already visited, so no second dense pass is needed.
            let mut ids: Vec<_> = (0..=u16::MAX).collect();
            let mut next = 0;
            for (id, &group) in self.buckets.iter().enumerate() {
                if usize::from(group) != dense {
                    ids.swap(next, id);
                    next += 1;
                }
            }
            let (prefix, suffix) = ids.split_at_mut(next);
            if groups > 2 {
                prefix.sort_unstable_by_key(|&id| self.buckets[usize::from(id)]);
            }
            move_buckets(suffix, target[dense], groups, &mut buckets);
            let mut start = 0;
            for (group, &count) in current[..groups].iter().enumerate() {
                if group != dense {
                    move_buckets(
                        &mut prefix[start..start + count],
                        target[group],
                        groups,
                        &mut buckets,
                    );
                    start += count;
                }
            }
            return Ok(Self { weights, buckets });
        } else {
            let mut ids = vec![0; BUCKETS];
            for (id, &group) in self.buckets.iter().enumerate() {
                let end = &mut ends[usize::from(group)];
                ids[*end] = id as u16;
                *end += 1;
            }
            ids
        };

        let mut start = 0;
        for (&end, &keep) in ends[..groups].iter().zip(&target) {
            move_buckets(&mut ids[start..end], keep, groups, &mut buckets);
            start = end;
        }
        Ok(Self { weights, buckets })
    }
}

fn move_buckets(ids: &mut [u16], keep: usize, groups: usize, buckets: &mut [u8]) {
    if keep < ids.len() {
        // Keep the lowest ranks in each old group. Ranks are unique,
        // so selection order and the library's pivot choice do not matter.
        ids.select_nth_unstable_by_key(keep, |&i| rank(groups + 1, i));
        for &id in &ids[keep..] {
            buckets[usize::from(id)] = groups as u8;
        }
    }
}

// D'Hondt selects the highest BUCKETS priorities weight / k, k = 1, 2, ...
// Ties favor earlier groups. A new sequence can only displace old winners.
// All priorities >= total / BUCKETS fit, so start at proportional floors
// and award fewer than eight leftovers by exact integer comparisons.
fn quotas(weights: &[u16]) -> [usize; MAX_GROUPS] {
    let total: usize = weights.iter().copied().map(usize::from).sum();
    let mut counts = [0; MAX_GROUPS];
    for (count, &weight) in counts.iter_mut().zip(weights) {
        *count = BUCKETS * usize::from(weight) / total;
    }
    for _ in counts.iter().sum::<usize>()..BUCKETS {
        let mut best = 0;
        for i in 1..weights.len() {
            if usize::from(weights[i]) * (counts[best] + 1)
                > usize::from(weights[best]) * (counts[i] + 1)
            {
                best = i;
            }
        }
        counts[best] += 1;
    }
    counts
}

// One SplitMix64 step. The group count salts each growth event.
fn rank(groups: usize, id: u16) -> u64 {
    let seed = ((groups as u64) << 32) | u64::from(id);
    mix(seed)
}

fn mix(seed: u64) -> u64 {
    let mut z = seed.wrapping_add(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_routes_and_limits() {
        for groups in [1, 2, 4, 8] {
            let p = Placement::initial(groups).unwrap();
            for id in 0..=u16::MAX {
                let mut key = [0; 32];
                key[..2].copy_from_slice(&id.to_le_bytes());
                assert_eq!(p.route(&key), usize::from(key[0]) % groups);
            }
        }
        for groups in [0, 3, 5, 6, 7, 9, usize::MAX] {
            assert!(Placement::initial(groups).is_err());
        }
        let p = Placement::initial(2).unwrap();
        for weight in [0, 257, u16::MAX] {
            assert!(p.append(weight).is_err());
        }
        assert!(Placement::initial(8).unwrap().append(1).is_err());
    }

    #[test]
    fn exact_growth_and_replay() {
        for sequence in [[1; 6], [2, 1, 3, 2, 1, 1], [256, 256, 1, 255, 256, 1]] {
            let mut p = Placement::initial(2).unwrap();
            for weight in sequence {
                let next = p.append(weight).unwrap();
                let mut counts = vec![0; next.weights().len()];
                for (id, (&a, &b)) in p.buckets().iter().zip(next.buckets()).enumerate() {
                    let mut key = [0; 32];
                    key[..2].copy_from_slice(&(id as u16).to_le_bytes());
                    assert_eq!(next.route(&key), usize::from(b));
                    assert!(a == b || usize::from(b) == p.weights().len());
                    counts[usize::from(b)] += 1;
                }
                assert_eq!(counts, quotas(next.weights())[..counts.len()]);
                p = next;
            }
            let replay = sequence
                .into_iter()
                .try_fold(Placement::initial(2).unwrap(), |p, w| p.append(w))
                .unwrap();
            assert_eq!(p.buckets(), replay.buckets());
        }
    }

    #[test]
    fn append_matches_full_priority_and_rank_order() {
        let histories: &[(usize, &[u16])] = &[
            (1, &[1; 7]),
            (1, &[256, 1, 255, 1, 256, 1, 1]),
            (1, &[1, 256, 1, 1, 1, 1, 1]),
            (1, &[7, 1, 255, 255, 2, 1, 1]),
            (1, &[8, 1, 1, 16, 2, 127, 3]),
            (2, &[1; 6]),
            (2, &[256, 255, 1, 2, 128, 1]),
            (4, &[256, 1, 256, 1]),
        ];
        for &(initial, history) in histories {
            let mut actual = Placement::initial(initial).unwrap();
            let mut expected = actual.buckets().to_vec();
            let mut weights: Vec<usize> = vec![1; initial];
            for &weight in history {
                weights.push(usize::from(weight));
                let mut seats = vec![0; weights.len()];
                // Award each seat separately, including exact ties.
                for _ in 0..BUCKETS {
                    let winner = (0..weights.len())
                        .reduce(|a, b| {
                            if weights[b] * (seats[a] + 1) > weights[a] * (seats[b] + 1) {
                                b
                            } else {
                                a
                            }
                        })
                        .unwrap();
                    seats[winner] += 1;
                }

                let new_group = weights.len() - 1;
                for (group, &keep) in seats[..new_group].iter().enumerate() {
                    let mut ids: Vec<_> = (0..=u16::MAX)
                        .filter(|&id| usize::from(expected[usize::from(id)]) == group)
                        .collect();
                    ids.sort_unstable_by_key(|&id| rank(weights.len(), id));
                    for &id in &ids[keep..] {
                        expected[usize::from(id)] = new_group as u8;
                    }
                }
                actual = actual.append(weight).unwrap();
                assert_eq!(
                    actual.buckets(),
                    expected,
                    "initial={initial} weights={weights:?}"
                );
            }
        }
    }

    #[test]
    fn synthetic_growth_v1() {
        // Uniform digest prefixes and independent synthetic blob lengths.
        let current = Placement::initial(2).unwrap();
        let next = current.append(1).unwrap();
        let mut totals = [0u64; 3];
        let mut bytes = [0u64; 3];
        for n in 0..1u64 << 20 {
            let mut key = [0u8; 32];
            key[..8].copy_from_slice(&mix(2 * n).to_le_bytes());
            let size = match mix(2 * n + 1) % 100 {
                0 => 4 << 20,
                1..=9 => 128 << 10,
                _ => 4 << 10,
            };
            let old = current.route(&key);
            let new = next.route(&key);
            let modulo = usize::from(key[0]) % 3;
            for (i, include) in [true, old != new, old != modulo].into_iter().enumerate() {
                if include {
                    totals[i] += 1;
                    bytes[i] += size;
                }
            }
        }
        println!("growth-v1 total/table/modulo objects={totals:?} bytes={bytes:?}");
        assert!(totals[1] < totals[2] && bytes[1] < bytes[2]);
    }

    #[test]
    fn weighted_layout_golden() {
        // FNV-1a over all buckets. Independent reference awards every
        // seat individually with rational priorities and fully sorts ranks.
        let mut p = Placement::initial(2).unwrap();
        for (weight, expected) in [
            (2, 0xb6558d1f74b01ff9),
            (1, 0x6e45e11a9d6cac95),
            (3, 0x127aabc3a1814b49),
            (2, 0xf9690fc2e2a41c7d),
            (1, 0x37993bea6d840492),
            (1, 0x5dd86b320546f3ab),
        ] {
            p = p.append(weight).unwrap();
            let hash = p.buckets().iter().fold(0xcbf29ce484222325u64, |h, &v| {
                (h ^ u64::from(v)).wrapping_mul(0x100000001b3)
            });
            assert_eq!(hash, expected);
        }
    }
}
