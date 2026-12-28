//! Sort dispatch by owner while keeping encounter order within each group.
use std::collections::BTreeMap;

const SMALL_ROSTER: usize = 8;

pub(super) enum Groups {
    Dense(Vec<Vec<usize>>),
    Sparse {
        owners: usize,
        rows: BTreeMap<usize, Vec<usize>>,
    },
    One {
        owners: usize,
        slot: usize,
        positions: Vec<usize>,
    },
}

impl Groups {
    pub(super) fn new(owners: usize) -> Self {
        if owners <= SMALL_ROSTER {
            Self::Dense(vec![Vec::new(); owners])
        } else {
            Self::One {
                owners,
                slot: 0,
                positions: Vec::new(),
            }
        }
    }

    pub(super) fn assign(
        owners: usize,
        slot: impl Fn(&[u8; 32]) -> usize,
        mut entries: impl Iterator<Item = (usize, [u8; 32])>,
    ) -> Self {
        if owners <= SMALL_ROSTER {
            // A fully resident read consumes the input without yielding a miss.
            // Defer the dense allocation until there is an owner to contact.
            let Some((position, key)) = entries.next() else {
                return Self::One {
                    owners,
                    slot: 0,
                    positions: Vec::new(),
                };
            };
            let mut dense = vec![Vec::new(); owners];
            dense[slot(&key)].push(position);
            for (position, key) in entries {
                dense[slot(&key)].push(position);
            }
            return Self::Dense(dense);
        }

        let mut groups = Self::new(owners);
        for (position, key) in entries.by_ref() {
            groups.push(slot(&key), position);
            if matches!(groups, Self::Dense(_)) {
                break;
            }
        }
        if let Self::Dense(dense) = &mut groups {
            for (position, key) in entries {
                dense[slot(&key)].push(position);
            }
        }
        groups
    }

    pub(super) fn push(&mut self, slot: usize, position: usize) {
        match self {
            Self::Dense(dense) => dense[slot].push(position),
            Self::One {
                slot: first,
                positions,
                ..
            } if positions.is_empty() || *first == slot => {
                *first = slot;
                positions.push(position);
            }
            Self::One {
                owners,
                slot: first,
                positions,
            } => {
                let rows =
                    BTreeMap::from([(*first, std::mem::take(positions)), (slot, vec![position])]);
                *self = Self::Sparse {
                    owners: *owners,
                    rows,
                };
            }
            Self::Sparse { owners, rows } => {
                rows.entry(slot).or_default().push(position);
                // Switch only after observing enough distinct owners. This
                // keeps a dense allocation bounded by 8x touched groups.
                if rows.len() >= owners.div_ceil(8) {
                    let mut dense = vec![Vec::new(); *owners];
                    for (slot, positions) in std::mem::take(rows) {
                        dense[slot] = positions;
                    }
                    *self = Self::Dense(dense);
                }
            }
        }
    }

    pub(super) fn ordered(self) -> impl Iterator<Item = (usize, Vec<usize>)> {
        let (dense, sparse, one) = match self {
            Self::Dense(dense) => (dense, BTreeMap::new(), None),
            Self::Sparse { rows, .. } => (Vec::new(), rows, None),
            Self::One {
                slot, positions, ..
            } => {
                let one = (!positions.is_empty()).then_some((slot, positions));
                (Vec::new(), BTreeMap::new(), one)
            }
        };
        dense
            .into_iter()
            .enumerate()
            .filter(|(_, positions)| !positions.is_empty())
            .chain(sparse)
            .chain(one)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fully_resident_batch_consumes_every_position_without_owner_groups() {
        for owners in [1, 8] {
            let mut lookups = Vec::new();
            let entries = (0..4).filter_map(|position| {
                lookups.push(position);
                None
            });
            let groups = Groups::assign(owners, |_| panic!("resolved position routed"), entries);
            assert_eq!(lookups, [0, 1, 2, 3]);
            assert!(matches!(&groups, Groups::One { positions, .. } if positions.capacity() == 0));
            assert_eq!(groups.ordered().next(), None);
        }
    }

    #[test]
    fn dense_dispatch_requires_observed_distinct_slots() {
        let mut groups = Groups::new(64);
        for i in 0..4096 {
            groups.push(62, i);
        }
        assert!(matches!(groups, Groups::One { .. }));
        for slot in 50..56 {
            groups.push(slot, 0);
        }
        assert!(matches!(groups, Groups::Sparse { .. }));
        groups.push(40, 2);
        let Groups::Dense(rows) = groups else {
            panic!("eight distinct slots should select direct indexing");
        };
        assert_eq!(rows[40], [2]);
        assert!(rows[62].iter().copied().eq(0..4096));
        assert_eq!(
            rows.iter()
                .filter(|positions| !positions.is_empty())
                .count(),
            8
        );
    }

    #[test]
    fn ordered_groups_match_a_scan_for_sparse_and_dense_batches() {
        for owners in [1, 8, 9, 64, 1024] {
            for count in [0, 1, 8, 16, 4096] {
                for touched in [1, owners] {
                    let entries: Vec<_> = (0..count)
                        .rev()
                        .map(|i| (i, owners - 1 - (37 * i % touched)))
                        .collect();
                    let expected: Vec<_> = (0..owners)
                        .filter_map(|owner| {
                            let positions: Vec<_> = entries
                                .iter()
                                .filter(|(_, slot)| *slot == owner)
                                .map(|(position, _)| *position)
                                .collect();
                            (!positions.is_empty()).then_some((owner, positions))
                        })
                        .collect();
                    let inputs = entries.iter().map(|&(position, owner)| {
                        let mut key = [0; 32];
                        key[..2].copy_from_slice(&(owner as u16).to_le_bytes());
                        (position, key)
                    });
                    let actual = Groups::assign(
                        owners,
                        |key| usize::from(u16::from_le_bytes([key[0], key[1]])),
                        inputs,
                    );
                    assert_eq!(actual.ordered().collect::<Vec<_>>(), expected);
                }
            }
        }
    }
}
