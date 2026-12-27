//! Owner attempts under a uniform bucket distribution. A miss visits
//! every historical home only when each probe permits fallback.
use super::{Placement, paths::Paths};
use std::{iter, sync::Arc};

const BUCKETS: usize = 1 << 16;
type Histogram = [usize; 8];

struct Case {
    widths: &'static [usize],
    misses: Histogram,
    prepared_original_hits: Histogram,
}

// Index zero counts paths with one probe. Goldens were computed separately
// by ranking each old owner's buckets with a complete sort at each append.
const CASES: [Case; 3] = [
    Case {
        widths: &[1, 2, 4, 5],
        misses: [13_108, 29_527, 19_587, 3_314, 0, 0, 0, 0],
        prepared_original_hits: [16_384, 26_251, 19_587, 3_314, 0, 0, 0, 0],
    },
    Case {
        widths: &[1, 2, 3, 4, 5, 6, 7, 8],
        misses: [8_192, 21_281, 21_277, 11_020, 3_203, 506, 56, 1],
        prepared_original_hits: [9_363, 20_110, 21_277, 11_020, 3_203, 506, 56, 1],
    },
    Case {
        widths: &[2, 4, 8],
        misses: [16_384, 32_768, 16_384, 0, 0, 0, 0, 0],
        prepared_original_hits: [32_768, 16_384, 16_384, 0, 0, 0, 0, 0],
    },
];

#[test]
fn rolling_path_cost_covers_every_bucket_in_active_and_prepared_views() {
    for case in CASES {
        let base = Arc::new(Placement::initial(case.widths[0]).unwrap());
        let mut placements = vec![base.clone()];
        // Replay individual appends, retaining only placements that
        // could accept writes. Intermediate widths of one append group
        // never contribute a historical home.
        for &width in &case.widths[1..] {
            let mut next = placements.last().unwrap().append(1).unwrap();
            while next.weights().len() < width {
                next = next.append(1).unwrap();
            }
            placements.push(Arc::new(next));
        }

        for preparing in [false, true] {
            let paths = Paths::replay(base.clone(), case.widths, preparing).unwrap();
            let primary = &placements[placements.len() - 1 - usize::from(preparing)];
            let mut misses = [0; 8];
            let mut original_hits = [0; 8];
            for id in 0..=u16::MAX {
                let bucket = usize::from(id);
                let mut key = [0; 32];
                key[..2].copy_from_slice(&id.to_le_bytes());
                let original = usize::from(base.buckets()[bucket]);
                let mut order = [0; 8];
                order[0] = usize::from(primary.buckets()[bucket]);
                let mut len = 1;
                // The oracle walks committed writer history in reverse
                // chronology with an explicit uniqueness check.
                for placement in placements.iter().rev() {
                    let slot = usize::from(placement.buckets()[bucket]);
                    if !order[..len].contains(&slot) {
                        order[len] = slot;
                        len += 1;
                    }
                }

                let mut probes =
                    iter::once(paths.writes.route(&key)).chain(paths.alternatives(&key));
                for (attempt, &slot) in order[..len].iter().enumerate() {
                    assert_eq!(
                        probes.next(),
                        Some(slot),
                        "widths {:?}, preparing={preparing}, bucket {id}, probe {}",
                        case.widths,
                        attempt + 1
                    );
                    if slot == original {
                        original_hits[attempt] += 1;
                    }
                }
                assert_eq!(probes.next(), None, "extra fallback for bucket {id}");
                misses[len - 1] += 1;
            }
            assert_eq!(misses.iter().sum::<usize>(), BUCKETS);
            assert_eq!(original_hits.iter().sum::<usize>(), BUCKETS);
            assert_eq!(misses, case.misses, "widths {:?}", case.widths);
            assert_eq!(
                original_hits,
                if preparing {
                    case.prepared_original_hits
                } else {
                    case.misses
                },
                "widths {:?}, preparing={preparing}",
                case.widths
            );
        }
    }
}
