//! Comparison against the independent external acceptance model.
use super::super::switch::Routes;
use super::{Paths, Placement};
use std::sync::Arc;

#[path = "../../../../../../tests/disposable_edges/rolling_scale/model.rs"]
mod model;

#[test]
fn rolling_scale_matches_independent_routes_at_every_bucket() {
    let linear = (8..=1024).collect::<Vec<_>>();
    let batched = [2, 8, 9]
        .into_iter()
        .chain((17..=1017).step_by(8))
        .chain([1024])
        .collect::<Vec<_>>();
    let crossing = [2, 9, 16, 23];
    for (widths, checked) in [
        (&linear[..], &[9, 16, 256, 1024][..]),
        (&batched[..], &[9, 17, 257, 1024][..]),
        (&crossing[..], &[9, 16, 23][..]),
    ] {
        model::walk(widths, |width, expected| {
            if !checked.contains(&width) {
                return;
            }
            let end = widths.iter().position(|&n| n == width).unwrap();
            let base = Arc::new(Placement::initial(widths[0]).unwrap());
            for (preparing, table) in [(true, &expected.prepared), (false, &expected.active)] {
                let routes = Routes {
                    owners: [].into(),
                    paths: Paths::replay(base.clone(), &widths[..=end], preparing).unwrap_or_else(
                        |error| panic!("width {width} prepared={preparing}: {error}"),
                    ),
                    blocked_write: None,
                };
                for (i, &(writer, other)) in table.iter().enumerate() {
                    let mut key = [0; 32];
                    key[..2].copy_from_slice(&(i as u16).to_le_bytes());
                    assert_eq!(
                        routes.index(&key),
                        usize::from(writer),
                        "width={width} bucket={i} prepared={preparing}"
                    );
                    assert!(
                        routes.other_slots(&key).eq(other.map(usize::from)),
                        "width={width} bucket={i} prepared={preparing}"
                    );
                }
            }
        });
    }

    let base = Arc::new(Placement::initial(8).unwrap());
    for invalid in [&[8, 9, 9][..], &[8, 10, 9], &[8, 17], &[8, 1025]] {
        assert!(
            Paths::replay(base.clone(), invalid, false).is_err(),
            "{invalid:?}"
        );
    }
}

#[test]
fn rolling_scale_oracle_covers_every_bucket_to_1024() {
    use model::{BUCKETS, cut, quota, walk};
    for widths in [
        (8..=1024).collect::<Vec<_>>(),
        std::iter::once(2).chain((8..=1024).step_by(8)).collect(),
        std::iter::once(2)
            .chain((9..=1017).step_by(8))
            .chain([1024])
            .collect(),
    ] {
        let mut current = widths[0];
        let mut actual = (0..BUCKETS)
            .map(|bucket| vec![(bucket % current) as u16])
            .collect::<Vec<_>>();
        walk(&widths, |width, cut| {
            let mut counts = vec![0; width];
            for (bucket, history) in actual.iter_mut().enumerate() {
                let (first, fallback) = cut.active[bucket];
                counts[usize::from(first)] += 1;
                let old = *history.last().unwrap();
                if first != old {
                    assert!((current..width).contains(&usize::from(first)));
                    assert_eq!(cut.prepared[bucket], (old, Some(first)));
                    assert_ne!(history.last(), Some(&first));
                    history.push(first);
                } else {
                    assert_eq!(cut.prepared[bucket], cut.active[bucket]);
                }
                assert_eq!(fallback, history.iter().rev().nth(1).copied());
            }
            assert_eq!(
                counts,
                (0..width)
                    .map(|slot| quota(width, slot))
                    .collect::<Vec<_>>()
            );
            current = width;
        });
        assert_eq!(current, 1024);
    }
    let witness = cut(&[2, 8, 9]);
    assert!(
        witness
            .active
            .iter()
            .any(|&(first, old)| first == 8 && old.is_some_and(|slot| slot >= 2))
    );
}
