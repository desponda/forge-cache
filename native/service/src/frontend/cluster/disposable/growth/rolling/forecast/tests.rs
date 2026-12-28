use super::super::super::Identity;
use super::*;
use crate::cas_dir::Dir;

#[test]
fn width_forecast_counts_displaced_homes_without_changing_the_prepared_writer() -> Result<()> {
    let base = Arc::new(Placement::initial(8)?);
    for (first, loss) in [(16, 5176), (11, 7525)] {
        let (already_unreachable, steps) = project(base.clone(), &[8], &[first, 19])?;
        assert_eq!(already_unreachable, 0);
        assert_eq!(steps[0]["active"]["initial_home_unreachable_buckets"], 0);
        assert_eq!(steps[1]["prepared"]["writer_changed_buckets"], 0);
        for phase in ["prepared", "active"] {
            assert_eq!(steps[1][phase]["initial_home_unreachable_buckets"], loss);
            assert_eq!(steps[1][phase]["prior_home_removed_buckets"], loss);
        }
    }

    // Fixed #297 witnesses from the independent bucket oracle.
    let start = Paths::initial(base.clone());
    let previous = Paths::replay(base.clone(), &[8, 16], false)?;
    let prepared = Paths::replay(base.clone(), &[8, 16, 19], true)?;
    let active = prepared.activate_wide_append(16).unwrap();
    for (bucket, previous_homes, prepared_homes, active_homes) in [
        (24763u16, [11, 3], [11, 18], [18, 11]),
        (22299u16, [11, 3], [11, 3], [11, 3]),
    ] {
        let mut key = [0; 32];
        key[..2].copy_from_slice(&bucket.to_le_bytes());
        assert_eq!(start.index(&key), 3);
        for (paths, expected) in [
            (&previous, previous_homes),
            (&prepared, prepared_homes),
            (&active, active_homes),
        ] {
            assert!(
                std::iter::once(paths.index(&key))
                    .chain(paths.alternatives(&key))
                    .eq(expected)
            );
        }
    }
    Ok(())
}

#[test]
fn forecast_accepts_only_bounded_legal_future_widths() -> Result<()> {
    assert_eq!(requested("16,19", 8)?, [16, 19]);
    assert_eq!(requested("1024", 1016)?, [1024]);
    for raw in ["", "8", "17", "16,16", "16,25", "09", "9,10,11", "9,"] {
        assert!(requested(raw, 8).is_err(), "{raw}");
    }
    assert!(requested("1025", 1024).is_err());
    let base = Arc::new(Placement::initial(8)?);
    let widths: Vec<_> = (8..=1016).step_by(8).collect();
    let (_, rows) = project(base, &widths, &[1024])?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["width"], 1024);
    assert!(
        rows[0]["active"]["writer_changed_buckets"]
            .as_u64()
            .unwrap()
            <= BUCKETS as u64
    );
    Ok(())
}

#[test]
fn exact_fleet_observation_refuses_partial_split_duplicate_and_stale_roots() -> Result<()> {
    let scratch = Dir::new();
    let map = Layout {
        profile: Profile::Standard,
        digest: [1; 32],
        blobs: vec![(19101, [2; 32])],
        actions: vec![(19201, [3; 32]), (19202, [4; 32])],
    };
    let roots = [scratch.0.join("root-a"), scratch.0.join("root-b")];
    for (root, local) in roots.iter().zip([[5; 32], [6; 32]]) {
        State::create_rolling(&map, root, &Identity { local, count: 2 })?;
        State::bind(&map, root, &format!("{},{}", hex([5; 32]), hex([6; 32])))?;
    }
    let mut rows = [
        Observation::read(&map, &roots[0])?,
        Observation::read(&map, &roots[1])?,
    ];
    let head = rows[0].epoch.id(&map, &rows[0].fleet);
    let raw = roots
        .each_ref()
        .map(|root| std::fs::read(root.join("head")).unwrap());
    assert_eq!(common(&map, head, &rows)?.generation, 0);
    assert!(common(&map, head, &rows[..1]).is_err());
    assert!(common(&map, [7; 32], &rows).is_err());
    assert_eq!(
        raw,
        roots
            .each_ref()
            .map(|root| std::fs::read(root.join("head")).unwrap())
    );

    let leader = &rows[0];
    let prepared = leader
        .epoch
        .append(&map, &leader.fleet, &format!("19102={}", hex([8; 32])))?;
    leader.state.commit(&map, &leader.epoch, &prepared)?;
    rows[0] = Observation::read(&map, &roots[0])?;
    assert!(common(&map, head, &rows).is_err());
    assert!(common(&map, prepared.id(&map, &rows[0].fleet), &rows).is_err());

    let duplicate = [
        Observation::read(&map, &roots[1])?,
        Observation::read(&map, &roots[1])?,
    ];
    assert!(common(&map, head, &duplicate).is_err());
    Ok(())
}
