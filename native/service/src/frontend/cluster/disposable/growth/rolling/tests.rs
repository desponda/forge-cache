use super::super::{Identity, WIDE_HEAD_BYTES};
use super::*;
use crate::cas_dir::Dir;
use std::fs;

#[test]
fn interrupted_wide_head_reopens_with_exact_compact_receipts() -> Result<()> {
    let scratch = Dir::new();
    let root = scratch.0.join("root");
    let map = Layout {
        profile: Profile::Standard,
        digest: [1; 32],
        blobs: vec![(19101, [2; 32])],
        actions: vec![(19201, [3; 32]), (19202, [4; 32])],
    };
    State::create_rolling(
        &map,
        &root,
        &Identity {
            local: [5; 32],
            count: 2,
        },
    )?;
    State::bind(&map, &root, &format!("{},{}", hex([5; 32]), hex([6; 32])))?;
    let state = State::open(&map, &root)?;
    let fleet = state.fleet().unwrap();
    let pending = root.join(".head.pending");
    for start in [10u8, 18, 26, 34] {
        let entries = (start..start + 8)
            .map(|i| format!("{}={}", 20000 + u16::from(i), hex([i; 32])))
            .collect::<Vec<_>>()
            .join(",");
        let (current, _) = state.current(&map)?;
        let prepared = current.append(&map, fleet, &entries)?;
        if start == 34 {
            fs::write(&pending, vec![0; WIDE_HEAD_BYTES + 1])?;
            assert!(state.commit(&map, &current, &prepared).is_err());
            assert_eq!(state.current(&map)?.0, current);
            assert!(pending.exists());
            // Simulate a torn, unpublished prefix of a valid long record.
            fs::write(&pending, &prepared.encode(&map, fleet)[..2100])?;
        }
        state.commit(&map, &current, &prepared)?;
        assert!(!pending.exists());
        let reopened = State::open(&map, &root)?;
        assert_eq!(reopened.current(&map)?.0, prepared);
        let control = Control {
            map: &map,
            path: &root,
            state: &reopened,
            fleet,
        };
        let mut reports = vec![];
        for &id in &fleet.roots {
            let receipt = control.receipt(&prepared, id);
            assert!(receipt.get("cas").is_none());
            assert_eq!(receipt["cas_count"], prepared.owners.len());
            let file = scratch.0.join(hex(id));
            let line = format!("{receipt}\n");
            assert!(line.len() <= 2048);
            fs::write(&file, line)?;
            reports.push(file.to_str().unwrap().to_owned());
        }
        let diagnostic = control.describe(&prepared, fleet.local, true);
        assert_eq!(diagnostic["head_sha256"], hex(prepared.id(&map, fleet)));
        let slots = diagnostic["cas"].as_array().unwrap();
        assert_eq!(slots.len(), prepared.owners.len());
        for (slot, &(port, pin)) in slots.iter().zip(&prepared.owners) {
            assert_eq!(*slot, format!("{port}={}", hex(pin)));
        }
        let head = hex(prepared.id(&map, fleet));
        control.require(&prepared, &head, &reports)?;
        let mut active = prepared.clone();
        active.prepared = false;
        assert!(control.require(&active, &head, &reports).is_err());
        let guard = state.guard(false)?;
        guard.try_lock_shared()?;
        assert!(reopened.commit(&map, &prepared, &active).is_err());
        drop(guard);
        reopened.commit(&map, &prepared, &active)?;
        assert_eq!(state.current(&map)?.0, active);
    }
    let head = root.join("head");
    assert!(fs::metadata(&head)?.len() > 2048);
    fs::write(head, vec![0; WIDE_HEAD_BYTES + 1])?;
    assert!(state.current(&map).is_err());
    Ok(())
}

#[tokio::test]
async fn wide_acknowledgments_require_a_still_eligible_pinned_destination() -> Result<()> {
    use super::super::{
        super::{Disposable, records::Records},
        Placement, Switch,
        paths::Paths,
    };
    use crate::{Cache, Store, api};
    use std::sync::Arc;
    use tonic::Code::{DataLoss, Ok as Success, Unavailable};
    let scratch = Dir::new();
    let members = (1..=10u8)
        .map(|i| (19000 + u16::from(i), [i; 32]))
        .collect::<Vec<_>>();
    let peers = switch::connect_members(&members, None, Profile::Standard)?;
    let growth = Arc::new(Switch::default());
    let edge = Disposable {
        owners: peers[..1].into(),
        placement: Arc::new(Placement::initial(1)?),
        actions: Records::Local(Cache::new(Store::open(&scratch.0, 4096, 8, 16)?)),
        growth: Some(growth.clone()),
        ram: None,
        handoff: None,
        local_verify: false,
        spool: None,
    };
    let original = edge.routes();
    let paths = Paths::replay(edge.placement.clone(), &[1, 9, 10], true)?;
    growth.install_roster(peers, paths, None)?;
    let current = edge.routes();
    // A reply from slot zero may cross two preparations. Distinguish
    // dropping that home from keeping it as the second read choice.
    let witness = |retained: bool| {
        let key = (0..=u16::MAX)
            .map(|i| {
                let mut key = [0; 32];
                key[..2].copy_from_slice(&i.to_le_bytes());
                key
            })
            .find(|key| current.index(key) != 0 && current.other_slots(key).eq([0]) == retained)
            .unwrap();
        api::batch_update_blobs_request::Request {
            digest: Some(api::Digest {
                hash: hex(key),
                size_bytes: 1,
            }),
            ..Default::default()
        }
    };
    let request = api::BatchUpdateBlobsRequest {
        requests: vec![witness(true), witness(false), witness(false)],
        ..Default::default()
    };
    let mut outcomes = [Success, Success, DataLoss];
    edge.fence_batch(&original, &request, &mut outcomes);
    assert_eq!(outcomes, [Success, Unavailable, DataLoss]);
    Ok(())
}

#[tokio::test]
async fn rolling_capacity_page_discards_observations_across_durable_prepare() -> Result<()> {
    let scratch = Dir::new();
    let file = scratch.0.join("layout");
    let root = scratch.0.join("root");
    use crate::wire::forge::migration::v1::{CapacityQuota, CapacityResponse};

    let member = |slot: u16| format!("{}={}", 19101 + slot, hex([10 + slot as u8; 32]));
    let sample = |slot: usize| {
        let used = 400 + slot as u64;
        CapacityResponse {
            committed_end_bytes: used,
            segment_writable: true,
            bytes: Some(CapacityQuota {
                used,
                limit: 4096,
                remaining: 4096 - used,
            }),
            objects: Some(CapacityQuota {
                used: 1,
                limit: 10,
                remaining: 9,
            }),
            parts: Some(CapacityQuota {
                used: 1,
                limit: 10,
                remaining: 9,
            }),
            ..Default::default()
        }
    };
    Layout::create_cycle(
        &file,
        &member(0),
        &format!("19201={},19202={}", hex([3; 32]), hex([4; 32])),
    )?;
    let map = Layout::load(&file)?;
    State::create_rolling(
        &map,
        &root,
        &Identity {
            local: [5; 32],
            count: 2,
        },
    )?;
    State::bind(&map, &root, &format!("{},{}", hex([5; 32]), hex([6; 32])))?;
    let state = State::open(&map, &root)?;
    let fleet = state.fleet().unwrap();
    let (genesis, _) = state.current(&map)?;
    let entries = (1..9).map(member).collect::<Vec<_>>().join(",");
    let prepared = genesis.append(&map, fleet, &entries)?;
    state.commit(&map, &genesis, &prepared)?;
    let mut active = prepared.clone();
    active.prepared = false;
    state.commit(&map, &prepared, &active)?;
    let head = hex(active.id(&map, fleet));
    let control = Control {
        map: &map,
        path: &file,
        state: &state,
        fleet,
    };

    for (epoch, head, start, message) in [
        (
            &active,
            "invalid".to_owned(),
            "0",
            "expected the current rolling CAS head",
        ),
        (
            &active,
            hex(genesis.id(&map, fleet)),
            "0",
            "expected the current rolling CAS head",
        ),
        (&active, head.clone(), "16", "invalid capacity page start"),
        (&prepared, head.clone(), "0", "requires an active"),
    ] {
        let error = control
            .capacity_page(epoch, &head, start, async |_, _| {
                panic!("invalid requests must refuse before probes");
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }

    let unobserved = state.guard(true)?;
    unobserved.try_lock_shared()?;
    assert!(matches!(
        state.guard(true)?.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    for (start, end) in [(0, 8), (8, 9)] {
        let page = control
            .capacity_page(
                &active,
                &head,
                &start.to_string(),
                async |peers, profile| {
                    assert!(matches!(profile, migration::Profile::Large));
                    assert_eq!(peers.len(), end - start);
                    for (slot, peer) in (start..end).zip(peers) {
                        assert_eq!(peer.owner.fixture_port(), 19101 + slot as u16);
                        let expected_pin = format!("cycle-v1.{}", hex([10 + slot as u8; 32]));
                        assert_eq!(
                            peer.replica.as_ref().unwrap().to_str().unwrap(),
                            expected_pin
                        );
                    }
                    Ok((start..end).map(|slot| Ok(sample(slot))).collect())
                },
            )
            .await?;
        assert_eq!(page["edge_adoption"], "unobserved");
        let rows = page["owners"].as_array().unwrap();
        assert_eq!(rows.len(), end - start);
        for (slot, row) in (start..end).zip(rows) {
            assert_eq!(row["slot"], slot);
            assert_eq!(row["status"], "ok");
            assert_eq!(row["capacity"]["bytes"]["used"], (400 + slot).to_string());
        }
    }
    drop(unobserved);

    let next = active.append(&map, fleet, &member(9))?;
    let drift = control
        .capacity_page(&active, &head, "8", async |peers, _| {
            assert_eq!(peers.len(), 1);
            // A successful nonzero sample becomes stale at the durable cut.
            state.commit(&map, &active, &next)?;
            Ok(vec![Ok(sample(8))])
        })
        .await
        .unwrap_err();
    assert!(
        drift
            .to_string()
            .contains("CAS roster changed during observation")
    );
    assert_eq!(State::open(&map, &root)?.current(&map)?.0, next);
    Ok(())
}

#[tokio::test]
async fn destination_check_validates_before_probing_and_rejects_drift() -> Result<()> {
    let scratch = Dir::new();
    let path = scratch.0.join("layout");
    let root = scratch.0.join("root");
    let member = |slot: u16| format!("{}={}", 19101 + slot, hex([10 + slot as u8; 32]));
    Layout::create_cycle(
        &path,
        &member(0),
        &format!("19201={},19202={}", hex([3; 32]), hex([4; 32])),
    )?;
    let map = Layout::load(&path)?;
    State::create_rolling(
        &map,
        &root,
        &Identity {
            local: [5; 32],
            count: 2,
        },
    )?;
    State::bind(&map, &root, &format!("{},{}", hex([5; 32]), hex([6; 32])))?;
    let state = State::open(&map, &root)?;
    let fleet = state.fleet().unwrap();
    let control = Control {
        map: &map,
        path: &path,
        state: &state,
        fleet,
    };
    let (current, _) = state.current(&map)?;
    let head = hex(current.id(&map, fleet));
    let entries = (1..9).map(member).collect::<Vec<_>>().join(",");
    let over_limit = (1..10).map(member).collect::<Vec<_>>().join(",");
    let prepared = current.append(&map, fleet, &entries)?;
    for (epoch, requested, tail) in [
        (&current, head.as_str(), ""),
        (&current, head.as_str(), over_limit.as_str()),
        (&current, head.as_str(), member(0).as_str()),
        (&current, "wrong-head", entries.as_str()),
        (&prepared, head.as_str(), entries.as_str()),
    ] {
        assert!(
            control
                .check_destinations(epoch, requested, tail, async |_, _, _| {
                    panic!("invalid destinations must refuse before probing");
                })
                .await
                .is_err()
        );
    }

    control
        .check_destinations(
            &current,
            &head,
            &entries,
            async |members, empty, profile| {
                assert_eq!(members, &prepared.owners[1..]);
                assert!(empty);
                assert!(matches!(profile, Profile::Cycle));
                Ok(())
            },
        )
        .await?;
    assert_eq!(state.current(&map)?.0, current);
    let refused = control
        .check_destinations(&current, &head, &entries, async |_, _, _| {
            Err("candidate refusal".into())
        })
        .await
        .unwrap_err();
    assert_eq!(refused.to_string(), "candidate refusal");
    assert_eq!(state.current(&map)?.0, current);

    let drifted = control
        .check_destinations(&current, &head, &entries, async |_, _, _| {
            state.commit(&map, &current, &prepared)
        })
        .await
        .unwrap_err();
    assert_eq!(drifted.to_string(), "CAS roster changed during observation");
    assert_eq!(state.current(&map)?.0, prepared);
    Ok(())
}
