use super::*;
use crate::cas_dir::Dir;
use forge_service::store::{ReplacementIntent, ReplacementPhase};
use std::fs;

const BASE: [Ports; 1] = [[9101, 9102, 9103]];
const ADDED: Ports = [9201, 9202, 9203];
const CANDIDATE: [u8; 32] = [17; 32];
const TICKET: ([u8; 32], u64) = ([41; 32], 11);

fn members() -> Members {
    Members {
        generation: 8,
        ids: (1..=6).map(|id| [id; 32]).collect(),
        added: vec![(ADDED, 2)],
    }
}

fn staged(dir: &Dir, old: &Members) -> (Store, ReplacementIntent) {
    old.publish(&dir.0, &BASE).unwrap();
    let mut store = Store::open(&dir.0, 4096, 16, 16).unwrap();
    old.accept(&BASE, &mut store).unwrap();
    let intent = ReplacementIntent {
        id: 1,
        plan: old.replacement_plan(&BASE, 1, 1, CANDIDATE).unwrap(),
    };
    store.begin_replacement(intent).unwrap();
    store.queue_repairs(&[TICKET]).unwrap();
    (store, intent)
}

#[test]
fn authority_replacement_plan_binds_the_same_slot_and_every_other_identity() {
    let old = members();
    let plan = old.replacement_plan(&BASE, 1, 1, CANDIDATE).unwrap();
    assert_eq!(plan.port, 9202);
    assert_eq!(plan.members, [[4; 32], [5; 32], [6; 32]]);
    assert!(old.replacement_plan(&BASE, 1, 1, [1; 32]).is_err());
    assert!(old.replacement_plan(&BASE, 2, 0, CANDIDATE).is_err());
    assert!(old.replacement_plan(&BASE, 1, 3, CANDIDATE).is_err());
    assert_eq!(old.replacement_receipt(&BASE, plan).unwrap(), plan.current);

    let mut next = old.clone();
    next.generation += 1;
    next.ids[4] = CANDIDATE;
    assert_eq!(next.replacement_receipt(&BASE, plan).unwrap(), plan.next);
    for bad in [
        ReplacementPlan { port: 9501, ..plan },
        ReplacementPlan {
            members: [[33; 32], [5; 32], [6; 32]],
            ..plan
        },
        ReplacementPlan {
            members: [[4; 32], [33; 32], [6; 32]],
            ..plan
        },
        ReplacementPlan {
            candidate: [34; 32],
            ..plan
        },
    ] {
        assert!(next.replacement_receipt(&BASE, bad).is_err());
    }
    next.ids[3] = [42; 32];
    assert!(next.replacement_receipt(&BASE, plan).is_err());
}

#[test]
fn authority_replacement_refuses_partial_membership_then_finalizes_the_exact_successor() {
    let dir = Dir::new();
    let old = members();
    let (mut store, intent) = staged(&dir, &old);
    let prepared = store.prepare_replacement(intent).unwrap();
    drop(store);

    let mut next = old.clone();
    next.generation += 1;
    next.ids[4] = CANDIDATE;
    let bytes = next.encode(&BASE).unwrap();
    fs::write(dir.0.join("members.v1"), &bytes[..bytes.len() - 1]).unwrap();
    assert!(Members::snapshot(&dir.0, &BASE).is_err());
    let mut store = Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
    assert_eq!(store.replacement_state().unwrap().active, Some(prepared));
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some(intent.plan.current)
    );

    next.publish(&dir.0, &BASE).unwrap();
    let next = Members::snapshot(&dir.0, &BASE).unwrap();
    assert!(reopen_authority(&mut store, &next, &BASE, false, true).is_err());
    assert!(reopen_authority(&mut store, &next, &BASE, true, false).is_err());
    assert_eq!(store.replacement_state().unwrap().active, Some(prepared));
    reopen_authority(&mut store, &next, &BASE, true, true).unwrap();
    assert_eq!(store.placement_receipt().unwrap(), Some(intent.plan.next));
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET]);
    assert!(reopen_authority(&mut store, &old, &BASE, true, true).is_err());
    drop(store);

    let mut store = Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
    reopen_authority(&mut store, &next, &BASE, true, true).unwrap();
    let status = store.replacement_state().unwrap();
    assert_eq!(status.active, None);
    assert_eq!(status.last.unwrap().phase, ReplacementPhase::Committed);
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET]);
}

#[test]
fn authority_replacement_reopens_neither_uncertified_successor_nor_unmasked_predecessor() {
    let dir = Dir::new();
    let old = members();
    let (mut store, intent) = staged(&dir, &old);
    let mut next = old.clone();
    next.generation += 1;
    next.ids[4] = CANDIDATE;
    assert!(reopen_authority(&mut store, &next, &BASE, true, true).is_err());
    store.prepare_replacement(intent).unwrap();
    let published = Members::snapshot(&dir.0, &BASE).unwrap();
    let masked = reopen_authority(&mut store, &published, &BASE, true, true)
        .unwrap()
        .unwrap();
    assert_eq!(masked.intent, intent);
    assert_eq!(masked.phase, ReplacementPhase::Abandoned);
    assert_eq!(store.replacement_state().unwrap().active, Some(masked));
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some(intent.plan.current)
    );
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET]);
    assert!(reopen_authority(&mut store, &next, &BASE, true, true).is_err());
}

#[test]
fn replacement_mask_excludes_prepared_growth_in_both_orders() {
    let old = members();
    let dir = Dir::new();
    let (mut store, intent) = staged(&dir, &old);
    let current = intent.plan.current;
    let growth = (current.0 + 1, [99; 32]);
    assert!(store.prepare_placement(current, growth).is_err());
    assert_eq!(store.placement_receipt().unwrap(), Some(current));

    let other = Dir::new();
    let mut store = Store::open(&other.0, 4096, 16, 16).unwrap();
    old.accept(&BASE, &mut store).unwrap();
    store.prepare_placement(current, growth).unwrap();
    assert!(store.begin_replacement(intent).is_err());
    assert!(store.replacement_state().unwrap().active.is_none());
}

#[tokio::test]
async fn replacement_mask_preserves_all_committed_pins_and_other_groups() {
    let dir = Dir::new();
    let old = members();
    let (mut store, intent) = staged(&dir, &old);
    let record = reopen_authority(&mut store, &old, &BASE, true, true)
        .unwrap()
        .unwrap();
    assert_eq!(record.intent, intent);
    let plan = record.intent.plan;
    let peers = old
        .connect_masked(
            &BASE,
            Some((usize::from(plan.group), usize::from(plan.slot))),
        )
        .unwrap();
    for (index, (peer, id)) in peers.iter().flatten().zip(&old.ids).enumerate() {
        assert_eq!(peer.replica, Some(crate::incoming::member_header(id)));
        assert_eq!(peer.owner.is_masked(), index == 4);
    }
    let error = match peers[1][1].unary_channel() {
        Err(error) => error,
        Ok(_) => panic!("masked transport provided an outbound channel"),
    };
    assert_eq!(error.code(), tonic::Code::Unavailable);
}
