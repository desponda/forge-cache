use super::*;
use crate::store::{
    cas_dir::Dir,
    failed_sync::{Timing, inject},
};
use std::sync::{Barrier, Mutex};

const OLD: Receipt = (8, [8; 32]);
const NEXT: Receipt = (9, [9; 32]);
const TICKET: (Key, u64) = ([41; 32], 17);
const LATER: (Key, u64) = ([42; 32], 19);

fn intent() -> ReplacementIntent {
    ReplacementIntent {
        id: 1,
        plan: ReplacementPlan {
            current: OLD,
            next: NEXT,
            group: 2,
            slot: 1,
            port: 9302,
            members: [[10; 32], [11; 32], [12; 32]],
            candidate: [20; 32],
        },
    }
}

fn seeded(dir: &Dir) -> Store {
    let mut store = Store::open(&dir.0, 4096, 8, 8).unwrap();
    store.accept_placement(OLD.0, OLD.1).unwrap();
    store.queue_repairs(&[TICKET]).unwrap();
    store
}

fn reopen(dir: &Dir) -> Store {
    Store::open_existing(&dir.0, 4096, 8, 8).unwrap()
}

#[test]
fn large_repair_authority_refuses_a_standard_candidate_before_fencing() {
    let dir = Dir::new();
    let open = |existing| Store::open_large_authority(&dir.0, 4096, 8, 8, existing).unwrap();
    let mut store = open(false);
    store.accept_placement(OLD.0, OLD.1).unwrap();
    store.queue_repairs(&[TICKET]).unwrap();
    assert!(store.check_replacement_start(intent()).is_err());
    assert!(store.begin_replacement(intent()).is_err());
    drop(store);
    let reopened = open(true);
    assert_eq!(reopened.placement_receipt().unwrap(), Some(OLD));
    assert!(reopened.replacement_state().unwrap().active.is_none());
    assert_eq!(reopened.pending_repairs(None).unwrap(), [TICKET]);
}

#[test]
fn action_volume_cannot_turn_into_an_owner_during_or_after_replacement() {
    for stage in 0..3 {
        let dir = Dir::new();
        let mut store = seeded(&dir);
        if stage > 0 {
            store.begin_replacement(intent()).unwrap();
        }
        if stage == 2 {
            store.prepare_replacement(intent()).unwrap();
            store.recover_replacement(NEXT).unwrap();
        }
        let before = store.replacement_state().unwrap();
        let receipt = store.placement_receipt().unwrap();
        assert!(
            store.ensure_member_id().is_err(),
            "assigned identity at stage {stage}"
        );
        assert_eq!(store.member_id().unwrap(), None);
        drop(store);
        let reopened = reopen(&dir);
        assert_eq!(reopened.replacement_state().unwrap(), before);
        assert_eq!(reopened.placement_receipt().unwrap(), receipt);
        assert_eq!(reopened.pending_repairs(None).unwrap(), [TICKET]);
    }
}

#[test]
fn replacement_transition_fences_growth_and_preserves_debt_across_abandon_and_resolution() {
    let dir = Dir::new();
    let mut store = seeded(&dir);
    let first = intent();
    store.prepare_placement(OLD, NEXT).unwrap();
    assert!(store.begin_replacement(first).is_err());
    store.resume_placement(OLD.0, OLD.1).unwrap();

    let started = store.begin_replacement(first).unwrap();
    assert_eq!(started.phase, ReplacementPhase::Copying);
    assert_eq!(store.begin_replacement(first).unwrap(), started);
    {
        let tx = store.db.begin_read().unwrap();
        assert_eq!(tx.open_table(RECEIPT).unwrap().len().unwrap(), 2);
    }
    let invalid = ReplacementIntent { id: 2, ..first };
    assert!(store.begin_replacement(invalid).is_err());
    assert!(store.accept_placement(OLD.0, OLD.1).is_err());
    assert!(store.accept_placement(NEXT.0, NEXT.1).is_err());
    assert!(store.prepare_placement(OLD, NEXT).is_err());
    assert!(store.resume_placement(OLD.0, OLD.1).is_err());
    assert!(store.complete_repairs(&[TICKET]).is_err());
    store.queue_repairs(&[LATER]).unwrap();
    assert!(store.recover_replacement(NEXT).is_err());
    assert_eq!(
        store.recover_replacement(OLD).unwrap(),
        Some(ReplacementRecovery::Masked(started))
    );

    let prepared = store.prepare_replacement(first).unwrap();
    assert_eq!(prepared.phase, ReplacementPhase::Prepared);
    assert_eq!(store.prepare_replacement(first).unwrap(), prepared);
    assert!(store.abandon_replacement(first, NEXT).is_err());
    assert!(store.recover_replacement((NEXT.0, [199; 32])).is_err());
    drop(store);

    let mut store = reopen(&dir);
    assert_eq!(store.replacement_state().unwrap().active, Some(prepared));
    let abandoned = ReplacementRecord {
        intent: first,
        phase: ReplacementPhase::Abandoned,
    };
    assert_eq!(
        store.recover_replacement(OLD).unwrap(),
        Some(ReplacementRecovery::Masked(abandoned))
    );
    assert_eq!(store.abandon_replacement(first, OLD).unwrap(), abandoned);
    assert!(store.prepare_replacement(first).is_err());
    assert!(store.recover_replacement(NEXT).is_err());
    assert!(store.complete_repair(TICKET.0, TICKET.1).is_err());
    assert!(store.finish_restoring_replacement(first, OLD).is_err());
    let restoring = store.resolve_abandoned_replacement(first, OLD).unwrap();
    assert_eq!(restoring.phase, ReplacementPhase::Restoring);
    assert_eq!(
        store.resolve_abandoned_replacement(first, OLD).unwrap(),
        restoring
    );
    assert_eq!(
        store.recover_replacement(OLD).unwrap(),
        Some(ReplacementRecovery::Masked(restoring))
    );
    assert!(store.recover_replacement(NEXT).is_err());
    assert!(store.complete_repair(TICKET.0, TICKET.1).is_err());
    assert!(store.finish_restoring_replacement(first, NEXT).is_err());
    let resolved = store.finish_restoring_replacement(first, OLD).unwrap();
    assert_eq!(resolved.phase, ReplacementPhase::Aborted);
    assert_eq!(
        store.finish_restoring_replacement(first, OLD).unwrap(),
        resolved
    );
    assert_eq!(store.begin_replacement(first).unwrap(), resolved);
    drop(store);

    let mut store = reopen(&dir);
    assert_eq!(store.placement_receipt().unwrap(), Some(OLD));
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET, LATER]);
    {
        let tx = store.db.begin_read().unwrap();
        assert_eq!(tx.open_table(RECEIPT).unwrap().len().unwrap(), 1);
    }
    let second = ReplacementIntent {
        id: 2,
        plan: ReplacementPlan {
            candidate: [21; 32],
            ..first.plan
        },
    };
    store.begin_replacement(second).unwrap();
    assert_eq!(store.replacement_state().unwrap().last, Some(resolved));
    store.prepare_replacement(second).unwrap();
    let published = ReplacementRecord {
        intent: second,
        phase: ReplacementPhase::Committed,
    };
    assert_eq!(
        store.recover_replacement(NEXT).unwrap(),
        Some(ReplacementRecovery::Published(published))
    );
    assert_eq!(store.begin_replacement(second).unwrap(), published);
    assert!(store.begin_replacement(first).is_err());
    assert!(store.resume_placement(OLD.0, OLD.1).is_err());
    drop(store);

    let mut store = reopen(&dir);
    assert_eq!(store.placement_receipt().unwrap(), Some(NEXT));
    assert_eq!(
        store.replacement_state().unwrap(),
        ReplacementState {
            active: None,
            last: Some(published)
        }
    );
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET, LATER]);
    store.prepare_placement(NEXT, (10, [15; 32])).unwrap();
}

#[test]
fn replacement_admission_rejects_stale_receipts_invalid_pins_and_concurrent_intents() {
    let dir = Dir::new();
    let mut store = seeded(&dir);
    let first = intent();
    for plan in [
        ReplacementPlan {
            current: (7, [50; 32]),
            next: OLD,
            ..first.plan
        },
        ReplacementPlan {
            candidate: first.plan.members[1],
            ..first.plan
        },
        ReplacementPlan {
            slot: 3,
            ..first.plan
        },
    ] {
        assert!(
            store
                .begin_replacement(ReplacementIntent { plan, ..first })
                .is_err()
        );
    }
    assert_eq!(
        store.replacement_state().unwrap(),
        ReplacementState::default()
    );
    let competing = ReplacementIntent {
        plan: ReplacementPlan {
            candidate: [30; 32],
            next: (9, [39; 32]),
            ..first.plan
        },
        ..first
    };
    let store = Mutex::new(store);
    let barrier = Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let (store, barrier) = (&store, &barrier);
        [first, competing]
            .map(|intent| {
                scope.spawn(move || {
                    barrier.wait();
                    store.lock().unwrap().begin_replacement(intent)
                })
            })
            .map(|join| join.join().unwrap())
    });
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        store
            .into_inner()
            .unwrap()
            .replacement_state()
            .unwrap()
            .active,
        results.into_iter().find_map(Result::ok)
    );
}

#[test]
fn replacement_restart_refuses_torn_records_missing_intents_and_mismatched_prepares() {
    for damage in 0..6 {
        let dir = Dir::new();
        let mut store = seeded(&dir);
        let record = store.begin_replacement(intent()).unwrap();
        let mut tx = store.db.begin_write().unwrap();
        tx.set_durability(Durability::Immediate);
        match damage {
            0 => {
                tx.delete_table(REPLACEMENTS).unwrap();
            }
            1 => {
                tx.open_table(RECEIPT).unwrap().remove(1).unwrap();
            }
            2 => {
                let mut bytes = encode(record);
                bytes.pop();
                tx.open_table(REPLACEMENTS)
                    .unwrap()
                    .insert(ACTIVE, bytes.as_slice())
                    .unwrap();
            }
            3 => {
                Pending {
                    current: OLD,
                    next: NEXT,
                }
                .stage(&tx)
                .unwrap();
            }
            4 => {
                let mut bytes = encode(record);
                bytes[MAGIC.len()] = 7;
                let body = bytes.len() - 32;
                let seal = digest(&bytes[..body]);
                bytes[body..].copy_from_slice(&seal);
                tx.open_table(REPLACEMENTS)
                    .unwrap()
                    .insert(ACTIVE, bytes.as_slice())
                    .unwrap();
            }
            _ => {
                tx.delete_table(CANDIDATES).unwrap();
            }
        }
        tx.commit().unwrap();
        drop(store);
        assert!(
            matches!(Store::open_existing(&dir.0, 4096, 8, 8), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
    }
}

#[test]
fn replacement_sync_error_keeps_receipt_intent_and_tickets_in_one_revision() {
    use ReplacementPhase::{Abandoned, Aborted, Committed, Copying, Prepared, Restoring};

    for timing in [Timing::Before, Timing::After] {
        for next in [Copying, Prepared, Abandoned, Restoring, Aborted, Committed] {
            let dir = Dir::new();
            let mut store = seeded(&dir);
            let plan = intent();
            if next != Copying {
                store.begin_replacement(plan).unwrap();
            }
            if matches!(next, Abandoned | Restoring | Aborted | Committed) {
                store.prepare_replacement(plan).unwrap();
            }
            if matches!(next, Restoring | Aborted) {
                store.abandon_replacement(plan, OLD).unwrap();
            }
            if next == Aborted {
                store.resolve_abandoned_replacement(plan, OLD).unwrap();
            }
            let before = store.replacement_state().unwrap();
            let fault = inject(&mut store, &dir.0);
            fault.arm(1, timing);
            let result = match next {
                Copying => store.begin_replacement(plan).map(|_| ()),
                Prepared => store.prepare_replacement(plan).map(|_| ()),
                Abandoned => store.abandon_replacement(plan, OLD).map(|_| ()),
                Restoring => store.resolve_abandoned_replacement(plan, OLD).map(|_| ()),
                Aborted => store.finish_restoring_replacement(plan, OLD).map(|_| ()),
                Committed => store.recover_replacement(NEXT).map(|_| ()),
            };
            assert!(result.is_err(), "{next:?}");
            assert!(fault.fired());
            assert!(store.replacement_state().is_err());
            drop(store);

            let store = reopen(&dir);
            let state = store.replacement_state().unwrap();
            let record = ReplacementRecord {
                intent: plan,
                phase: next,
            };
            let after = if matches!(next, Aborted | Committed) {
                ReplacementState {
                    active: None,
                    last: Some(record),
                }
            } else {
                ReplacementState {
                    active: Some(record),
                    last: None,
                }
            };
            assert!(state == before || state == after, "{next:?}: {state:?}");
            // An error around one sync leaves the transaction outcome
            // uncertain. The storage contract is the complete revision.
            let published = if state == after && next == Committed {
                NEXT
            } else {
                OLD
            };
            assert_eq!(store.placement_receipt().unwrap(), Some(published));
            assert_eq!(store.pending_repairs(None).unwrap(), [TICKET]);
        }
    }
}

#[test]
fn replacement_never_reuses_candidate_after_an_intervening_abort() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 4096, 16, 16).unwrap();
    store.accept_placement(OLD.0, OLD.1).unwrap();
    let first = intent();
    let second = ReplacementIntent {
        id: 2,
        plan: ReplacementPlan {
            candidate: [77; 32],
            next: (NEXT.0, [78; 32]),
            ..first.plan
        },
    };
    for attempt in [first, second] {
        store.begin_replacement(attempt).unwrap();
        store.abandon_replacement(attempt, OLD).unwrap();
        store.resolve_abandoned_replacement(attempt, OLD).unwrap();
        store.finish_restoring_replacement(attempt, OLD).unwrap();
    }
    drop(store);
    let mut store = Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
    let reused = ReplacementIntent { id: 3, ..first };
    assert!(store.check_replacement_start(reused).is_err());
    assert!(store.begin_replacement(reused).is_err());
    assert!(store.replacement_state().unwrap().active.is_none());
}

#[test]
fn replacement_candidate_budget_refuses_without_starting_or_forgetting_history() {
    let dir = Dir::new();
    let store = seeded(&dir);
    let last = ReplacementRecord {
        intent: ReplacementIntent {
            id: MAX_ATTEMPTS,
            ..intent()
        },
        phase: ReplacementPhase::Aborted,
    };
    // Seed an exact full history in one transaction. The foreground never
    // evicts a candidate or writes a new receipt after reaching this bound.
    let mut tx = store.db.begin_write().unwrap();
    tx.set_durability(Durability::Immediate);
    {
        let mut ledger = tx.open_table(CANDIDATES).unwrap();
        for id in 1..MAX_ATTEMPTS {
            let mut candidate = [0; 32];
            candidate[..8].copy_from_slice(&id.to_le_bytes());
            ledger.insert(&candidate, id).unwrap();
        }
        ledger
            .insert(&last.intent.plan.candidate, MAX_ATTEMPTS)
            .unwrap();
        tx.open_table(REPLACEMENTS)
            .unwrap()
            .insert(LAST, encode(last).as_slice())
            .unwrap();
    }
    tx.commit().unwrap();
    drop(store);

    let mut store = reopen(&dir);
    assert_eq!(
        store.check_replacement_start(last.intent).unwrap(),
        Some(last)
    );
    let overflow = ReplacementIntent {
        id: MAX_ATTEMPTS + 1,
        plan: ReplacementPlan {
            candidate: [27; 32],
            ..last.intent.plan
        },
    };
    assert_eq!(
        store.check_replacement_start(overflow).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        store.begin_replacement(overflow).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        store.replacement_state().unwrap(),
        ReplacementState {
            active: None,
            last: Some(last),
        }
    );
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET]);
}
