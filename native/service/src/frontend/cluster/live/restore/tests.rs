use super::*;
use crate::{
    cas_dir::Dir,
    frontend::cluster::{Ports, bind_layout, members::Members},
};
use forge_service::store::ReplacementRecord;

const BASE: [Ports; 1] = [[19101, 19102, 19103]];

fn membership() -> Members {
    Members {
        large: false,
        ids: vec![[1; 32], [2; 32], [3; 32]],
        generation: 1,
        added: vec![],
    }
}

fn intent(members: &Members, id: u64) -> ReplacementIntent {
    ReplacementIntent {
        id,
        plan: members.replacement_plan(&BASE, 0, 1, [4; 32]).unwrap(),
    }
}

#[test]
fn replacement_restore_requires_exact_attempt_and_respects_a_new_active_attempt() {
    let old = intent(&membership(), 1);
    let mut new = intent(&membership(), 2);
    new.plan.candidate = [5; 32];
    let mut state = ReplacementState {
        active: None,
        last: Some(ReplacementRecord {
            intent: old,
            phase: ReplacementPhase::Aborted,
        }),
    };
    assert_eq!(exact_phase(state, old), Some(ReplacementPhase::Aborted));
    assert_eq!(exact_phase(state, new), None);
    state.active = Some(ReplacementRecord {
        intent: new,
        phase: ReplacementPhase::Abandoned,
    });
    assert_eq!(exact_phase(state, old), None);
    assert_eq!(exact_phase(state, new), Some(ReplacementPhase::Abandoned));
    let mut same_id = new;
    same_id.plan.port += 1;
    assert_eq!(exact_phase(state, same_id), None);
}

#[test]
fn replacement_restore_accepts_only_the_bound_predecessor_publication() {
    let dir = Dir::new();
    let members = membership();
    let attempt = intent(&members, 1);
    bind_layout(&dir.0, &BASE).unwrap();
    members.publish(&dir.0, &BASE).unwrap();
    let lease = PlacementLease::acquire(&dir.0).unwrap();
    // A canonical predecessor is only a valid resume from Restoring.
    assert!(predecessor(&lease, &BASE, attempt, false).is_err());
    predecessor(&lease, &BASE, attempt, true).unwrap();

    lease.publish(&BASE, attempt).unwrap();
    predecessor(&lease, &BASE, attempt, false).unwrap();
    assert!(predecessor(&lease, &BASE, intent(&members, 2), true).is_err());

    let mut successor = members;
    successor.generation = attempt.plan.next.0;
    successor.ids[1] = attempt.plan.candidate;
    successor.publish(&dir.0, &BASE).unwrap();
    assert!(predecessor(&lease, &BASE, attempt, true).is_err());
}

#[tokio::test]
async fn replacement_restore_reports_writer_pressure_without_entering_publication() {
    let dir = Dir::new();
    let store = Arc::new(RwLock::new(Backend::Standard(
        Store::open(&dir.0, 4096, 32, 32).unwrap(),
    )));
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (done, release) = std::sync::mpsc::channel();
    let held = store.clone();
    let reader = tokio::task::spawn_blocking(move || {
        let _guard = held.read().unwrap();
        entered.send(()).unwrap();
        release
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
    });
    ready.await.unwrap();
    let retry = persist(store.clone(), |_| panic!("busy store entered publication"))
        .await
        .unwrap();
    assert!(retry.unwrap_err().to_string().contains("busy"));
    done.send(()).unwrap();
    reader.await.unwrap();

    let failure = persist(store, |_| Err("uncertain sync".into())).await;
    assert_eq!(failure.unwrap_err().to_string(), "uncertain sync");
}
