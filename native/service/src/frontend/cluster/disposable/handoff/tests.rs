use super::*;

fn edge(id: u16, size: u64) -> Edge {
    let mut key = [0; 32];
    key[..2].copy_from_slice(&id.to_be_bytes());
    (key, size)
}

#[test]
fn only_a_complete_accepted_closure_becomes_visible() {
    let handoff = Handoff::new();
    let [first, second] = [edge(1, 2), edge(2, 3)];
    let begin = || handoff.begin(&[first, first, second]).unwrap();

    let mut cancelled = begin();
    assert_eq!(cancelled.pieces.len(), 2);
    assert!(cancelled.accept(first, vec![1, 2]));
    assert!(handoff.lookup(first).is_none());
    drop(cancelled);
    assert!(handoff.lookup(first).is_none());
    assert_eq!(
        handoff.inner.payload_budget.available_permits(),
        PAYLOAD_BYTES
    );
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES);

    let mut partial = begin();
    assert!(partial.accept(first, vec![1, 2]));
    assert!(!partial.publish());
    let mut invalid = begin();
    assert!(invalid.accept(first, vec![1, 2]));
    let mut oversized = Vec::with_capacity(4);
    oversized.extend_from_slice(&[3, 4, 5]);
    assert!(!invalid.accept(second, oversized));
    assert!(!invalid.publish());
    let mut wrong_size = begin();
    assert!(!wrong_size.accept(first, vec![1]));
    assert!(!wrong_size.publish());
    assert!(handoff.lookup(first).is_none());
    assert!(handoff.lookup(second).is_none());

    let mut complete = begin();
    assert!(complete.needs(first) && complete.needs(second));
    assert!(complete.accept(first, vec![1, 2]));
    assert!(complete.accept(second, vec![3, 4, 5]));
    assert!(complete.publish());
    assert_eq!(handoff.lookup(first).unwrap().as_ref(), &[1, 2]);
    assert_eq!(handoff.lookup(second).unwrap().as_ref(), &[3, 4, 5]);
    assert!(handoff.lookup((first.0, 3)).is_none());
}

#[test]
fn original_expiry_and_renewal_are_exact() {
    let handoff = Handoff::new();
    let first = edge(1, 3);
    let now = Instant::now();
    let deadline = now + LIFETIME;
    let mut stage = handoff.begin_with(&[first], || now).unwrap();
    assert!(stage.accept(first, vec![1, 2, 3]));
    assert!(stage.publish_with(|| now));

    let before_expiry = deadline - Duration::from_millis(1);
    let cancelled = handoff.begin_with(&[first], || before_expiry).unwrap();
    assert!(!cancelled.needs(first));
    drop(cancelled);
    let renewal = handoff.begin_with(&[first], || before_expiry).unwrap();
    assert!(!renewal.needs(first));
    assert!(handoff.lookup_with(first, || before_expiry).is_some());
    assert!(handoff.lookup_with(first, || deadline).is_none());

    // The lease survives expiry while the new action proof runs. The
    // renewal clock starts only when that proof publishes.
    let renewed_at = deadline + Duration::from_secs(1);
    assert!(renewal.publish_with(|| renewed_at));
    assert!(handoff.lookup_with(first, || deadline + LIFETIME).is_some());
    assert!(
        handoff
            .lookup_with(first, || renewed_at + LIFETIME)
            .is_none()
    );
    assert!(Handoff::new().lookup(first).is_none());
}

#[test]
fn a_slice_keeps_the_full_reservation_after_expiry() {
    let handoff = Handoff::new();
    let now = Instant::now();
    let deadline = now + LIFETIME;
    let first = edge(1, 8);
    let mut stage = handoff.begin_with(&[first], || now).unwrap();
    let bytes = vec![1; 8];
    let address = bytes.as_ptr();
    assert!(stage.accept(first, bytes));
    assert!(stage.publish_with(|| now));
    let retained = handoff.lookup_with(first, || now).unwrap().slice(0..1);
    assert_eq!(retained.as_ptr(), address);

    // Fill the other three quarters with reservations alone. Pruning the
    // expired entry cannot free its eight bytes or its entry slot yet.
    let held: Vec<_> = (2..5)
        .map(|id| {
            handoff
                .begin_with(&[edge(id, HIT_BYTES)], || deadline)
                .unwrap()
        })
        .collect();
    assert_eq!(
        handoff.inner.payload_budget.available_permits(),
        HIT_BYTES as usize - 8
    );
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES - 4);
    assert!(
        handoff
            .begin_with(&[edge(5, HIT_BYTES)], || deadline)
            .is_none()
    );
    assert_eq!(retained.as_ref(), &[1]);
    drop(retained);
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES - 3);
    assert!(
        handoff
            .begin_with(&[edge(5, HIT_BYTES)], || deadline)
            .is_some()
    );
    drop(held);
}

#[test]
fn budget_refusal_releases_partial_reservations_and_preserves_live_entries() {
    let handoff = Handoff::new();
    let now = Instant::now();
    let first = edge(1, 1);
    let mut stage = handoff.begin_with(&[first], || now).unwrap();
    assert!(stage.accept(first, vec![1]));
    assert!(stage.publish_with(|| now));

    // Charge 254 further entries without allocating payloads.
    let held: Vec<_> = (2..=255)
        .collect::<Vec<_>>()
        .chunks(HIT_ENTRIES)
        .map(|ids| {
            let edges: Vec<_> = ids.iter().map(|&id| edge(id, 1)).collect();
            handoff.begin_with(&edges, || now).unwrap()
        })
        .collect();
    assert_eq!(handoff.inner.entry_budget.available_permits(), 1);
    assert!(
        handoff
            .begin_with(&[edge(256, 1), edge(257, 1)], || now)
            .is_none()
    );
    assert_eq!(handoff.inner.entry_budget.available_permits(), 1);
    assert_eq!(
        handoff.inner.payload_budget.available_permits(),
        PAYLOAD_BYTES - 255
    );
    assert!(handoff.begin_with(&[edge(256, 0)], || now).is_some());
    assert!(handoff.lookup_with(first, || now).is_some());
    drop(held);
}

#[test]
fn duplicate_in_flight_publication_releases_its_redundant_allocation() {
    let handoff = Handoff::new();
    let now = Instant::now();
    let key = edge(1, 1);
    let mut first = handoff.begin_with(&[key], || now).unwrap();
    let mut second = handoff.begin_with(&[key], || now).unwrap();
    assert!(first.accept(key, vec![1]));
    assert!(second.accept(key, vec![1]));
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES - 2);
    assert!(first.publish_with(|| now));
    let original = handoff.lookup_with(key, || now).unwrap();
    let later = now + Duration::from_secs(1);
    assert!(second.publish_with(|| later));
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES - 1);
    assert_eq!(
        handoff.inner.payload_budget.available_permits(),
        PAYLOAD_BYTES - 1
    );
    assert_eq!(
        handoff
            .lookup_with(key, || now + LIFETIME)
            .unwrap()
            .as_ptr(),
        original.as_ptr()
    );
}

#[test]
fn per_hit_bounds_apply_to_the_distinct_complete_closure() {
    let handoff = Handoff::new();
    let at_limit = edge(0, HIT_BYTES);
    assert!(handoff.begin(&[at_limit, at_limit]).is_some());
    assert!(handoff.begin(&[at_limit, edge(1, 1)]).is_none());
    assert!(handoff.begin(&[edge(0, u64::MAX)]).is_none());
    assert!(handoff.begin(&[edge(0, 1), edge(0, 2)]).is_none());
    let entries: Vec<_> = (0..33).map(|id| edge(id, 1)).collect();
    assert!(handoff.begin(&entries[..32]).is_some());
    assert!(handoff.begin(&entries).is_none());
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES);
    assert_eq!(
        handoff.inner.payload_budget.available_permits(),
        PAYLOAD_BYTES
    );
}

#[tokio::test(start_paused = true)]
async fn expired_spool_leaves_the_registry_but_consumers_hold_its_charge() {
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};

    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 2, 128).unwrap();
    let handoff = Handoff::with_spool(Some(lease.clone()));
    let data = b"held";
    let key = (Sha256::digest(data).into(), data.len() as u64);
    let entry = handoff
        .inner
        .entry_budget
        .clone()
        .try_acquire_owned()
        .unwrap();
    let file = lease
        .reserve_handoff(key.1, entry)
        .unwrap()
        .create()
        .unwrap()
        .append(0, data)
        .unwrap()
        .seal(key.0)
        .unwrap();

    let stage = Stage {
        inner: handoff.inner.clone(),
        pieces: vec![Piece {
            edge: key,
            state: Staged::Ready(Payload::File(file)),
        }],
        failed: false,
    };
    assert!(stage.publish());
    let reader = handoff.spool(key).unwrap();
    let foreground = lease.create(128 - key.1).unwrap();
    assert!(lease.create(1).is_err());
    drop(foreground);

    let inner = Arc::downgrade(&handoff.inner);
    tokio::time::advance(LIFETIME).await;
    tokio::task::yield_now().await;
    assert!(handoff.spool(key).is_none());
    assert!(handoff.inner.entries.lock().unwrap().is_empty());
    assert_eq!(handoff.inner.entry_budget.available_permits(), ENTRIES - 1);
    let entry = handoff
        .inner
        .entry_budget
        .clone()
        .try_acquire_owned()
        .unwrap();
    assert!(lease.reserve_handoff(1, entry).is_err());
    assert!(lease.create(1).is_ok());

    drop(reader);
    let entry = handoff
        .inner
        .entry_budget
        .clone()
        .try_acquire_owned()
        .unwrap();
    assert!(lease.reserve_handoff(1, entry).is_ok());
    drop(handoff);
    tokio::task::yield_now().await;
    assert!(
        inner.upgrade().is_none(),
        "expiry task must not own the registry"
    );
}

#[tokio::test]
async fn large_stage_enforces_one_file_and_independent_buffered_budget() {
    let dir = crate::cas_dir::Dir::new();
    let lease = SpoolLease::open(&dir.0, 2, 2 * LARGE_OBJECT_LIMIT as u64).unwrap();
    let handoff = Handoff::with_spool(Some(lease.clone()));
    let large = edge(1, LARGE_OBJECT_LIMIT as u64);
    let sidecar = edge(2, HIT_BYTES);
    assert!(handoff.begin(&[large, edge(3, HIT_BYTES + 1)]).is_none());
    assert!(handoff.begin(&[large, sidecar, edge(4, 1)]).is_none());
    let stage = handoff.begin(&[large, sidecar, large]).unwrap();
    assert!(stage.captures_file());
    assert!(handoff.begin(&[large]).is_none());
    assert!(lease.create(LARGE_OBJECT_LIMIT as u64).is_ok());
    assert!(!stage.publish());
    assert!(handoff.begin(&[large, sidecar]).is_some());
}
