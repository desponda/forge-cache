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
