use super::*;

#[test]
fn fallback_groups_only_moved_misses_and_preserves_duplicates() {
    for (width, older, newer) in [(3, 1, 2), (1024, 513, 1023)] {
        let mut groups = None;
        queue_fallback(&mut groups, 1, false, width, || panic!("hit or error"));
        queue_fallback(&mut groups, 2, true, width, || None);
        assert!(groups.is_none());
        // Positions arrive in prior dispatch order, which is not
        // necessarily their order in the original request.
        queue_fallback(&mut groups, 3, true, width, || Some(newer));
        queue_fallback(&mut groups, 0, true, width, || Some(newer));
        queue_fallback(&mut groups, 4, true, width, || Some(older));
        assert_eq!(
            groups.unwrap().ordered().collect::<Vec<_>>(),
            [(older, vec![4]), (newer, vec![3, 0])]
        );
    }
}

#[test]
fn a_later_miss_cannot_extend_the_dual_read_budget() {
    let budget = Budget::new(true);
    let deadline = budget.until(Instant::now());
    assert_eq!(budget.until(deadline), deadline);
    assert_eq!(budget.until(deadline + BATCH_TIMEOUT), deadline);
    assert_eq!(Budget::new(false).until(deadline), deadline + BATCH_TIMEOUT);
}
