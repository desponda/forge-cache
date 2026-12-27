use super::*;

#[test]
fn fallback_groups_only_moved_misses_and_preserves_duplicates() {
    let mut groups = Vec::new();
    queue_fallback(&mut groups, 1, false, 3, || panic!("hit or error"));
    queue_fallback(&mut groups, 2, true, 3, || None);
    assert!(groups.is_empty());
    queue_fallback(&mut groups, 0, true, 3, || Some(2));
    queue_fallback(&mut groups, 3, true, 3, || Some(2));
    queue_fallback(&mut groups, 4, true, 3, || Some(1));
    assert_eq!(groups, [vec![], vec![4], vec![0, 3]]);
}

#[test]
fn a_later_miss_cannot_extend_the_dual_read_budget() {
    let budget = Budget::new(true);
    let deadline = budget.until(Instant::now());
    assert_eq!(budget.until(deadline), deadline);
    assert_eq!(budget.until(deadline + BATCH_TIMEOUT), deadline);
    assert_eq!(Budget::new(false).until(deadline), deadline + BATCH_TIMEOUT);
}
