use super::*;

#[test]
fn stalled_spooled_primary_leaves_assistance_for_buffered_repairs() {
    let standard = OBJECT_LIMIT as u64;
    assert_eq!(assist_size_limit(true, standard + 1), standard);
    assert_eq!(assist_size_limit(true, standard), u64::MAX);
    assert_eq!(assist_size_limit(false, standard + 1), u64::MAX);
}
