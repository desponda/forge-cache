use super::*;

const FINGERPRINT: Key = [101; 32];
const ORIGIN: i64 = 10;
const BARRIER: i64 = 20;

// Hand assemble the range key and immutable receipt metadata. Each ordered
// digest uses one repeated byte so its raw lexicographic rank is obvious.
fn row(byte: u8, size: u64, created: i64) -> Entry {
    let key = [b"/forge/v1/b/".as_slice(), &[byte; 32], &size.to_be_bytes()].concat();
    Entry {
        value: record::seal(&key, &FINGERPRINT),
        key,
        created,
        revision: created,
        version: 1,
        lease: 0,
    }
}

#[test]
fn large_receipt_walk_preserves_pre_barrier_coverage_with_interleaved_inserts() {
    let mut coverage = Coverage::new(ORIGIN, BARRIER, 2, FINGERPRINT);
    let ceiling = LARGE_OBJECT_LIMIT as u64;
    let above_standard = OBJECT_LIMIT as u64 + 1;
    assert_eq!(
        coverage
            .observe_profile(&row(1, ceiling, 21), true)
            .unwrap(),
        None
    );
    assert_eq!(
        coverage
            .observe_profile(&row(2, ceiling, 19), true)
            .unwrap(),
        Some(([2; 32], ceiling))
    );
    assert_eq!(
        coverage
            .observe_profile(&row(3, above_standard, 20), true)
            .unwrap(),
        Some(([3; 32], above_standard))
    );
    assert_eq!(
        coverage
            .observe_profile(&row(4, ceiling, 22), true)
            .unwrap(),
        None
    );
    coverage.finish().unwrap();
    assert_eq!(coverage.original, 2);
    assert_eq!(coverage.scanned, 4);
}

#[test]
fn a_large_walk_refuses_late_malformed_or_duplicate_receipts() {
    let mut coverage = Coverage::new(ORIGIN, BARRIER, 1, FINGERPRINT);
    let ceiling = LARGE_OBJECT_LIMIT as u64;
    assert!(
        coverage
            .observe_profile(&row(1, ceiling, 19), true)
            .unwrap()
            .is_some()
    );
    let mut unsealed = row(3, ceiling, 22);
    unsealed.value[1] ^= 1;
    for bad in [row(1, ceiling, 19), row(2, ceiling + 1, 21), unsealed] {
        assert_eq!(
            coverage.observe_profile(&bad, true).unwrap_err().code(),
            tonic::Code::DataLoss
        );
    }
    let mut incomplete = Coverage::new(ORIGIN, BARRIER, 1, FINGERPRINT);
    assert_eq!(
        incomplete
            .observe_profile(&row(1, ceiling, 21), true)
            .unwrap(),
        None
    );
    assert_eq!(
        incomplete.finish().unwrap_err().code(),
        tonic::Code::DataLoss
    );

    let mut standard = Coverage::new(ORIGIN, BARRIER, 1, FINGERPRINT);
    assert!(
        standard
            .observe_profile(&row(1, OBJECT_LIMIT as u64 + 1, 19), false)
            .is_err()
    );
    assert!(standard.finish().is_err());
}

#[test]
fn large_views_require_exact_ordered_profile_bound_pins() {
    let ids = [[1; 32], [2; 32], [3; 32]];
    let bare = ids.map(|id| member_header(&id));
    let mut typed = bare.each_ref().map(large_member_pin);
    assert!(matches_large_pins(typed.iter().map(Some), &ids));
    assert!(!matches_large_pins(bare.iter().map(Some), &ids));
    assert!(!matches_large_pins(typed[..2].iter().map(Some), &ids));
    typed.swap(0, 1);
    assert!(!matches_large_pins(typed.iter().map(Some), &ids));
}

#[test]
fn large_copy_requires_a_new_claim_check_on_the_first_row() {
    let now = tokio::time::Instant::now();
    let window = CopyWindow::new(now);
    assert!(!window.needs_read(now, OBJECT_LIMIT as u64, true));
    assert!(window.needs_read(now, OBJECT_LIMIT as u64 + 1, true));
    assert!(window.needs_read(now, LARGE_OBJECT_LIMIT as u64, true));
    assert!(!window.needs_read(now, OBJECT_LIMIT as u64, false));
}
