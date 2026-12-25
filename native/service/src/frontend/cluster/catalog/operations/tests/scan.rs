//! Independent expectations for one fenced migration receipt scan.
use super::{Entry, record};
use crate::frontend::cluster::catalog::growth::Coverage;

const ORIGIN: i64 = 17;
const BARRIER: i64 = 31;
const FINGERPRINT: [u8; 32] = [0x35; 32];
const MAX_BLOB: u64 = 16 << 20;
const MAX_ROWS: u32 = 65_536;

fn scan(expected: u64) -> Coverage {
    Coverage::new(ORIGIN, BARRIER, expected, FINGERPRINT)
}

fn digest(index: u32) -> [u8; 32] {
    let mut digest = [0x53; 32];
    digest[..4].copy_from_slice(&index.to_be_bytes());
    digest
}

fn raw_key(index: u32, size: u64) -> Vec<u8> {
    // Explicit wire layout keeps the key oracle independent of Coverage and
    // the production object-key constructor.
    let mut key = b"/forge/v1/b/".to_vec();
    key.extend_from_slice(&digest(index));
    key.extend_from_slice(&size.to_be_bytes());
    key
}

fn row(index: u32, size: u64, revision: i64) -> Entry {
    let key = raw_key(index, size);
    Entry {
        value: record::seal(&key, &FINGERPRINT),
        key,
        created: revision,
        revision,
        version: 1,
        lease: 0,
    }
}

#[test]
fn emits_only_fenced_receipts_and_orders_by_the_entire_raw_key() {
    let mut scan = scan(3);
    // Revisions are deliberately out of order. Only the full keys are
    // ordered. The first digest occurs under three distinct length suffixes.
    for (index, size, revision, expected) in [
        (7, 1, BARRIER, Some((digest(7), 1))),
        (7, 256, BARRIER + 1, None),
        (7, MAX_BLOB, ORIGIN + 1, Some((digest(7), MAX_BLOB))),
        (8, 7, BARRIER + 14, None),
        (9, 513, BARRIER - 1, Some((digest(9), 513))),
        (10, 1, BARRIER + 2, None),
    ] {
        assert_eq!(
            scan.observe(&row(index, size, revision)).unwrap(),
            expected,
            "receipt {index}/{size} at revision {revision}"
        );
    }
    scan.finish().unwrap();
}

#[test]
fn older_receipt_count_is_exact_even_if_later_receipts_fill_the_gap() {
    let mut missing = scan(3);
    for (index, revision) in [
        (1, ORIGIN + 1),
        (2, BARRIER + 1),
        (4, BARRIER + 2),
        (5, BARRIER),
    ] {
        missing.observe(&row(index, 16, revision)).unwrap();
    }
    assert!(missing.finish().is_err(), "later rows filled a fenced gap");

    let mut excess = scan(1);
    excess.observe(&row(1, 16, ORIGIN + 1)).unwrap();
    assert!(
        excess.observe(&row(2, 16, BARRIER)).is_err() || excess.finish().is_err(),
        "accepted a fenced count greater than the accounting record"
    );

    scan(0).finish().unwrap();
    assert!(scan(1).finish().is_err());
    let mut only_later = scan(0);
    assert_eq!(only_later.observe(&row(1, 16, BARRIER + 1)).unwrap(), None);
    only_later.finish().unwrap();
}

#[test]
fn duplicate_and_rollback_checks_cross_filtered_rows() {
    let mut duplicate = scan(2);
    let first = row(2, 32, BARRIER);
    duplicate.observe(&first).unwrap();
    assert!(duplicate.observe(&first).is_err(), "repeated original key");

    let mut late_duplicate = scan(0);
    let late = row(3, 32, BARRIER + 1);
    assert_eq!(late_duplicate.observe(&late).unwrap(), None);
    assert!(
        late_duplicate.observe(&late).is_err(),
        "repeated filtered key"
    );

    let mut rollback = scan(2);
    rollback.observe(&row(5, 1, BARRIER)).unwrap();
    rollback.observe(&row(5, 256, BARRIER + 1)).unwrap();
    assert!(
        rollback.observe(&row(5, 255, BARRIER)).is_err(),
        "accepted a raw key between the last emitted key and last scanned key"
    );

    let mut reverse_digest = scan(2);
    reverse_digest.observe(&row(10, 1, BARRIER)).unwrap();
    assert!(reverse_digest.observe(&row(9, MAX_BLOB, BARRIER)).is_err());
}

#[test]
fn keys_and_sizes_are_validated_before_filtering_later_rows() {
    for revision in [BARRIER, BARRIER + 1] {
        for size in [0, MAX_BLOB + 1, u64::MAX] {
            assert!(
                scan(1).observe(&row(1, size, revision)).is_err(),
                "accepted size {size} at revision {revision}"
            );
        }

        let mut short = raw_key(1, 16);
        short.pop();
        let mut long = raw_key(1, 16);
        long.push(0);
        let tail = &raw_key(1, 16)[b"/forge/v1/b/".len()..];
        for key in [
            short,
            long,
            [b"/forge/v1/a/".as_slice(), tail].concat(),
            [b"/forge/v2/b/".as_slice(), tail].concat(),
        ] {
            let mut invalid = row(1, 16, revision);
            invalid.value = record::seal(&key, &FINGERPRINT);
            invalid.key = key;
            assert!(
                scan(1).observe(&invalid).is_err(),
                "accepted noncanonical receipt key at revision {revision}"
            );
        }
    }
}

#[test]
fn metadata_and_sealed_fingerprint_checks_apply_to_every_row() {
    for revision in [ORIGIN - 1, ORIGIN, 0, -1] {
        assert!(scan(1).observe(&row(1, 16, revision)).is_err());
    }

    for revision in [BARRIER, BARRIER + 1] {
        let base = row(1, 16, revision);
        for (label, invalid) in [
            (
                "modified revision",
                Entry {
                    created: revision - 1,
                    ..base.clone()
                },
            ),
            (
                "reversed revision",
                Entry {
                    created: revision + 1,
                    ..base.clone()
                },
            ),
            (
                "second version",
                Entry {
                    version: 2,
                    ..base.clone()
                },
            ),
            (
                "missing version",
                Entry {
                    version: 0,
                    ..base.clone()
                },
            ),
            (
                "lease",
                Entry {
                    lease: 42,
                    ..base.clone()
                },
            ),
            (
                "wrong fingerprint",
                Entry {
                    value: record::seal(&base.key, &[0x99; 32]),
                    ..base.clone()
                },
            ),
            (
                "wrong key binding",
                Entry {
                    value: record::seal(&raw_key(2, 16), &FINGERPRINT),
                    ..base.clone()
                },
            ),
            (
                "short fingerprint",
                Entry {
                    value: record::seal(&base.key, &FINGERPRINT[..31]),
                    ..base.clone()
                },
            ),
        ] {
            assert!(
                scan(1).observe(&invalid).is_err(),
                "accepted {label} at revision {revision}"
            );
        }
        let mut invalid = base;
        invalid.value[1] ^= 1; // Corrupt only the checksum.
        assert!(scan(1).observe(&invalid).is_err());
    }
}

#[test]
fn scan_limit_counts_filtered_rows_and_allows_the_exact_limit() {
    let mut scan = scan(1);
    assert_eq!(
        scan.observe(&row(0, 1, BARRIER)).unwrap(),
        Some((digest(0), 1))
    );
    for index in 1..MAX_ROWS {
        assert_eq!(scan.observe(&row(index, 1, BARRIER + 1)).unwrap(), None);
    }
    scan.finish().unwrap();
    assert!(
        scan.observe(&row(MAX_ROWS, 1, BARRIER + 1)).is_err(),
        "allowed 65,537 scanned rows because most were filtered"
    );
}
