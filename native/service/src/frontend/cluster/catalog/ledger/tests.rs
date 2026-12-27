use super::*;
use std::collections::BTreeSet;

// Fixed contract values, independent of the ledger's constants and codecs.
const CAPACITY: u64 = 65_536;
const INITIAL_LIMIT: u64 = 8_192;
const USAGE: &[u8] = b"/forge/v1/usage";

fn payload(first: u64, second: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&first.to_be_bytes());
    bytes[8..].copy_from_slice(&second.to_be_bytes());
    bytes
}

#[test]
fn lane_selection_uses_only_the_low_three_bits_of_the_first_byte() {
    assert_eq!(LANES, 8);
    for first in 0..=u8::MAX {
        // Opposite low bits later in the digest distinguish the byte order.
        let mut digest = [!first; 32];
        digest[0] = first;
        assert_eq!(lane(&digest), usize::from(first % 8));
    }
}

#[test]
fn slot_wire_is_big_endian_and_bound_to_its_exact_key() {
    let initial = Slots {
        used: 0,
        limit: INITIAL_LIMIT,
    };
    assert_eq!(Slots::initial(), initial);
    let sample = Slots {
        used: 0x0102,
        limit: 0x0304,
    };
    for index in 0..8 {
        let expected_key = format!("/forge/v1/slots/{index}");
        assert_eq!(key(index).as_slice(), expected_key.as_bytes());
        let wire = record::seal(expected_key.as_bytes(), &payload(0x0102, 0x0304));
        assert_eq!(sample.encode(index), wire);
        assert_eq!(Slots::decode(index, &wire).unwrap(), sample);
        assert!(Slots::decode((index + 1) % 8, &wire).is_err());
        assert!(decode_actions(&wire).is_err());
    }
}

#[test]
fn slot_decoder_rejects_corruption_and_sealed_invalid_values() {
    let slot = b"/forge/v1/slots/7";
    let wire = record::seal(slot, &payload(10, 12));
    for cut in [0, 1, wire.len() - 1] {
        assert!(Slots::decode(7, &wire[..cut]).is_err());
    }
    for index in [0, 1, wire.len() - 1] {
        let mut damaged = wire.clone();
        damaged[index] ^= 0x80;
        assert!(Slots::decode(7, &damaged).is_err());
    }
    for sealed in [
        record::seal(slot, &payload(13, 12)),
        record::seal(slot, &payload(0, CAPACITY + 1)),
        record::seal(slot, &payload(u64::MAX, u64::MAX)),
        record::seal(slot, &[0; 15]),
        record::seal(slot, &[0; 17]),
        Usage {
            blobs: 10,
            actions: 1,
            action_bytes: 5,
        }
        .encode(),
        record::seal(USAGE, &payload(10, 12)),
    ] {
        assert!(Slots::decode(7, &sealed).is_err());
    }
}

#[test]
fn action_usage_cannot_be_read_as_legacy_or_bypass_limits() {
    let usage = Usage {
        blobs: 0,
        actions: 0x0102,
        action_bytes: 0x0001_0203,
    };
    let wire = record::seal(USAGE, &payload(0x0102, 0x0001_0203));
    assert_eq!(encode_actions(usage), wire);
    assert_eq!(decode_actions(&wire).unwrap(), usage);
    assert!(Usage::decode(&wire).is_err());
    assert!(decode_actions(&usage.encode()).is_err());
    assert!(decode_actions(&Usage::default().encode()).is_err());

    let limits = Usage {
        blobs: 0,
        actions: 16_384,
        action_bytes: 64 << 20,
    };
    assert_eq!(decode_actions(&encode_actions(limits)).unwrap(), limits);
    for (actions, bytes) in [
        (16_385, 0),
        (1, (1 << 20) + 1),
        (0, 1),
        (16_384, (64 << 20) + 1),
        (u64::MAX, u64::MAX),
    ] {
        assert!(decode_actions(&record::seal(USAGE, &payload(actions, bytes))).is_err());
    }
}

fn with_free(free: [u64; 8]) -> [Slots; 8] {
    free.map(|count| Slots {
        used: INITIAL_LIMIT - count,
        limit: INITIAL_LIMIT,
    })
}

fn assert_ledger(rows: &[Slots; 8], expected_used: [u64; 8]) {
    assert_eq!(rows.map(|row| row.used), expected_used);
    assert_eq!(rows.iter().map(|row| row.limit).sum::<u64>(), CAPACITY);
    assert!(rows.iter().all(|row| row.used <= row.limit));
    assert_eq!(total(rows).unwrap(), expected_used.into_iter().sum::<u64>());
}

#[test]
fn total_refuses_impossible_residuals_even_when_the_used_sum_fits() {
    let initial = [Slots::initial(); 8];
    assert_ledger(&initial, [0; 8]);
    assert!(total(&[Slots::default(); 8]).is_err());
    for invalid in [
        Slots {
            used: INITIAL_LIMIT + 1,
            limit: INITIAL_LIMIT,
        },
        Slots {
            used: 0,
            limit: INITIAL_LIMIT - 1,
        },
        Slots {
            used: 0,
            limit: INITIAL_LIMIT + 1,
        },
        Slots {
            used: u64::MAX,
            limit: u64::MAX,
        },
    ] {
        let mut rows = initial;
        rows[7] = invalid;
        assert!(total(&rows).is_err());
    }
    // Credits can move between lanes. A zero limit in an exhausted donor
    // does not invalidate the placement as long as all credits reconcile.
    let mut moved = initial;
    moved[0].limit = 0;
    moved[1].limit = INITIAL_LIMIT * 2;
    assert_ledger(&moved, [0; 8]);
}

#[test]
fn skewed_batch_preserves_donors_own_demand_and_uses_all_free_credits() {
    let rows = with_free([1, 1, 4, 5, 0, 0, 0, 0]);
    let demand = [4, 3, 2, 2, 0, 0, 0, 0];
    let charged = charge(rows, demand).unwrap();
    let expected = [8195, 8194, 8190, 8189, 8192, 8192, 8192, 8192];
    assert_ledger(&charged, expected);
    // Both spare donors are exactly spent, including after their own debit.
    assert_eq!(charged.map(|row| row.limit), expected);
    assert_eq!(charge(charged, [0; 8]).unwrap(), charged);

    let refunded = refund(charged, [3, 0, 1, 0, 0, 0, 0, 0]).unwrap();
    assert_ledger(&refunded, [8192, 8194, 8189, 8189, 8192, 8192, 8192, 8192]);
    assert_eq!(refund(refunded, [0; 8]).unwrap(), refunded);
}

#[test]
fn charge_and_refund_refuse_exhaustion_and_integer_edges() {
    let almost_full = with_free([0, 0, 0, 0, 0, 0, 0, 1]);
    let full = charge(almost_full, [1, 0, 0, 0, 0, 0, 0, 0]).unwrap();
    assert_ledger(&full, [8193, 8192, 8192, 8192, 8192, 8192, 8192, 8191]);
    assert!(charge(almost_full, [1, 0, 0, 0, 0, 0, 1, 0]).is_err());
    assert!(charge(full, [0, 0, 0, 0, 0, 0, 0, 1]).is_err());

    let initial = [Slots::initial(); 8];
    assert!(charge(initial, [u64::MAX, 1, 0, 0, 0, 0, 0, 0]).is_err());
    assert!(refund(full, [0, 0, 0, 0, 0, 0, 0, 8192]).is_err());
    assert!(refund(full, [u64::MAX, 0, 0, 0, 0, 0, 0, 0]).is_err());
}

#[test]
fn unique_receipt_oracle_does_not_charge_repeats_within_or_across_batches() {
    // A receipt is the digest and size pair. The production adapter must
    // deduplicate before calling charge, which takes counts, not keys.
    let mut present = BTreeSet::new();
    let mut rows = [Slots::initial(); 8];
    let a = ([0x19u8; 32], 12);
    let b = ([0xFF; 32], 12);
    let c = (a.0, 13);
    for (batch, expected) in [
        ([a, a, b, b], [0, 1, 0, 0, 0, 0, 0, 1]),
        ([b, c, a, c], [0, 2, 0, 0, 0, 0, 0, 1]),
        ([a, b, c, a], [0, 2, 0, 0, 0, 0, 0, 1]),
    ] {
        let mut debit = [0; 8];
        for (digest, size) in batch {
            if present.insert((digest, size)) {
                debit[usize::from(digest[0] % 8)] += 1;
            }
        }
        let before = rows;
        rows = charge(rows, debit).unwrap();
        assert_ledger(&rows, expected);
        assert_eq!(total(&rows).unwrap(), present.len() as u64);
        if debit == [0; 8] {
            assert_eq!(rows, before);
        }
    }
}
