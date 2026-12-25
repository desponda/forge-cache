use super::*;
use tonic::Code;

#[test]
fn digest_key_encodes_namespace_full_hash_and_unsigned_size() {
    let hash = std::array::from_fn(|i| i as u8);
    let size = 0xfe01_0203_0405_0607;
    let expected_tail = [&hash[..], &[0xfe, 1, 2, 3, 4, 5, 6, 7]].concat();
    assert_eq!(
        object_key(hash, size),
        [&b"/forge/v1/b/"[..], &expected_tail].concat()
    );
    assert_eq!(
        action_key(hash, size),
        [&b"/forge/v1/a/"[..], &expected_tail].concat()
    );
    assert_ne!(object_key(hash, 0), object_key(hash, u64::MAX));
    let mut other_hash = hash;
    other_hash[31] ^= 1;
    assert_ne!(object_key(hash, size), object_key(other_hash, size));
    assert_ne!(action_key(hash, size), USAGE_KEY);
}

#[test]
fn usage_has_a_fixed_versioned_wire_format() {
    // Independently calculated SHA-256 of the v1 domain, framed key and payload.
    let expected = b"\x01\xf1\x7e\x44\xf1\xd4\x30\x17\x48\x6a\x0f\x34\x78\x06\x91\x23\x9a\x26\xda\x07\xf1\x3b\xd7\xf8\x6b\x5e\x58\x5b\x9e\xc7\xea\x20\xf7\
                     \x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x05";
    let usage = Usage {
        blobs: 2,
        actions: 3,
        action_bytes: 5,
    };
    assert_eq!(usage.encode(), expected);
    assert_eq!(Usage::decode(expected).unwrap(), usage);
    assert_eq!(
        Usage::decode(&Usage::default().encode()).unwrap(),
        Usage::default()
    );
}

#[test]
fn open_rejects_corruption_wrong_keys_bad_versions_and_unframed_replay() {
    let source_key = object_key([0x51; 32], 4);
    let record = seal(&source_key, b"data");
    assert_eq!(open(&source_key, &record).unwrap(), b"data");
    for wrong in [
        action_key([0x51; 32], 4),
        object_key([0x51; 32], 5),
        object_key([0x50; 32], 4),
        USAGE_KEY.to_vec(),
    ] {
        assert_eq!(open(&wrong, &record).unwrap_err().code(), Code::DataLoss);
    }
    for index in 0..record.len() {
        let mut broken = record.clone();
        broken[index] ^= 1;
        assert_eq!(
            open(&source_key, &broken).unwrap_err().code(),
            Code::DataLoss
        );
    }
    for end in 0..record.len() {
        assert_eq!(
            open(&source_key, &record[..end]).unwrap_err().code(),
            Code::DataLoss
        );
    }
    let mut trailing = record;
    trailing.push(0);
    assert_eq!(
        open(&source_key, &trailing).unwrap_err().code(),
        Code::DataLoss
    );
    let first = seal(b"a", b"bc");
    let second = seal(b"ab", b"c");
    assert_ne!(&first[1..33], &second[1..33]);
}

#[test]
fn record_payload_bound_is_inclusive() {
    let key = action_key([7; 32], 0);
    assert!(open(&key, &seal(&key, b"")).unwrap().is_empty());
    let body = vec![0xa5; 1_048_576];
    let mut record = seal(&key, &body);
    assert_eq!(open(&key, &record).unwrap(), body);
    record.push(0xa5);
    let error = open(&key, &record).unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(error.message(), "invalid catalog record length");
}

#[test]
#[should_panic(expected = "oversized catalog payload")]
fn sealing_oversized_payload_violates_caller_precondition() {
    seal(b"catalog", &vec![0; 1_048_577]);
}

#[test]
fn usage_rejects_invalid_accounting_even_inside_a_valid_envelope() {
    for (blobs, actions, action_bytes) in [
        (65_537, 0, 0),
        (0, 16_385, 0),
        (0, 64, 67_108_865),
        (u64::MAX, 0, 0),
        (0, u64::MAX, 0),
        (0, 0, 1),
        (0, 1, 1_048_577),
    ] {
        let usage = Usage {
            blobs,
            actions,
            action_bytes,
        };
        assert_eq!(
            Usage::decode(&usage.encode()).unwrap_err().code(),
            Code::DataLoss
        );
        assert_eq!(usage.add_blobs(0).unwrap_err().code(), Code::DataLoss);
        assert_eq!(
            usage.put_action(None, 0).unwrap_err().code(),
            Code::DataLoss
        );
    }
    for size in [0, 23, 25] {
        assert_eq!(
            Usage::decode(&seal(USAGE_KEY, &vec![0; size]))
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
}

#[test]
fn blob_limit_and_overflow_are_refusals() {
    let almost_full = Usage {
        blobs: 65_535,
        actions: 2,
        action_bytes: 5,
    };
    let full = almost_full.add_blobs(1).unwrap();
    assert_eq!(
        full,
        Usage {
            blobs: 65_536,
            ..almost_full
        }
    );
    assert_eq!(full.add_blobs(0).unwrap(), full);
    for extra in [1, u64::MAX] {
        assert_eq!(
            full.add_blobs(extra).unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
}

#[test]
fn zero_byte_actions_fill_count_but_replacement_does_not_add_an_entry() {
    let almost_full = Usage {
        blobs: 0,
        actions: 16_383,
        action_bytes: 0,
    };
    let full = almost_full.put_action(None, 0).unwrap();
    assert_eq!(
        full,
        Usage {
            actions: 16_384,
            ..almost_full
        }
    );
    assert_eq!(
        full.put_action(None, 0).unwrap_err().code(),
        Code::ResourceExhausted
    );
    let grown = full.put_action(Some(0), 1).unwrap();
    assert_eq!(
        grown,
        Usage {
            action_bytes: 1,
            ..full
        }
    );
    assert_eq!(grown.put_action(Some(1), 0).unwrap(), full);
}

#[test]
fn byte_limit_allows_shrinking_and_zero_byte_inserts() {
    let almost_full = Usage {
        blobs: 1,
        actions: 63,
        action_bytes: 66_060_288,
    };
    let full = almost_full.put_action(None, 1_048_576).unwrap();
    assert_eq!(
        full,
        Usage {
            blobs: 1,
            actions: 64,
            action_bytes: 67_108_864
        }
    );
    assert_eq!(
        full.put_action(None, 1).unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        full.put_action(None, 0).unwrap(),
        Usage {
            actions: 65,
            ..full
        }
    );
    assert_eq!(
        full.put_action(Some(1_048_576), 0).unwrap(),
        Usage {
            actions: 64,
            ..almost_full
        }
    );
    for oversized in [1_048_577, u64::MAX] {
        assert_eq!(
            Usage::default()
                .put_action(None, oversized)
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
    }
}

#[test]
fn inconsistent_previous_action_is_data_loss_even_for_an_oversized_replacement() {
    assert_eq!(
        Usage::default().put_action(Some(0), 0).unwrap_err().code(),
        Code::DataLoss
    );
    let usage = Usage {
        blobs: 0,
        actions: 1,
        action_bytes: 3,
    };
    for previous in [0, 2, 4, u64::MAX] {
        assert_eq!(
            usage
                .put_action(Some(previous), u64::MAX)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
    assert_eq!(usage.put_action(Some(3), 2).unwrap().action_bytes, 2);
}

#[test]
fn tree_action_record_is_bound_to_its_payload_and_refused_by_v1_reader() {
    let key = action_key([7; 32], 1);
    let payload = action_record::encode_tree(b"\x1a\0", &[([5; 32], 32)]).unwrap();
    let row = seal_action(&key, &payload).unwrap();
    assert_eq!(row[0], 2);
    // Independent known answer for the Tree-specific checksum domain.
    assert_eq!(&row[1..HEADER_LEN], b"\x73\x5e\xf9\x11\xfa\x3e\xdf\xfb\xc1\xbe\x4c\xe8\xce\xd5\x27\xfd\x66\x10\x47\xbb\x53\xce\x01\x12\x44\xc8\x5d\xd9\x6a\x19\xed\xc6");
    assert_eq!(&row[HEADER_LEN..], payload);
    assert_eq!(open_action(&key, &row).unwrap(), payload);
    assert_eq!(
        open(&key, &row).unwrap_err().message(),
        "unsupported catalog record version"
    );
    assert_eq!(
        open_action(&action_key([7; 32], 2), &row)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    for index in 0..row.len() {
        let mut damaged = row.clone();
        damaged[index] ^= 1;
        assert_eq!(
            open_action(&key, &damaged).unwrap_err().code(),
            Code::DataLoss
        );
    }
    for end in 0..row.len() {
        assert_eq!(
            open_action(&key, &row[..end]).unwrap_err().code(),
            Code::DataLoss
        );
    }
}

#[test]
fn action_records_require_matching_outer_and_inner_formats() {
    let key = action_key([7; 32], 5);
    let tree = action_record::encode_tree(b"\x1a\0", &[([5; 32], 32)]).unwrap();
    for flat in [b"".as_slice(), b"\x20\x07"] {
        let legacy = seal(&key, flat);
        assert_eq!(seal_action(&key, flat).unwrap(), legacy);
        assert_eq!(open_action(&key, &legacy).unwrap(), flat);
        let invalid = seal_format(Format::TreeAction, &key, flat);
        assert_eq!(
            open_action(&key, &invalid).unwrap_err().code(),
            Code::DataLoss
        );
    }
    assert_eq!(
        open_action(&key, &seal(&key, &tree)).unwrap_err().code(),
        Code::DataLoss
    );
    let malformed = b"\0forge-action\xff";
    let malformed_row = seal_format(Format::TreeAction, &key, malformed);
    assert_eq!(
        open_action(&key, &malformed_row).unwrap_err().code(),
        Code::DataLoss
    );
    assert_eq!(
        seal_action(&key, malformed).unwrap_err().code(),
        Code::InvalidArgument
    );
}
