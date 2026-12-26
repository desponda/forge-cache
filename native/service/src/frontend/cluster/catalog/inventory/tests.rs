use super::*;
use crate::api;
use prost::Message;

#[test]
fn cursor_binds_kind_catalog_placement_and_historical_cut() {
    let cursor = Cursor {
        fingerprint: [2; 32],
        epoch: 5,
        cut: 10,
        remaining: 20,
        after: Some(([3; 32], 10)),
    };
    for kind in [Kind::Receipts, Kind::Actions] {
        let token = cursor.encode(kind).unwrap();
        let decoded = Cursor::decode(&token, kind).unwrap();
        assert_eq!(
            (decoded.epoch, decoded.cut, decoded.remaining, decoded.after),
            (5, 10, 20, cursor.after)
        );
        decoded.check([2; 32], 5, 12).unwrap();
        assert!(decoded.check([4; 32], 5, 12).is_err());
        assert!(decoded.check([2; 32], 6, 12).is_err());
        assert!(decoded.check([2; 32], 5, 9).is_err());
        let other = if kind == Kind::Receipts {
            Kind::Actions
        } else {
            Kind::Receipts
        };
        assert!(Cursor::decode(&token, other).is_err());
        assert!(Cursor::decode(&token[2..], kind).is_err());
        let alternate = if token.ends_with('0') { "1" } else { "0" };
        assert!(
            Cursor::decode(&format!("{}{alternate}", &token[..token.len() - 1]), kind).is_err()
        );
    }
}

fn row(key: Vec<u8>, value: Vec<u8>) -> Entry {
    Entry {
        key,
        value,
        created: 5,
        revision: 5,
        version: 1,
        lease: 0,
    }
}

#[test]
fn receipt_validates_exact_key_and_namespace() {
    let fingerprint = [8; 32];
    let key = record::object_key([0xab; 32], 16);
    let revision = 9_007_199_254_740_993;
    let entry = Entry {
        created: revision,
        revision,
        ..row(key.clone(), record::seal(&key, &fingerprint))
    };
    assert_eq!(
        summarize(
            Kind::Receipts,
            &entry,
            1,
            &fingerprint,
            OutputProfile::Standard
        )
        .unwrap()
        .2,
        json!({"sha256":"ab".repeat(32), "size":"16", "mod_revision":"9007199254740993"})
    );
    assert!(summarize(Kind::Receipts, &entry, 1, &[7; 32], OutputProfile::Standard).is_err());
    assert!(
        summarize(
            Kind::Receipts,
            &entry,
            revision,
            &fingerprint,
            OutputProfile::Standard,
        )
        .is_err()
    );
    assert!(
        summarize(
            Kind::Receipts,
            &Entry {
                revision: revision + 1,
                ..entry
            },
            1,
            &fingerprint,
            OutputProfile::Standard,
        )
        .is_err()
    );
}

#[test]
fn action_summaries_bind_tree_closure_without_exposing_action_bytes() {
    let descriptor = ([0xcc; 32], 20_u64);
    let leaf = ([0x42; 32], 30_u64);
    let action = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(api::Digest {
                hash: "cc".repeat(32),
                size_bytes: descriptor.1 as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec();
    let key = record::action_key([0xa0; 32], 0);
    let payload = crate::action_record::encode_tree(&action, &[descriptor, leaf]).unwrap();
    let data = record::seal_action(&key, &payload).unwrap();
    let expected = Sha256::new()
        .chain_update(b"forge-quorum-inventory-closure-v1\0")
        .chain_update(leaf.0)
        .chain_update(leaf.1.to_be_bytes())
        .chain_update(descriptor.0)
        .chain_update(descriptor.1.to_be_bytes())
        .finalize();
    let entry = row(key.clone(), data);
    let summary = summarize(Kind::Actions, &entry, 1, &[0; 32], OutputProfile::Standard)
        .unwrap()
        .2;
    assert_eq!(
        summary,
        json!({
            "sha256":"a0".repeat(32),"size":"0","mod_revision":"5",
            "result_bytes": action.len().to_string(), "charged_bytes": payload.len().to_string(),
            "record_bytes": entry.value.len().to_string(),
            "dependency_count": 2, "dependency_bytes": "50",
            "closure_sha256": format!("{expected:x}"),
        })
    );
    let missing = crate::action_record::encode_tree(&action, &[leaf]).unwrap();
    let missing = row(key.clone(), record::seal_action(&key, &missing).unwrap());
    assert!(
        summarize(
            Kind::Actions,
            &missing,
            1,
            &[0; 32],
            OutputProfile::Standard
        )
        .is_err()
    );
    let mut tampered = entry;
    tampered.value[1] ^= 1;
    assert!(
        summarize(
            Kind::Actions,
            &tampered,
            1,
            &[0; 32],
            OutputProfile::Standard
        )
        .is_err()
    );
}

#[test]
fn receipt_size_is_bound_to_the_catalog_profile() {
    let fingerprint = [8; 32];
    for (size, standard, large) in [
        (16 << 20, true, true),
        ((16 << 20) + 1, false, true),
        (128 << 20, false, true),
        ((128 << 20) + 1, false, false),
    ] {
        let key = record::object_key([0xab; 32], size);
        let entry = row(key.clone(), record::seal(&key, &fingerprint));
        for (profile, accepted) in [
            (OutputProfile::Standard, standard),
            (OutputProfile::Large, large),
        ] {
            let summary = summarize(Kind::Receipts, &entry, 1, &fingerprint, profile);
            assert_eq!(summary.is_ok(), accepted, "{profile:?}, {size}");
        }
    }
}

#[test]
fn large_receipt_cursor_keeps_the_same_wire_schema_and_namespace_binding() {
    let continuation = Cursor {
        fingerprint: [0x11; 32],
        epoch: 5,
        cut: 8,
        remaining: 1,
        after: Some(([0xab; 32], 128 << 20)),
    };
    let token = continuation.encode(Kind::Receipts).unwrap();
    let decoded = Cursor::decode(&token, Kind::Receipts).unwrap();
    assert_eq!(decoded.after, continuation.after);
    assert!(decoded.check([0x22; 32], 5, 8).is_err());
    assert!(decoded.check([0x11; 32], 5, 8).is_ok());

    let beyond = Cursor {
        after: Some(([0xab; 32], (128 << 20) + 1)),
        ..continuation
    };
    let token = beyond.encode(Kind::Receipts).unwrap();
    assert!(Cursor::decode(&token, Kind::Receipts).is_err());
}

#[test]
fn action_summaries_enforce_large_leaf_log_and_distinct_closure_limits() {
    const MIB: u64 = 1 << 20;
    let descriptor = ([0xcc; 32], 20);
    let digest = |byte: &str, size: u64| api::Digest {
        hash: byte.repeat(32),
        size_bytes: size as i64,
    };
    let key = record::action_key([0xa0; 32], 0);
    for (leaf, log, accepted) in [
        (128 * MIB, 64 * MIB - 20, true),
        (128 * MIB, 64 * MIB - 19, false),
        (128 * MIB + 1, 1, false),
        (1, 64 * MIB + 1, false),
    ] {
        let log_digest = digest("dd", log);
        let action = api::ActionResult {
            output_directories: vec![api::OutputDirectory {
                path: "nested".into(),
                tree_digest: Some(digest("cc", descriptor.1)),
                ..Default::default()
            }],
            // The same log in both fields consumes the log and closure
            // budgets only once.
            stdout_digest: Some(log_digest.clone()),
            stderr_digest: Some(log_digest),
            ..Default::default()
        }
        .encode_to_vec();
        let edges = [descriptor, ([0x42; 32], leaf), ([0xdd; 32], log)];
        let payload = crate::action_record::encode_tree(&action, &edges).unwrap();
        let entry = row(key.clone(), record::seal_action(&key, &payload).unwrap());
        assert!(summarize(Kind::Actions, &entry, 1, &[0; 32], OutputProfile::Standard).is_err());
        let summary = summarize(Kind::Actions, &entry, 1, &[0; 32], OutputProfile::Large);
        assert_eq!(summary.is_ok(), accepted, "leaf={leaf}, log={log}");
        if accepted {
            let (_, _, summary) = summary.unwrap();
            assert_eq!(summary["dependency_count"], json!(3));
            assert_eq!(summary["dependency_bytes"], json!((192 * MIB).to_string()));
        }
    }
}
