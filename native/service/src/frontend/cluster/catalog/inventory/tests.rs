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
        summarize(Kind::Receipts, &entry, 1, &fingerprint)
            .unwrap()
            .2,
        json!({"sha256":"ab".repeat(32), "size":"16", "mod_revision":"9007199254740993"})
    );
    assert!(summarize(Kind::Receipts, &entry, 1, &[7; 32]).is_err());
    assert!(summarize(Kind::Receipts, &entry, revision, &fingerprint).is_err());
    assert!(
        summarize(
            Kind::Receipts,
            &Entry {
                revision: revision + 1,
                ..entry
            },
            1,
            &fingerprint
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
    let summary = summarize(Kind::Actions, &entry, 1, &[0; 32]).unwrap().2;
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
    assert!(summarize(Kind::Actions, &missing, 1, &[0; 32]).is_err());
    let mut tampered = entry;
    tampered.value[1] ^= 1;
    assert!(summarize(Kind::Actions, &tampered, 1, &[0; 32]).is_err());
}
