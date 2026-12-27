use super::*;
use crate::frontend::cluster::catalog::Config;
use forge_service::store::LARGE_OBJECT_LIMIT;

#[test]
fn large_repair_admission_binds_profile_and_every_ordered_pin() {
    let ids: Vec<_> = (1..=6).map(|index| [index; 32]).collect();
    let members = |large| Members {
        large,
        ids: ids.clone(),
        generation: 1,
        added: Vec::new(),
    };
    let standard: Vec<_> = ids.iter().map(member_header).collect();
    let mut large: Vec<_> = standard.iter().map(large_member_pin).collect();
    assert!(matches_admitted_pins(&members(false), &standard));
    assert!(matches_admitted_pins(&members(true), &large));
    assert!(!matches_admitted_pins(&members(true), &standard));
    assert!(!matches_admitted_pins(&members(false), &large));
    assert!(!matches_admitted_pins(&members(true), &large[..5]));
    large.swap(0, 3);
    assert!(!matches_admitted_pins(&members(true), &large));
}

#[tokio::test]
async fn ticket_cannot_rely_on_missing_newer_or_foreign_large_receipt() {
    let catalog = Catalog::new(&Config {
        cluster_id: 1,
        member_ids: [1, 2, 3],
        endpoints: [10001, 10002, 10003],
        groups: vec![[10004, 10005, 10006]],
        two_copy: true,
        striped: false,
        members: Members {
            large: true,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: Vec::new(),
        },
    })
    .unwrap();
    let object = ([7; 32], LARGE_OBJECT_LIMIT as u64);
    let receipt_key = record::object_key(object.0, object.1);
    let receipt = |created, revision, version, fingerprint: [u8; 32]| Entry {
        key: receipt_key.clone(),
        created,
        revision,
        version,
        value: record::seal(&receipt_key, &fingerprint),
        lease: 0,
    };
    let ticket_key = record::ticket(object.0, object.1);
    let ticket = Entry {
        value: record::seal(&ticket_key, &catalog.fingerprint),
        key: ticket_key,
        created: 4,
        revision: 7,
        version: 2,
        lease: 0,
    };
    let valid = receipt(3, 3, 1, catalog.fingerprint);
    assert_eq!(
        catalog
            .carried_receipt(&ticket, Some(&valid))
            .unwrap()
            .revision,
        3
    );
    assert_eq!(
        catalog.carried_receipt(&ticket, None).unwrap_err().code(),
        tonic::Code::NotFound
    );
    for invalid in [
        receipt(5, 5, 1, catalog.fingerprint),
        receipt(3, 5, 2, catalog.fingerprint),
        receipt(3, 3, 1, [0; 32]),
    ] {
        assert_eq!(
            catalog
                .carried_receipt(&ticket, Some(&invalid))
                .unwrap_err()
                .code(),
            tonic::Code::DataLoss
        );
    }
}
