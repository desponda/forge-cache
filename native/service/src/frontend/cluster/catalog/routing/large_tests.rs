use super::*;
use crate::frontend::cluster::{
    Ports,
    catalog::{CONFIG, base_router, config::large_tests::large_config},
};

fn assert_large_pins(peers: &[[Frontend; 3]], ids: &[[u8; 32]]) {
    assert_eq!(peers.len() * 3, ids.len());
    for (peer, id) in peers.iter().flatten().zip(ids) {
        let expected = format!("large-v1.{}", format!("{:02x}", id[0]).repeat(32));
        assert_eq!(peer.replica.as_ref().unwrap().to_str().unwrap(), expected);
    }
}

#[tokio::test]
async fn bootstrapped_and_rebuilt_large_views_keep_only_typed_pins() {
    for groups in [1, 2] {
        let base = large_config(groups);
        assert_large_pins(&base.connect_members().unwrap(), &base.members.ids);
        let catalog = Arc::new(Catalog::new(&base).unwrap());
        let original = base.encode().unwrap();
        let row = Entry {
            key: CONFIG.to_vec(),
            value: original,
            created: 5,
            revision: 5,
            version: 1,
            lease: 0,
        };
        let epoch = catalog.install(row.clone(), 5).unwrap();
        let root = base_router(catalog.clone()).unwrap();
        let (routed, revision) = root.routed().unwrap();
        assert_eq!(revision, 5);
        assert_large_pins(&routed.shards, &base.members.ids);

        // Exercise view construction independently of typed bootstrap
        // connection setup. An old pin on the base peer cannot survive it.
        let mut stale = root.clone();
        Arc::make_mut(&mut stale.shards)[0][0].replica =
            Some(incoming::member_header(&base.members.ids[0]));
        let view = Views::build(&stale, &epoch.routes).unwrap();
        assert!(view.next.is_none());
        assert_large_pins(&view.current.shards, &base.members.ids);

        // Identical bootstrap bytes at a newer modification revision cannot
        // reopen a replacement or reset the pinned catalog origin.
        let mut rewritten = row;
        rewritten.revision += 1;
        rewritten.version += 1;
        assert!(catalog.install(rewritten, 5).is_err());
    }
}

#[tokio::test]
async fn large_views_pin_each_prepare_and_keep_committed_pins_on_cold_reopen() {
    const PORTS: Ports = [42003, 42001, 42002];
    const FIRST: [[u8; 32]; 3] = [[31; 32], [32; 32], [33; 32]];
    const RETRY: [[u8; 32]; 3] = [[41; 32], [42; 32], [43; 32]];
    const ORIGIN: i64 = 5;
    for groups in [1, 2] {
        let base = large_config(groups);
        let catalog = Arc::new(Catalog::new(&base).unwrap());
        let root = base_router(catalog.clone()).unwrap();
        let initial = Routes::decode(&base, &base.encode().unwrap(), 0).unwrap();
        let prepared = initial.begin(&base, PORTS, FIRST, 2).unwrap();
        let aborted = prepared.abort().unwrap();
        let retried = aborted.begin(&base, PORTS, RETRY, 2).unwrap();
        let committed = retried.finish().unwrap();
        let row = |routes: &Routes, revision, version| Entry {
            key: CONFIG.to_vec(),
            value: routes.encode(&base).unwrap(),
            created: ORIGIN,
            revision,
            version,
            lease: 0,
        };
        catalog.install(row(&initial, 5, 1), ORIGIN).unwrap();
        catalog.install(row(&prepared, 8, 2), ORIGIN).unwrap();
        let (first_view, revision) = root.routed().unwrap();
        assert_eq!(revision, 8);
        let target = first_view.destination().unwrap();
        assert_large_pins(&first_view.shards, &base.members.ids);
        assert_large_pins(
            &target.shards,
            &[base.members.ids.as_slice(), &FIRST].concat(),
        );
        assert!(!first_view.tolerate_one && !target.tolerate_one);
        assert!(Arc::ptr_eq(
            &first_view.shards[0][0].owner,
            &target.shards[0][0].owner
        ));

        let dropped = catalog.install(row(&aborted, 9, 3), ORIGIN).unwrap();
        assert_eq!(dropped.aborted_from, Some(8));
        let (active, revision) = root.routed().unwrap();
        assert_eq!(revision, 9);
        assert!(active.tolerate_one && active.destination().is_none());
        assert_large_pins(&active.shards, &base.members.ids);

        catalog.install(row(&retried, 10, 4), ORIGIN).unwrap();
        let (current, revision) = root.routed().unwrap();
        assert_eq!(revision, 10);
        let retry_target = current.destination().unwrap();
        let retry_ids = [base.members.ids.as_slice(), &RETRY].concat();
        assert_large_pins(&retry_target.shards, &retry_ids);
        assert_large_pins(
            &target.shards,
            &[base.members.ids.as_slice(), &FIRST].concat(),
        );
        assert!(!Arc::ptr_eq(
            &target.shards[groups][0].owner,
            &retry_target.shards[groups][0].owner
        ));
        // A different proposal cannot stand in for the exact prepared revision.
        let changed = aborted.begin(&base, PORTS, FIRST, 2).unwrap();
        assert!(catalog.install(row(&changed, 10, 4), ORIGIN).is_err());
        let wrong_commit = changed.finish().unwrap();
        assert!(catalog.install(row(&wrong_commit, 11, 5), ORIGIN).is_err());

        let committed_row = row(&committed, 11, 5);
        catalog.install(committed_row.clone(), ORIGIN).unwrap();
        for router in {
            let cold = Arc::new(Catalog::new(&base).unwrap());
            cold.install(committed_row, ORIGIN).unwrap();
            [root.clone(), base_router(cold).unwrap()]
        } {
            let (current, revision) = router.routed().unwrap();
            assert_eq!(revision, 11);
            assert!(current.tolerate_one && current.destination().is_none());
            assert_large_pins(&current.shards, &retry_ids);
            assert!(Views::build(&current, &committed).is_err());
        }
    }
}

#[tokio::test]
async fn standard_bootstrap_still_issues_the_original_raw_pins() {
    let mut base = large_config(2);
    base.members.large = false;
    let peers = base.connect_members().unwrap();
    for (peer, id) in peers.iter().flatten().zip(&base.members.ids) {
        assert_eq!(peer.replica.as_ref(), Some(&incoming::member_header(id)));
    }
}
