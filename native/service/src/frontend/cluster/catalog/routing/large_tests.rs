use super::*;
use crate::frontend::cluster::catalog::{CONFIG, base_router, config::large_tests::large_config};

fn assert_large_pins(peers: &[[Frontend; 3]], base: &Config) {
    assert_eq!(peers.len(), base.groups.len());
    for (peer, id) in peers.iter().flatten().zip(&base.members.ids) {
        let expected = format!("large-v1.{}", format!("{:02x}", id[0]).repeat(32));
        assert_eq!(peer.replica.as_ref().unwrap().to_str().unwrap(), expected);
    }
}

#[tokio::test]
async fn bootstrapped_and_rebuilt_large_views_keep_only_typed_pins() {
    for groups in [1, 2] {
        let base = large_config(groups);
        assert_large_pins(&base.connect_members().unwrap(), &base);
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
        assert_large_pins(&routed.shards, &base);

        // Exercise view construction independently of typed bootstrap
        // connection setup. An old pin on the base peer cannot survive it.
        let mut stale = root.clone();
        Arc::make_mut(&mut stale.shards)[0][0].replica =
            Some(incoming::member_header(&base.members.ids[0]));
        let view = Views::build(&stale, &epoch.routes).unwrap();
        assert!(view.next.is_none());
        assert_large_pins(&view.current.shards, &base);

        // Identical bootstrap bytes at a newer modification revision cannot
        // reopen a replacement or reset the pinned catalog origin.
        let mut rewritten = row;
        rewritten.revision += 1;
        rewritten.version += 1;
        assert!(catalog.install(rewritten, 5).is_err());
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
