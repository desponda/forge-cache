//! A writer may be paused between any owner response and its catalog CAS.
//! Give the other router the transition just before the commit. No receipt
//! or action may cross the boundary on evidence from the previous layout.
use super::*;
use crate::frontend::cluster::catalog::routes::Routes;

fn prepare(catalog: &Catalog) -> Routes {
    Routes::decode(&catalog.base, &catalog.config, 0)
        .unwrap()
        .begin(&catalog.base, [4, 5, 6], [[4; 32], [5; 32], [6; 32]], 2)
        .unwrap()
}

#[tokio::test]
async fn neither_phase_can_publish_from_old_owner_replies() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let pending = prepare(catalog);
    let active = pending.finish().unwrap();
    for change in [pending, active] {
        let before = catalog.snapshot(&[]).await.unwrap();
        fixture.fault(Fault::Concurrent(vec![put(
            CONFIG,
            change.encode(&catalog.base).unwrap(),
        )]));
        assert!(
            !catalog
                .publish_at(&[FIRST], Some(before.epoch.revision))
                .await
                .unwrap()
        );
        let latest = catalog.snapshot(&[]).await.unwrap();
        assert!(latest.epoch.revision > before.epoch.revision);
        assert_eq!(latest.epoch.origin, before.epoch.origin);
        assert_eq!(latest.usage.blobs, 0);
        assert!(!fixture.ledger().rows.contains_key(&object(FIRST)));
    }
    let revision = catalog.installed().unwrap().unwrap().revision;
    assert!(catalog.publish_at(&[FIRST], Some(revision)).await.unwrap());
    catalog.require(&[FIRST]).await.unwrap();
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.committed, 1);
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn action_change_requires_current_output_proofs() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let before = catalog.snapshot(&[]).await.unwrap();
    let next = prepare(catalog).encode(&catalog.base).unwrap();
    fixture.fault(Fault::Concurrent(vec![put(CONFIG, next)]));
    assert!(
        !catalog
            .put_action_at(FIRST.0, FIRST.1, b"output", Some(before.epoch.revision))
            .await
            .unwrap()
    );
    assert_eq!(
        catalog.action(FIRST.0, FIRST.1).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(fixture.ledger().calls.committed, 0);
}

#[tokio::test]
async fn same_version_different_pins_cannot_replace_a_prepared_append() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let routes = prepare(catalog);
    fixture
        .ledger()
        .write([put(CONFIG, routes.encode(&catalog.base).unwrap())]);
    catalog.ready().await.unwrap();
    let mut switched = routes.finish().unwrap();
    switched.current.ids[4] = [7; 32];
    fixture
        .ledger()
        .write([put(CONFIG, switched.encode(&catalog.base).unwrap())]);
    catalog.ready().await.unwrap_err();
    assert_eq!(
        catalog
            .installed()
            .unwrap()
            .unwrap()
            .routes
            .current
            .generation,
        1
    );
    assert_eq!(fixture.ledger().calls.committed, 0);
}

#[tokio::test]
async fn reader_cannot_apply_a_late_reply_over_a_later_layout() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let old = fixture.ledger().rows[CONFIG].clone();
    let routes = prepare(catalog);
    fixture
        .ledger()
        .write([put(CONFIG, routes.encode(&catalog.base).unwrap())]);
    fixture.ledger().write([put(
        CONFIG,
        routes.finish().unwrap().encode(&catalog.base).unwrap(),
    )]);
    catalog.ready().await.unwrap();
    let prior = catalog.install(old, 1).unwrap();
    assert_eq!(prior.routes.current.generation, 1);
    assert_eq!(
        catalog
            .installed()
            .unwrap()
            .unwrap()
            .routes
            .current
            .generation,
        2
    );
}
