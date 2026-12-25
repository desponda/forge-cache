//! Verify definitive compare failures and lost replies against the KV ledger.
use super::*;
use crate::frontend::cluster::catalog::routing::Epoch;

const FIRST_APPEND: [u16; 3] = [4, 5, 6];
const SECOND_APPEND: [u16; 3] = [7, 8, 9];

async fn prepare(catalog: &Catalog, active: &Epoch, ports: [u16; 3]) -> Arc<Epoch> {
    let pins = ports.map(|port| [port as u8; 32]);
    let pending = active.routes.begin(&catalog.base, ports, pins, 2).unwrap();
    catalog.advance(active, &pending, None).await.unwrap()
}

async fn finish(catalog: &Catalog, pending: &Epoch) -> Arc<Epoch> {
    let worker = catalog.claim(pending, None).await.unwrap();
    catalog
        .advance(pending, &pending.routes.finish().unwrap(), Some(worker))
        .await
        .unwrap()
}

#[tokio::test]
async fn delayed_action_loses_to_abort_and_old_evidence_cannot_cross_two_appends() {
    let fixture = Fixture::start([0; 3]).await;
    let idle = &fixture.catalog;
    let controller = Catalog::new(&idle.base).unwrap();
    let initial = idle.snapshot(&[]).await.unwrap().epoch;
    assert!(
        idle.put_action_at(ACTION, 1, b"original", Some(initial.revision))
            .await
            .unwrap()
    );
    let pending = prepare(&controller, &initial, FIRST_APPEND).await;
    idle.ready().await.unwrap();
    let action = record::action_key(ACTION, 1);
    let original = fixture.ledger().rows[&action].clone();
    let aborted = pending.routes.abort().unwrap();

    // Abort after the action's snapshot, immediately before its CAS. A
    // definite compare failure must leave the old result and quota intact.
    fixture.fault(Fault::Concurrent(vec![put(
        CONFIG,
        aborted.encode(&idle.base).unwrap(),
    )]));
    assert!(
        !idle
            .put_action_at(ACTION, 1, b"stale", Some(pending.revision))
            .await
            .unwrap()
    );
    let stopped = idle.installed().unwrap().unwrap();
    assert_eq!(
        (stopped.routes.current.generation, stopped.routes.aborts),
        (1, 1)
    );
    assert!(stopped.routes.next.is_none());
    {
        let mut ledger = fixture.ledger();
        assert_eq!(ledger.rows[&action].revision, original.revision);
        assert_eq!(ledger.rows[&action].value, original.value);
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 3);
        assert_eq!(ledger.calls.committed, 2);
        ledger.assert_accounting([0, 1, 8]);
        // Each experiment retains the fixture's 32-call loop guard. The
        // next phase deliberately performs two full three-mutation appends.
        assert_eq!(ledger.calls.reads, 9);
        ledger.calls = Calls::default();
    }

    // Reuse the exact retired triple, activate it, then activate another
    // triple without the original writer taking a catalog snapshot.
    let retried = prepare(&controller, &stopped, FIRST_APPEND).await;
    let second = finish(&controller, &retried).await;
    let next = prepare(&controller, &second, SECOND_APPEND).await;
    let third = finish(&controller, &next).await;
    assert_eq!(third.routes.current.generation, 3);
    assert_eq!(
        third.routes.current.added,
        [(FIRST_APPEND, 2), (SECOND_APPEND, 2)]
    );
    assert_eq!(
        idle.installed().unwrap().unwrap().revision,
        stopped.revision
    );

    let attempted = fixture.ledger().calls.writes;
    assert_eq!(attempted.iter().sum::<usize>(), 6);
    assert_eq!(fixture.ledger().calls.committed, 6);
    for stale in [pending.revision, second.revision] {
        assert!(!idle.publish_at(&[FIRST], Some(stale)).await.unwrap());
        assert!(
            !idle
                .put_action_at(ACTION, 1, b"stale", Some(stale))
                .await
                .unwrap()
        );
    }
    let installed = idle.installed().unwrap().unwrap();
    assert_eq!(installed.revision, third.revision);
    assert_eq!(installed.bytes, third.bytes);
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.calls.writes, attempted);
        assert_eq!(ledger.rows[CONFIG].value, third.bytes);
        assert_eq!(ledger.rows[&action].revision, original.revision);
        assert_eq!(ledger.rows[&action].value, original.value);
        assert!(!ledger.rows.contains_key(&object(FIRST)));
    }
    assert!(
        idle.put_action_at(ACTION, 1, b"fresh", Some(third.revision))
            .await
            .unwrap()
    );
    assert_eq!(idle.action(ACTION, 1).await.unwrap(), b"fresh");
}

#[tokio::test]
async fn lost_finish_reply_after_exact_takeover_observes_one_commit() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let pending = prepare(catalog, &active, FIRST_APPEND).await;
    let old = catalog.claim(&pending, None).await.unwrap();
    let successor = Catalog::new(&catalog.base).unwrap();
    let takeover = successor.claim(&pending, Some(old.0)).await.unwrap();
    assert!(takeover.0 > old.0);
    let finished = pending.routes.finish().unwrap();

    // The old worker still has the exact CONFIG fence. Only its obsolete
    // worker comparison can stop this delayed finish.
    let attempted = fixture.ledger().calls.writes.iter().sum::<usize>();
    let committed = fixture.ledger().calls.committed;
    assert!(
        catalog
            .advance(&pending, &finished, Some(old))
            .await
            .is_err()
    );
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), attempted + 1);
        assert_eq!(ledger.calls.committed, committed);
        assert_eq!(ledger.rows[CONFIG].revision, pending.revision);
        assert_eq!(ledger.rows[CONFIG].value, pending.bytes);
    }

    // The current worker commits, but the simulated peer drops its reply.
    // Readback of the exact intended state resolves the ambiguity. The
    // writer must never attempt the mutation again on any voter.
    fixture.fault(Fault::LoseReply);
    let observed = successor
        .advance(&pending, &finished, Some(takeover))
        .await
        .unwrap();
    assert_eq!(observed.routes.current.generation, 2);
    assert!(observed.routes.next.is_none());
    assert_eq!(observed.bytes, finished.encode(&catalog.base).unwrap());
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), attempted + 2);
    assert_eq!(ledger.calls.committed, committed + 1);
    assert_eq!(ledger.rows[CONFIG].revision, takeover.0 + 1);
    assert_eq!(ledger.rows[CONFIG].version, 3);
    assert_eq!(ledger.rows[CONFIG].revision, observed.revision);
    assert_eq!(ledger.rows[CONFIG].value, observed.bytes);
}
