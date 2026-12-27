//! Drive grouped two-copy publication through the three pinned fake voters.
use super::*;
use crate::incoming::member_header;
use hyper::header::HeaderValue;

const DEBT_LIMIT: u64 = 4096;
// Deliberately reverse digest order so a sorted plan spends the last slot on
// the wrong caller. The resident goes last to check renewal after refusal.
const OLDEST: Blob = ([0xf0; 32], 4096);
const NEXT: Blob = ([0x10; 32], 4096);
const RESIDENT: Blob = ([0x80; 32], 4096);

fn pins() -> [HeaderValue; 3] {
    [1, 2, 3].map(|id| member_header(&[id; 32]))
}

fn ticket((digest, size): Blob) -> Vec<u8> {
    [FIXTURE_DEBT_PREFIX, &digest, &size.to_be_bytes()].concat()
}

fn debt_count(value: u64) -> Put {
    put(
        FIXTURE_DEBT_KEY,
        record::seal(FIXTURE_DEBT_KEY, &value.to_be_bytes()),
    )
}

async fn publish(
    catalog: &Catalog,
    admitted: &[HeaderValue],
    revision: i64,
    items: &[Blob],
) -> Result<Vec<Result<(), Status>>, Status> {
    let _turn = catalog.batch_publication_turn().await.unwrap();
    catalog
        .publish_degraded_group(admitted, revision, items)
        .await
}

#[tokio::test]
async fn grouped_debt_spends_the_last_receipt_slot_in_fifo_order() {
    last_slot(OBJECT_LIMIT - 2, 0).await;
}

#[tokio::test]
async fn grouped_debt_spends_the_last_ticket_in_fifo_order() {
    let unrelated = DEBT_LIMIT - 2;
    last_slot(unrelated, unrelated).await;
}

async fn last_slot(unrelated_receipts: u64, unrelated_tickets: u64) {
    let f = Fixture::start_two_copy([unrelated_receipts, 0, 0]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[RESIDENT]).await.unwrap();
    let (revision, old_receipt, old_ticket, writes, commits) = {
        let mut ledger = f.ledger();
        // This bounded fixture holds only the affected rows. Model unrelated
        // tickets in the sealed counter, backed by the baseline receipts.
        if unrelated_tickets != 0 {
            ledger.write([debt_count(unrelated_tickets + 1)]);
        }
        (
            ledger.rows[CONFIG].revision,
            ledger.rows[&object(RESIDENT)].encode_to_vec(),
            ledger.rows[&ticket(RESIDENT)].clone(),
            ledger.calls.writes.iter().sum::<usize>(),
            ledger.calls.committed,
        )
    };

    let outcomes = publish(c, &pins(), revision, &[OLDEST, NEXT, RESIDENT])
        .await
        .unwrap();
    assert_eq!(
        outcomes
            .into_iter()
            .map(|outcome| outcome.map_err(|error| error.code()))
            .collect::<Vec<_>>(),
        [Ok(()), Err(Code::ResourceExhausted), Ok(())]
    );

    let ledger = f.ledger();
    let cut = ledger.revision;
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), writes + 1);
    assert_eq!(ledger.calls.committed, commits + 1);
    assert_eq!(ledger.rows[CONFIG].revision, revision);
    assert_eq!(ledger.rows[&object(RESIDENT)].encode_to_vec(), old_receipt);
    let renewed = &ledger.rows[&ticket(RESIDENT)];
    assert_eq!(renewed.created, old_ticket.created);
    assert_eq!(renewed.version, old_ticket.version + 1);
    assert_eq!(renewed.value, old_ticket.value);
    assert_eq!(renewed.lease, 0);
    for key in [object(OLDEST), ticket(OLDEST)] {
        let row = &ledger.rows[&key];
        assert_eq!((row.created, row.version, row.lease), (cut, 1, 0));
        assert_eq!(record::open(&key, &row.value).unwrap(), ledger.fingerprint);
    }
    for key in [
        object(OLDEST),
        ticket(OLDEST),
        ticket(RESIDENT),
        USAGE_KEY.to_vec(),
        FIXTURE_DEBT_KEY.to_vec(),
    ] {
        assert_eq!(ledger.rows[&key].revision, cut);
    }
    assert!(!ledger.rows.contains_key(&object(NEXT)));
    assert!(!ledger.rows.contains_key(&ticket(NEXT)));
    assert_eq!(ledger.rows.len(), 7);
    assert_eq!(
        Usage::decode(&ledger.rows[USAGE_KEY].value).unwrap().blobs,
        unrelated_receipts + 2
    );
    assert_eq!(
        record::open(FIXTURE_DEBT_KEY, &ledger.rows[FIXTURE_DEBT_KEY].value).unwrap(),
        (unrelated_tickets + 2).to_be_bytes()
    );
}

#[tokio::test]
async fn grouped_debt_rejects_stale_revision_and_reordered_pins_before_mutation() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let stale = c.snapshot(&[]).await.unwrap().epoch.revision;
    f.ledger().rewrite_config(0);
    let current = f.ledger().rows[CONFIG].revision;
    let mut wrong_order = pins();
    wrong_order.swap(0, 1);
    let items = [OLDEST, NEXT];
    assert!(publish(c, &pins(), stale, &items).await.is_err());
    assert!(publish(c, &wrong_order, current, &items).await.is_err());
    let ledger = f.ledger();
    ledger.assert_read_only();
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn grouped_debt_cannot_commit_after_config_moves_at_compare() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let revision = c.snapshot(&[]).await.unwrap().epoch.revision;
    f.fault(Fault::RewriteConfig { lease: 0 });
    assert!(
        publish(c, &pins(), revision, &[OLDEST, NEXT])
            .await
            .is_err()
    );

    let ledger = f.ledger();
    assert!(ledger.rows[CONFIG].revision > revision);
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
    assert_eq!(ledger.calls.committed, 0);
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn grouped_debt_lost_reply_keeps_one_commit_without_replay_or_ack() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let revision = c.snapshot(&[]).await.unwrap().epoch.revision;
    f.fault(Fault::LoseReply);
    let items = [OLDEST, NEXT];
    let error = publish(c, &pins(), revision, &items).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);

    let ledger = f.ledger();
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
    assert_eq!(ledger.calls.committed, 1);
    ledger.assert_accounting([2, 0, 0]);
    for key in items
        .into_iter()
        .flat_map(|blob| [object(blob), ticket(blob)])
    {
        let row = &ledger.rows[&key];
        assert_eq!((row.revision, row.version), (ledger.revision, 1));
    }
}

#[tokio::test]
async fn grouped_debt_requotes_a_definite_conflict_without_double_charging() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let snapshot = c.snapshot(&[]).await.unwrap();
    let receipt = object(OLDEST);
    let obligation = ticket(OLDEST);
    f.fault(Fault::Concurrent(vec![
        put(&receipt, record::seal(&receipt, &c.fingerprint)),
        put(&obligation, record::seal(&obligation, &c.fingerprint)),
        put(USAGE_KEY, usage([1, 0, 0])),
        debt_count(1),
    ]));

    let outcomes = publish(c, &pins(), snapshot.epoch.revision, &[OLDEST, NEXT])
        .await
        .unwrap();
    assert_eq!(outcomes.len(), 2);
    outcomes.into_iter().for_each(|outcome| outcome.unwrap());

    let ledger = f.ledger();
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 2);
    assert_eq!(ledger.calls.committed, 1);
    ledger.assert_accounting([2, 0, 0]);
    assert_eq!(ledger.rows[&receipt].revision, snapshot.cut + 1);
    assert_eq!(ledger.rows[&obligation].created, snapshot.cut + 1);
    assert_eq!(ledger.rows[&obligation].version, 2);
    assert_eq!(ledger.rows[&obligation].revision, ledger.revision);
    for key in [object(NEXT), ticket(NEXT)] {
        assert_eq!(ledger.rows[&key].created, ledger.revision);
    }
}
