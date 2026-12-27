//! Exercise the combined action and receipt read against the real voter client.
use super::*;
use crate::api::{ActionResult, Digest, ExecutedActionMetadata, OutputFile};

const OUTPUTS: u8 = 16;
const ACTION_BYTES: usize = 1 << 20;
const FILE_BYTES: u64 = 4096;

fn workload() -> (Vec<Blob>, Vec<u8>) {
    let blobs: Vec<_> = (1..=OUTPUTS).map(|i| ([i; 32], FILE_BYTES)).collect();
    let mut result = ActionResult {
        output_files: blobs
            .iter()
            .enumerate()
            .map(|(index, (digest, size))| OutputFile {
                path: format!("output-{index}"),
                digest: Some(Digest {
                    hash: digest.iter().map(|byte| format!("{byte:02x}")).collect(),
                    size_bytes: *size as i64,
                }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    // At this size both length prefixes occupy three bytes, and the
    // execution_metadata wrapper and worker string each have a one-byte tag.
    let worker_bytes = ACTION_BYTES - result.encoded_len() - 8;
    result.execution_metadata = Some(ExecutedActionMetadata {
        worker: "w".repeat(worker_bytes),
        ..Default::default()
    });
    let payload = result.encode_to_vec();
    assert_eq!(payload.len(), ACTION_BYTES);
    // Dependency enumeration uses a set. Receipt request order is
    // asserted separately below against the actual voter rows.
    let mut actual = crate::actions::stored_dependencies(&payload).unwrap();
    actual.sort_unstable();
    assert_eq!(actual, blobs);
    (blobs, payload)
}

fn assert_rows(snapshot: &Snapshot, keys: &[Vec<u8>], payload: &[u8], fingerprint: &Key) {
    assert_eq!(snapshot.usage.blobs, u64::from(OUTPUTS));
    assert_eq!(snapshot.usage.actions, 1);
    assert_eq!(snapshot.usage.action_bytes, ACTION_BYTES as u64);
    assert_eq!(snapshot.rows.len(), keys.len());

    let mut rows = snapshot.rows.iter().zip(keys).map(|(row, key)| {
        let row = row.as_ref().unwrap();
        assert_eq!(&row.key, key);
        row
    });
    let action = rows.next().unwrap();
    assert_eq!(action.value.len(), ACTION_BYTES + 33);
    assert_eq!(
        record::open_action(&action.key, &action.value).unwrap(),
        payload
    );
    for receipt in rows {
        assert_eq!(receipt.value.len(), 65);
        assert_eq!((receipt.version, receipt.revision), (1, receipt.created));
        assert_eq!(
            record::open(&receipt.key, &receipt.value).unwrap(),
            fingerprint
        );
    }
}

#[tokio::test]
async fn maximum_action_and_sixteen_receipts_fit_cold_warm_and_marked_reload() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let operator = &fixture.catalog;
    let (blobs, payload) = workload();
    operator.publish(&blobs).await.unwrap();
    let action_key = record::action_key(ACTION, 1);
    {
        // The fake voter caps request decoding at 128 KiB. Seed the large
        // value directly and exercise the production client on every read.
        let mut ledger = fixture.ledger();
        ledger.write([
            put(
                &action_key,
                record::seal_action(&action_key, &payload).unwrap(),
            ),
            put(
                USAGE_KEY,
                usage([u64::from(OUTPUTS), 1, ACTION_BYTES as u64]),
            ),
        ]);
    }
    let mut keys = vec![action_key];
    // Deliberately request the receipts in descending key order.
    keys.extend(blobs.iter().rev().copied().map(object));

    let reader = Catalog::new(&operator.base).unwrap();
    fixture.ledger().calls = Calls::default();
    let cold = reader.snapshot(&keys).await.unwrap();
    assert_rows(&cold, &keys, &payload, &operator.fingerprint);
    assert_eq!(cold.epoch.bytes, operator.config);
    let initial_revision = cold.epoch.revision;
    drop(cold);
    assert_eq!(fixture.ledger().calls.reads, 1);
    let warm = reader.snapshot(&keys).await.unwrap();
    assert_rows(&warm, &keys, &payload, &operator.fingerprint);
    assert_eq!(warm.epoch.revision, initial_revision);
    drop(warm);
    assert_eq!(fixture.ledger().calls.reads, 2);
    fixture.ledger().assert_read_only();

    let epoch = operator.snapshot(&[]).await.unwrap().epoch;
    let protected = operator
        .advance(&epoch, &epoch.routes.protect_turnover().unwrap(), None)
        .await
        .unwrap();
    let cohort: Vec<_> = {
        let ledger = fixture.ledger();
        blobs
            .iter()
            .map(|&(key, size)| (key, size, ledger.rows[&object((key, size))].created))
            .collect()
    };
    let marked = protected.routes.mark_turnover(cohort.clone()).unwrap();
    let marked_bytes = marked.encode(&operator.base).unwrap();
    assert!(
        operator
            .client
            .turnover(
                (&protected.bytes, protected.revision),
                marked_bytes.clone(),
                &cohort,
                None
            )
            .await
            .unwrap()
    );

    fixture.ledger().calls = Calls::default();
    let reloaded = reader.snapshot(&keys).await.unwrap();
    assert_rows(&reloaded, &keys, &payload, &operator.fingerprint);
    assert_eq!(reloaded.epoch.bytes, marked_bytes);
    assert_eq!(reloaded.epoch.routes.marked(), cohort);
    assert!(reloaded.epoch.revision > initial_revision);
    assert_eq!(
        fixture.ledger().calls.reads,
        2,
        "one stale compare and one reload"
    );
    fixture.ledger().assert_read_only();
}
