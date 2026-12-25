//! Prepared input validation is independent of the current stored bytes.
use super::*;
use std::{fs, os::unix::fs::FileExt};

const LEFT_DUPLICATE: Item = Item::exact(LEFT, Code::Ok);
const BAD_SEED: Item = Item::wrong(SEED);

async fn verify_items(mut cas: CasClient<Channel>, expected: &[(&[u8], Code)]) {
    let reply = cas
        .batch_read_blobs(request(BatchReadBlobsRequest {
            digests: expected.iter().map(|(bytes, _)| digest(bytes)).collect(),
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.responses.len(), expected.len());
    for (row, &(bytes, code)) in reply.responses.into_iter().zip(expected) {
        assert_eq!(row.digest, Some(digest(bytes)));
        assert_eq!(row.compressor, 0);
        assert_eq!(row.status.as_ref().map_or(0, |s| s.code), code as i32);
        assert_eq!(
            row.data.as_ref(),
            if code == Code::Ok { bytes } else { &[] }
        );
    }
}

async fn try_corrupt_batch(mut cas: CasClient<Channel>) {
    // RIGHT fits, so rejecting the corrupt existing object must abort a
    // would-be publication. Repeated and invalid inputs share both digests.
    let inputs = [
        NEW_RIGHT,
        LEFT_DUPLICATE,
        BAD_SEED,
        REFUSED,
        NEW_RIGHT,
        DUPLICATE,
        DUPLICATE,
    ];
    let request = request(BatchUpdateBlobsRequest {
        requests: inputs.into_iter().map(Item::input).collect(),
        digest_function: 1,
        ..Default::default()
    });
    let error = cas.batch_update_blobs(request).await.unwrap_err();
    assert_eq!(error.code(), Code::DataLoss, "{error}");
}

fn rewrite_first_byte(path: &Path, byte: u8) {
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&[byte], 0).unwrap();
    file.sync_data().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warmed_duplicate_checks_cannot_authorize_a_corrupt_mixed_batch() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("duplicate-damage").unwrap();
    let payload = dir.join("payload.v1.seg");
    let owner = start(&root, &dir, false);
    let cas = client(&owner).await;
    update(cas.clone(), &[DUPLICATE, NEW_LEFT]).await;
    let good_prefix = [SEED, LEFT].concat();
    assert_eq!(fs::read(&payload).unwrap(), good_prefix);
    update(
        cas.clone(),
        &[DUPLICATE, BAD_SEED, DUPLICATE, LEFT_DUPLICATE, REFUSED],
    )
    .await;
    verify_items(
        cas.clone(),
        &[(SEED, Code::Ok), (LEFT, Code::Ok), (RIGHT, Code::NotFound)],
    )
    .await;
    assert_eq!(fs::read(&payload).unwrap(), good_prefix);

    let mut damaged = good_prefix.clone();
    damaged[0] ^= 1;
    rewrite_first_byte(&payload, damaged[0]);
    assert_eq!(fs::read(&payload).unwrap(), damaged);

    // Bad input using the same declared digest must still be an item error.
    // The other request supplies the real bytes and must fail at admission.
    // Neither request can borrow the warm proof from the previous RPC.
    let healthy_rpc = [BAD_SEED, LEFT_DUPLICATE, REFUSED, BAD_SEED, LEFT_DUPLICATE];
    timeout(RPC, async {
        tokio::join!(
            update(cas.clone(), &healthy_rpc),
            try_corrupt_batch(cas.clone())
        );
    })
    .await
    .expect("original mixed RPCs must complete");
    verify_items(
        cas,
        &[
            (LEFT, Code::Ok),
            (SEED, Code::DataLoss),
            (RIGHT, Code::NotFound),
            (QUOTA, Code::NotFound),
            (WRONG, Code::NotFound),
        ],
    )
    .await;
    assert_eq!(fs::read(&payload).unwrap(), damaged);
    stop(owner);

    let owner = start(&root, &dir, true);
    let cas = client(&owner).await;
    verify_items(
        cas.clone(),
        &[
            (LEFT, Code::Ok),
            (SEED, Code::DataLoss),
            (RIGHT, Code::NotFound),
        ],
    )
    .await;
    try_corrupt_batch(cas).await;
    assert_eq!(fs::read(&payload).unwrap(), damaged);
    stop(owner);

    // Restore only the injected byte. A clean retry must consume exactly
    // the remaining space, with no unpublished sibling tail to trim.
    rewrite_first_byte(&payload, good_prefix[0]);
    let owner = start(&root, &dir, true);
    let cas = client(&owner).await;
    update(
        cas.clone(),
        &[
            NEW_RIGHT, BAD_SEED, DUPLICATE, REFUSED, NEW_RIGHT, DUPLICATE,
        ],
    )
    .await;
    drop(cas);
    stop(owner);

    let owner = start(&root, &dir, true);
    verify_items(
        client(&owner).await,
        &[
            (SEED, Code::Ok),
            (LEFT, Code::Ok),
            (RIGHT, Code::Ok),
            (QUOTA, Code::NotFound),
            (WRONG, Code::NotFound),
        ],
    )
    .await;
    stop(owner);
    assert_eq!(fs::read(&payload).unwrap(), [SEED, LEFT, RIGHT].concat());
}
