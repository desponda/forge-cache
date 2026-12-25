//! Observe acknowledgements and quota refusals independently of queue order.
use super::*;

const BLOCK: usize = 4096;

async fn open(root: &TestRoot, dir: &Path, strict: bool) -> (Service, WireClient) {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_MAX_BYTES", (2 * BLOCK).to_string())
        .env("TOKIO_WORKER_THREADS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let owner = root
        .start(command, STARTUP_TIMEOUT)
        .expect("start bounded owner");
    let client = WireClient::connect(owner.ready.address.into(), None).await;
    (owner, client)
}

async fn upload(
    mut client: WireClient,
    target: &Blob,
    id: &str,
    data: &[u8],
) -> Result<Vec<u8>, Status> {
    let offset = BLOCK / 2;
    client
        .write(vec![
            write_frame(&target.upload(id), 0, false, &data[..offset]),
            write_frame("", offset as i64, true, &data[offset..]),
        ])
        .await
}

async fn batch_outcomes(mut client: WireClient, items: &[(&Digest, &[u8], i64)]) -> Vec<i32> {
    let reply = unary(&mut client, BATCH_UPDATE, updates("", 1, items))
        .await
        .unwrap();
    let rows = WriteBatch::decode(reply.as_slice()).unwrap().items;
    assert_eq!(rows.len(), items.len());
    rows.into_iter()
        .zip(items)
        .map(|(row, (expected, _, _))| {
            assert_eq!(row.digest.as_ref(), Some(*expected));
            wire_status(row.status)
        })
        .collect()
}

fn committed(reply: Vec<u8>) {
    assert_eq!(
        WriteState::decode(reply.as_slice()).unwrap().size,
        BLOCK as i64
    );
}

#[tokio::test]
async fn mixed_upload_acknowledgements_survive_quota_contention_and_strict_reopen() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("mixed-upload-outcomes").unwrap();
    let [
        resident,
        batch_candidate,
        stream_candidate,
        invalid_only,
        counterfeit,
    ] = [31, 32, 33, 34, 35].map(|tag| Blob::new(vec![tag; BLOCK]));
    let (mut owner, mut client) = open(&root, &dir, false).await;
    batch_write(&mut client, &[&resident]).await;

    let candidate = [(&batch_candidate.digest, batch_candidate.data.as_slice(), 0)];
    let mixed = [
        (&resident.digest, counterfeit.data.as_slice(), 0),
        (&resident.digest, resident.data.as_slice(), 0),
        (&invalid_only.digest, counterfeit.data.as_slice(), 0),
    ];
    let (batch, mixed, competing, duplicate, wrong_duplicate, wrong_unique) = tokio::join!(
        batch_outcomes(client.clone(), &candidate),
        batch_outcomes(client.clone(), &mixed),
        upload(
            client.clone(),
            &stream_candidate,
            "stream",
            &stream_candidate.data
        ),
        upload(client.clone(), &resident, "duplicate", &resident.data),
        upload(
            client.clone(),
            &resident,
            "invalid-duplicate",
            &counterfeit.data
        ),
        upload(
            client.clone(),
            &invalid_only,
            "invalid-unique",
            &counterfeit.data
        ),
    );
    committed(duplicate.unwrap());
    expect_error(wrong_duplicate, Code::InvalidArgument);
    expect_error(wrong_unique, Code::InvalidArgument);
    assert_eq!(
        mixed,
        [
            Code::InvalidArgument as i32,
            0,
            Code::InvalidArgument as i32
        ]
    );

    // Only one additional block fits. The actual replies choose the
    // acknowledged identity and the one that must remain unpublished.
    let (winner, loser) = match competing {
        Ok(reply) => {
            committed(reply);
            assert_eq!(batch[0], Code::ResourceExhausted as i32);
            (&stream_candidate, &batch_candidate)
        }
        Err(error) => {
            assert_eq!(error.code(), Code::ResourceExhausted);
            assert_eq!(batch[0], Code::Ok as i32);
            (&batch_candidate, &stream_candidate)
        }
    };
    drop(client);
    crash(&mut owner);
    let (owner, mut client) = open(&root, &dir, true).await;
    let absent = [loser, &invalid_only, &counterfeit];
    let mut ledger = vec![
        (&resident.digest, Code::Ok, resident.data.as_slice()),
        (&winner.digest, Code::Ok, winner.data.as_slice()),
    ];
    ledger.extend(absent.map(|blob| (&blob.digest, Code::NotFound, &[][..])));
    batch_read(&mut client, &ledger).await;
    for blob in absent {
        unpublished(&mut client, &blob.upload("probe"), &blob.resource()).await;
    }
    let wire = unary(
        &mut client,
        QUERY_WRITE,
        resource_request(&winner.upload("probe")),
    )
    .await
    .unwrap();
    let status = WriteState::decode(wire.as_slice()).unwrap();
    assert!(status.complete);
    assert_eq!(status.size, BLOCK as i64);
    assert_eq!(
        fs::read(dir.join("payload.v1.seg")).unwrap(),
        [resident.data.as_slice(), winner.data.as_slice()].concat()
    );
    drop(client);
    // Let the single-threaded runtime drive the HTTP/2 close while the
    // child drains, instead of blocking the same runtime waiting for exit.
    tokio::task::spawn_blocking(move || stop(owner))
        .await
        .unwrap();
}
