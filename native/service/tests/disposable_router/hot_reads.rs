//! An actual owner outage distinguishes retained CAS bytes from origin reads.
use super::*;
use tokio::time::timeout;
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};
use wire_client::action_result;

async fn wrong_lengths(node: &Service, item: &Blob) {
    let channel = Endpoint::from_shared(format!("http://{}", node.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy();
    let mut cas = ContentAddressableStorageClient::new(channel.clone());
    let mut streams = ByteStreamClient::new(channel);
    let exact = digest(&item.data);
    let wrong = [-1, 1].map(|delta| {
        let mut id = exact.clone();
        id.size_bytes += delta;
        id
    });

    timeout(RPC, async {
        // Put a real hit between the wrong lengths to catch hash-only keys
        // and misplaced replies in a single response.
        let digests = [wrong[0].clone(), exact, wrong[1].clone()];
        let reply = cas
            .batch_read_blobs(BatchReadBlobsRequest {
                digests: digests.to_vec(),
                digest_function: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.responses.len(), digests.len());
        for (i, (row, expected)) in reply.responses.iter().zip(&digests).enumerate() {
            assert_eq!(row.digest.as_ref(), Some(expected));
            assert_eq!(row.compressor, 0);
            let actual = row.status.as_ref().map_or(0, |status| status.code);
            if i == 1 {
                assert_eq!(actual, Code::Ok as i32);
                assert_eq!(row.data.as_ref(), item.data.as_slice());
            } else {
                assert_eq!(actual, Code::NotFound as i32);
                assert!(row.data.is_empty());
            }
        }
        for id in wrong {
            error(
                streams
                    .read(ReadRequest {
                        resource_name: format!("blobs/{}/{}", id.hash, id.size_bytes),
                        ..Default::default()
                    })
                    .await,
                Code::NotFound,
            );
        }
    })
    .await
    .expect("wrong-length lookup deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_router_hot_reads_share_verified_bytes_and_keep_authority_separate() {
    let root = TestRoot::new().unwrap();
    let owner_dir = root.store("hot-owner").unwrap();
    prepare(&owner_dir);
    let mut backend = owner(&root, &owner_dir, 0);
    let dir = root.store("hot-router").unwrap();
    let port = backend.ready.address.port().to_string();
    let initialized = process::output(
        cli().arg("disposable-init").arg(&dir).arg(port),
        START,
        4096,
    )
    .expect("bounded disposable-init");
    assert!(initialized.status.success(), "{initialized:?}");

    let mut command = cli();
    command
        .arg("disposable-router")
        .arg(&dir)
        .arg("0")
        .env("FORGE_FRONTEND_RAM_BYTES", (1 << 20).to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
        .env("FORGE_FRONTEND_RAM_COALESCE", "1");
    let mut service = root
        .start(command, START)
        .expect("RAM-enabled router ready");
    let client = Client::new(&service);

    let [batch, stream, mixed, duplicate, partial] = [1, 2, 3, 4, 5].map(|tag| {
        let bytes: Vec<_> = (0..8192).map(|i| ((i + tag) % 251) as u8).collect();
        Blob::new(&bytes)
    });
    client
        .put(&[&batch, &stream, &mixed, &duplicate, &partial])
        .await;
    for _ in 0..2 {
        client.read(&[&batch], &[Code::Ok]).await;
        client.stream(&stream, 0, 0, Code::Ok).await;
    }
    // The probation marker must be shared as well as the admitted bytes.
    client.stream(&mixed, 0, 0, Code::Ok).await;
    client.read(&[&mixed], &[Code::Ok]).await;
    client.read(&[&duplicate, &duplicate], &[Code::Ok; 2]).await;
    for _ in 0..2 {
        client.stream(&partial, 117, 311, Code::Ok).await;
    }
    // A full read after those ranges must still be the first verified fill.
    client.stream(&partial, 0, 0, Code::Ok).await;
    let action = digest(b"hot bytes are not action proof");
    let result = action_result(&[&batch], None);
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    assert_eq!(client.action(&action).await.unwrap(), result);

    assert!(backend.terminate(START).unwrap().status.success());
    // Wait only on authoritative presence to settle the transport. The
    // evidence reads below are single attempts against the stopped owner.
    client.ready_for(&[&batch], &[&batch]).await;

    client.stream(&batch, 0, 0, Code::Ok).await;
    client.stream(&batch, 117, 311, Code::Ok).await;
    client
        .read(
            &[&stream, &duplicate, &mixed, &partial],
            &[Code::Ok, Code::NotFound, Code::Ok, Code::NotFound],
        )
        .await;
    client.stream(&duplicate, 0, 0, Code::NotFound).await;
    client.stream(&partial, 117, 311, Code::NotFound).await;
    wrong_lengths(&service, &batch).await;

    error(client.query(&batch).await, Code::NotFound);
    error(client.action(&action).await, Code::NotFound);
    error(
        client
            .update(&digest(b"new action during outage"), &result)
            .await,
        Code::FailedPrecondition,
    );
    error(client.upload(&batch).await, Code::Unavailable);
    client
        .write(&[&stream], &[Code::Unavailable])
        .await
        .unwrap();
    assert!(service.terminate(START).unwrap().status.success());
}
