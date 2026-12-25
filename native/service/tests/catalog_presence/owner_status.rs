use super::*;
use wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, WriteRequest,
    byte_stream_client::ByteStreamClient,
};

const STATUS: &str = "/google.bytestream.ByteStream/QueryWriteStatus";

fn resource() -> String {
    let digest = probe_digest();
    format!("blobs/{}/{}", digest.hash, digest.size_bytes)
}

fn upload_resource() -> String {
    format!("uploads/catalog-status/{}", resource())
}

fn published_fixture(config: Vec<u8>) -> MetadataFixture {
    let fingerprint = Sha256::digest(&config);
    let mut fixture = catalog_fixture(config);
    let mut key = b"/forge/v1/b/".to_vec();
    key.extend(Sha256::digest(PROBE));
    key.extend((PROBE.len() as u64).to_be_bytes());
    let mut usage = [0; 24];
    usage[7] = 1;
    fixture.usage = seal(USAGE, &usage);
    fixture.published_probe = Some(Row {
        value: seal(&key, &fingerprint),
        key,
        created: 2,
        revision: 2,
        version: 1,
    });
    fixture
}

async fn assert_voter_receipts(metadata: &MetadataLab) {
    let receipt = metadata.fixture.published_probe.as_ref().unwrap();
    for address in metadata.voters {
        let reply = unary::<_, TransactionReply>(address, TXN, metadata.fixture.probe.clone())
            .await
            .expect("voter must still serve the exact published receipt")
            .into_inner();
        assert!(reply.applied);
        let range = reply.responses[0].range.as_ref().unwrap();
        assert_eq!(range.count, 1);
        assert_eq!(&range.rows, std::slice::from_ref(receipt));
    }
}

async fn bytes_client(service: &Service) -> ByteStreamClient<Channel> {
    let channel = timeout(
        CALL,
        Channel::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect(),
    )
    .await
    .expect("ByteStream connection deadline")
    .unwrap();
    ByteStreamClient::new(channel).max_decoding_message_size(4096)
}

async fn write_probe(owner: &Service) {
    let mut client = bytes_client(owner).await;
    let frame = WriteRequest {
        resource_name: upload_resource(),
        write_offset: 0,
        finish_write: true,
        data: PROBE.to_vec(),
    };
    let reply = timeout(CALL, client.write(tokio_stream::iter([frame])))
        .await
        .expect("owner upload deadline")
        .expect("owner physical acknowledgement")
        .into_inner();
    assert_eq!(reply.committed_size, PROBE.len() as i64);
}

async fn query(service: &Service) -> Result<QueryWriteStatusResponse, Status> {
    unary::<_, QueryWriteStatusResponse>(
        service.ready.address,
        STATUS,
        QueryWriteStatusRequest {
            resource_name: upload_resource(),
        },
    )
    .await
    .map(Response::into_inner)
}

async fn assert_complete(service: &Service) {
    let reply = query(service).await.expect("present committed upload");
    assert!(reply.complete);
    assert_eq!(reply.committed_size, PROBE.len() as i64);
}

async fn assert_readable(service: &Service) {
    let mut client = bytes_client(service).await;
    timeout(CALL, async {
        let mut body = client
            .read(ReadRequest {
                resource_name: resource(),
                read_offset: 0,
                read_limit: 0,
            })
            .await
            .expect("read survives loss of one physical copy")
            .into_inner();
        let mut remaining = PROBE;
        while let Some(frame) = body.message().await.unwrap() {
            assert!(!frame.data.is_empty() && remaining.starts_with(&frame.data));
            remaining = &remaining[frame.data.len()..];
        }
        assert!(remaining.is_empty(), "short read");
    })
    .await
    .expect("verified read deadline");
}

fn evict_stopped_owner(dir: &Path) {
    let mut store = forge_service::store::Store::open_existing(dir, 16 << 20, 1024, 4096).unwrap();
    let key = Sha256::digest(PROBE).into();
    assert_eq!(
        store
            .evict(key, |_| unreachable!("no actions in this fixture"))
            .unwrap(),
        Some((0, PROBE.len() as u64))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_receipt_requires_current_owner_write_status() {
    let root = TestRoot::new().unwrap();
    let paths = ["first", "second", "third"].map(|name| root.store(name).unwrap());
    let mut owners = paths
        .each_ref()
        .map(|path| root.start(root.owner(path, 0), START).unwrap());
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (first, second, third) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let pins = [first, second, third];

    // Seed the physical copies through the real wire path and freeze the
    // matching immutable receipt on the three independently queried voters.
    for owner in &owners {
        write_probe(owner).await;
        assert_complete(owner).await;
    }
    let mut metadata = start_metadata(&root, ports, pins, published_fixture).await;
    let mut route = start_router(&root, &metadata.config);
    assert_voter_receipts(&metadata).await;
    assert_complete(&route).await;

    for owner in &mut owners {
        stop(owner);
    }
    assert_voter_receipts(&metadata).await;
    assert_eq!(
        query(&route)
            .await
            .expect_err("receipt cannot confirm completion with every owner stopped")
            .code(),
        Code::Unavailable
    );
    stop(&mut route);

    // Evict one copy while all owners are stopped. Reopen the same pinned
    // identities, so the refusal can only be about the missing object.
    evict_stopped_owner(&paths[0]);
    let mut owners = std::array::from_fn::<_, 3, _>(|index| {
        let mut cmd = root.owner(&paths[index], ports[index]);
        cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        root.start(cmd, START).unwrap()
    });
    for (owner, expected_pin) in owners.iter().zip(pins) {
        assert_eq!(pin(owner).await, expected_pin);
    }
    assert_eq!(query(&owners[0]).await.unwrap_err().code(), Code::NotFound);
    assert_complete(&owners[1]).await;
    assert_complete(&owners[2]).await;
    route = start_router(&root, &metadata.config);
    assert_voter_receipts(&metadata).await;
    assert_eq!(
        query(&route)
            .await
            .expect_err("stale receipt cannot replace the third physical commit")
            .code(),
        Code::NotFound
    );
    assert_readable(&route).await;

    write_probe(&owners[0]).await;
    assert_complete(&route).await;
    stop(&mut route);
    for owner in &mut owners {
        stop(owner);
    }
    metadata.tasks.shutdown().await;
}
