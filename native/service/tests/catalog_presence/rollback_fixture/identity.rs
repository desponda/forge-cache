//! Reusing a pending owner's address cannot qualify a write for rollback.

use super::*;
use wire::google::bytestream::{QueryWriteStatusRequest, QueryWriteStatusResponse};

const WRONG_MEMBER: &str = "wrong storage member";
const QUERY: &str = "/google.bytestream.ByteStream/QueryWriteStatus";
const SNAPSHOT_LIMIT: u64 = 4096;

fn source_payloads(fixture: &Fixture) -> [Vec<u8>; 3] {
    std::array::from_fn(|slot| {
        let path = fixture
            .root
            .path()
            .join(format!("rollback-owner-{slot}"))
            .join("payload.v1.seg");
        let mut bytes = Vec::new();
        fs::File::open(path)
            .expect("active owner payload")
            .take(SNAPSHOT_LIMIT + 1)
            .read_to_end(&mut bytes)
            .expect("read active owner payload");
        assert!(bytes.len() as u64 <= SNAPSHOT_LIMIT);
        bytes
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_pending_owner_identity_refuses_batch_without_rollback_or_source_writes() {
    let mut fixture = Fixture::start().await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    let slot = 1;
    let owner_index = 3 + slot;
    let old_owner = fixture.owners[owner_index].as_ref().unwrap();
    let address = old_owner.ready.address;
    let enrolled = pin(old_owner).await;
    let pending = fixture.prepare();
    assert_eq!(pending["acks"], 2);
    assert_eq!(pending["objects"], 1);
    assert_eq!(pending["actions"], 1);
    assert_eq!(pending["aborts"], 0);
    let source_before = source_payloads(&fixture);
    assert!(source_before.iter().all(|bytes| bytes.as_slice() == SEED));

    fixture.stop_target(slot);
    let dir = fixture.root.store("rollback-replacement").unwrap();
    let replacement = fixture
        .root
        .start(fixture.root.owner(&dir, address.port()), START)
        .expect("fresh owner on the pending endpoint");
    assert_eq!(replacement.ready.address, address);
    assert_ne!(pin(&replacement).await, enrolled);
    fixture.owners[owner_index] = Some(replacement);

    let error = write_blob(writer, MOVING)
        .await
        .expect_err("a different pending owner must refuse the batch");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(error.message(), WRONG_MEMBER);
    assert_eq!(fixture.status(), pending);

    let digest = api_digest(MOVING);
    let absent = unary::<_, QueryWriteStatusResponse>(
        reader,
        QUERY,
        QueryWriteStatusRequest {
            resource_name: format!(
                "uploads/pin-fixture/blobs/{}/{}",
                digest.hash, digest.size_bytes
            ),
        },
    )
    .await
    .expect_err("rejected upload must have no catalog receipt");
    assert_eq!(absent.code(), Code::NotFound, "{absent}");
    assert_eq!(absent.message(), "object is not published");

    assert_blob(reader, MOVING, Code::NotFound).await;
    assert_blob(address, MOVING, Code::NotFound).await;
    for port in fixture.groups[0] {
        let source = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
        assert_blob(source, MOVING, Code::NotFound).await;
        assert_blob(source, SEED, Code::Ok).await;
    }
    assert_eq!(source_payloads(&fixture), source_before);
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), pending);
    fixture.shutdown().await;
}
