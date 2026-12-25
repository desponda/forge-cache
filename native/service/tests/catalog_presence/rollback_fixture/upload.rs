//! ByteStream publication and refusal during a pending destination outage.

use super::super::{
    START, unary,
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, WriteRequest,
        byte_stream_client::ByteStreamClient,
    },
};
use super::{Fixture, MOVING, api_digest, assert_blob};
use serde_json::Value;
use std::net::{Ipv4Addr, SocketAddrV4};
use tokio::time::timeout;
use tonic::{Code, Status, transport::Channel};

const QUERY: &str = "/google.bytestream.ByteStream/QueryWriteStatus";

fn upload_name() -> String {
    let digest = api_digest(MOVING);
    format!(
        "uploads/rollback-stream/blobs/{}/{}",
        digest.hash, digest.size_bytes
    )
}

async fn write(fixture: &Fixture, name: &str, body: &[u8]) -> Result<i64, Status> {
    let address = fixture.routers[0].ready.address;
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let mut client = ByteStreamClient::new(channel);
    let (first, last) = body.split_at(body.len() / 2);
    let frames = [
        WriteRequest {
            resource_name: name.to_owned(),
            write_offset: 0,
            finish_write: false,
            data: first.to_vec(),
        },
        WriteRequest {
            resource_name: String::new(),
            write_offset: first.len() as i64,
            finish_write: true,
            data: last.to_vec(),
        },
    ];
    timeout(START, client.write(tokio_stream::iter(frames)))
        .await
        .expect("fixture upload deadline")
        .map(|reply| reply.into_inner().committed_size)
}

async fn query(fixture: &Fixture, name: &str) -> Result<QueryWriteStatusResponse, Status> {
    unary::<_, QueryWriteStatusResponse>(
        fixture.routers[1].ready.address,
        QUERY,
        QueryWriteStatusRequest {
            resource_name: name.to_owned(),
        },
    )
    .await
    .map(tonic::Response::into_inner)
}

async fn assert_unpublished(fixture: &Fixture, name: &str) {
    let error = query(fixture, name)
        .await
        .expect_err("opposite router must refuse completion without a receipt");
    assert_eq!(error.code(), Code::NotFound, "{error}");
}

async fn pending_with_target_down(acks: u8, name: &str) -> (Fixture, Value) {
    let mut fixture = Fixture::start_with_policy(acks).await;
    assert_unpublished(&fixture, name).await;
    let prepared = fixture.prepare();
    assert_eq!(prepared["aborts"], 0);
    assert_eq!(prepared["objects"], 1);
    assert_eq!(prepared["actions"], 1);
    fixture.stop_target(1);
    (fixture, prepared)
}

async fn assert_original_owners(fixture: &Fixture, code: Code) {
    for port in fixture.groups[0] {
        assert_blob(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port), MOVING, code).await;
    }
}

async fn assert_refused(fixture: Fixture, name: &str, prepared: Value) {
    assert_unpublished(&fixture, name).await;
    assert_blob(fixture.routers[1].ready.address, MOVING, Code::NotFound).await;
    assert_original_owners(&fixture, Code::NotFound).await;
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), prepared);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moving_stream_upload_publishes_after_aborting_a_lost_destination() {
    let name = upload_name();
    let (fixture, prepared) = pending_with_target_down(2, &name).await;

    let committed = write(&fixture, &name, MOVING)
        .await
        .expect("acknowledge the verified upload on the original placement");
    assert_eq!(committed, MOVING.len() as i64);

    let after = fixture.status();
    assert!(
        after["revision"].as_i64().unwrap() > prepared["revision"].as_i64().unwrap(),
        "{after}"
    );
    let mut expected = prepared;
    expected["revision"] = after["revision"].clone();
    expected["state"] = Value::from("active");
    expected["aborts"] = Value::from(1);
    expected["objects"] = Value::from(2);
    for key in ["destination", "weight", "worker_revision"] {
        expected[key] = Value::Null;
    }
    assert_eq!(after, expected);

    let status = query(&fixture, &name)
        .await
        .expect("opposite router must see the committed upload after abort");
    assert!(status.complete);
    assert_eq!(status.committed_size, MOVING.len() as i64);
    assert_blob(fixture.routers[1].ready.address, MOVING, Code::Ok).await;
    assert_original_owners(&fixture, Code::Ok).await;
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), after);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_moving_stream_upload_leaves_the_prepared_epoch_unpublished() {
    let name = upload_name();
    let (fixture, prepared) = pending_with_target_down(2, &name).await;
    let mut wrong = MOVING.to_vec();
    wrong[0] ^= 1;

    let error = write(&fixture, &name, &wrong)
        .await
        .expect_err("same-length corrupt payload must be refused before routing");
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert_eq!(error.message(), "upload digest mismatch");
    for slot in [0, 2] {
        let port = fixture.groups[1][slot];
        assert_blob(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
            MOVING,
            Code::NotFound,
        )
        .await;
    }
    assert_refused(fixture, &name, prepared).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_moving_stream_upload_refuses_without_aborting_prepare() {
    let name = upload_name();
    let (fixture, prepared) = pending_with_target_down(3, &name).await;

    let error = write(&fixture, &name, MOVING)
        .await
        .expect_err("strict placement must refuse a write with a lost destination");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_refused(fixture, &name, prepared).await;
}
