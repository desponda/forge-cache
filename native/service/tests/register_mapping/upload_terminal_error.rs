#[allow(dead_code, clippy::doc_lazy_continuation)]
mod bytestream {
    tonic::include_proto!("google.bytestream");
}

use super::{TestRoot, stop};
use bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};
use hyper::{Request, StatusCode, body::Bytes};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{net::SocketAddrV4, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tonic::{Code, Status, transport::Endpoint};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);

struct ConnectionTask(tokio::task::JoinHandle<Result<(), h2::Error>>);

impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn malformed_tail(address: SocketAddrV4, frame: &WriteRequest) {
    let mut wire = vec![0]; // Uncompressed gRPC message.
    wire.extend_from_slice(&u32::try_from(frame.encoded_len()).unwrap().to_be_bytes());
    frame.encode(&mut wire).unwrap();
    // All object bytes and finish_write precede this invalid gRPC envelope.
    // A typed tonic client cannot send this tail.
    wire.extend_from_slice(&[2, 0, 0, 0, 0]);

    let socket = TcpStream::connect(address).await.unwrap();
    let (sender, connection) = h2::client::handshake(socket).await.unwrap();
    let mut connection = ConnectionTask(tokio::spawn(connection));
    let mut sender = sender.ready().await.unwrap();
    let request = Request::post(format!(
        "http://{address}/google.bytestream.ByteStream/Write"
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .body(())
    .unwrap();
    let (response, mut stream) = sender.send_request(request, false).unwrap();
    stream.send_data(Bytes::from(wire), true).unwrap();
    let response = response.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let initial = Status::from_header_map(response.headers());
    let mut body = response.into_body();
    while let Some(data) = body.data().await {
        assert!(data.unwrap().is_empty(), "write emitted an acknowledgement");
    }
    let terminal = body
        .trailers()
        .await
        .unwrap()
        .as_ref()
        .and_then(Status::from_header_map);
    connection.0.abort();
    let _ = (&mut connection.0).await;
    let failure = match (initial, terminal) {
        (Some(status), None) | (None, Some(status)) => status,
        other => panic!("expected one terminal status, got {other:?}"),
    };
    assert_eq!(failure.code(), Code::Internal);
    assert!(
        failure.message().contains("invalid compression flag"),
        "{failure:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_finish_followed_by_a_decode_error_has_no_ack_or_commit() {
    let root = TestRoot::new().unwrap();
    let store = root.store("owner").unwrap();
    let owner = root.start(root.owner(&store, 0), START).unwrap();
    let address = owner.ready.address;
    let payload = b"all bytes precede the decoder failure";
    let hash = format!("{:x}", Sha256::digest(payload));
    let blob = format!("blobs/{hash}/{}", payload.len());
    let upload = format!("uploads/terminal-error/{blob}");
    let frame = WriteRequest {
        resource_name: upload.clone(),
        write_offset: 0,
        finish_write: true,
        data: payload.to_vec(),
    };
    timeout(RPC, malformed_tail(address, &frame)).await.unwrap();

    timeout(RPC, async {
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        let mut client = ByteStreamClient::new(endpoint.connect().await.unwrap());
        let query = QueryWriteStatusRequest {
            resource_name: upload,
        };
        assert_eq!(
            client
                .query_write_status(query.clone())
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        let read = ReadRequest {
            resource_name: blob,
            ..Default::default()
        };
        assert_eq!(
            client.read(read.clone()).await.unwrap_err().code(),
            Code::NotFound
        );

        // Same resource, same encoded message, only the malformed tail removed.
        let result = client.write(tokio_stream::iter([frame])).await.unwrap();
        assert_eq!(result.into_inner().committed_size, payload.len() as i64);
        let status = client.query_write_status(query).await.unwrap().into_inner();
        assert!(status.complete);
        assert_eq!(status.committed_size, payload.len() as i64);
        let mut read = client.read(read).await.unwrap().into_inner();
        let mut remaining = payload.as_slice();
        while let Some(frame) = read.message().await.unwrap() {
            assert!(!frame.data.is_empty());
            remaining = remaining
                .strip_prefix(frame.data.as_ref())
                .expect("wrong or excess readback bytes");
        }
        assert!(remaining.is_empty(), "short readback");
    })
    .await
    .unwrap();
    stop(owner).await;
}
