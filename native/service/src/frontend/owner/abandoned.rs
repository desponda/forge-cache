//! Exercise retirement with a real retained outbound gRPC body.
use super::super::{
    Frontend,
    stream::{Upload, frames},
};
use super::Owner;
use crate::wire::google::bytestream::{
    WriteRequest, WriteResponse, byte_stream_client::ByteStreamClient,
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{convert::Infallible, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
    time::timeout,
};
use tonic::{Code, Status, body::Body, transport::Endpoint};
use tower::ServiceExt;

const RPC: Duration = Duration::from_secs(5);
const RETIRE: Duration = Duration::from_secs(52);
const WRITE: &str = "/google.bytestream.ByteStream/Write";
const REFUSAL: &str = "fixture blocked upload";
const RECOVERED: &[u8] = b"verified upload on a replacement owner";

async fn listener() -> (TcpListener, Frontend) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(RPC);
    let front = Frontend::new(Owner::new(endpoint, address.port()), false);
    (listener, front)
}

fn resource(bytes: &[u8]) -> String {
    format!(
        "uploads/owner-retire/blobs/{:x}/{}",
        Sha256::digest(bytes),
        bytes.len()
    )
}

async fn upload(
    front: &Frontend,
    slot: OwnedSemaphorePermit,
    bytes: Vec<u8>,
) -> Result<i64, Status> {
    let transfer = front.transfers.clone().try_acquire_owned().unwrap();
    let name = resource(&bytes);
    let payload = Arc::new(Upload {
        bytes,
        _transfer: transfer,
    });
    let mut client = ByteStreamClient::new(front.dispatch(slot)?);
    let request = tokio_stream::iter(frames(name, &payload));
    let reply = timeout(RPC, client.write(request))
        .await
        .expect("owner upload RPC deadline")?;
    Ok(reply.into_inner().committed_size)
}

async fn blocked_upload() -> (Frontend, JoinSet<()>, Incoming) {
    let (listener, front) = listener().await;
    let (seen, mut bodies) = mpsc::channel(1);
    let mut server = JoinSet::new();
    server.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(0)
            .adaptive_window(false)
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        if request.uri().path() == "/warm" {
                            return Ok::<_, Infallible>(Response::new(Body::empty()));
                        }
                        assert_eq!(request.uri().path(), WRITE);
                        // Keep the receive half open after the response. Dropping
                        // it here could reset the stream and release the charge.
                        seen.try_send(request.into_body()).unwrap();
                        Ok(Response::builder()
                            .header("content-type", "application/grpc")
                            .header("grpc-status", "8")
                            .header("grpc-message", REFUSAL)
                            .body(Body::empty())
                            .unwrap())
                    }
                }),
            )
            .await;
    });
    // The first reply is ordered after the connection's zero-window SETTINGS.
    let channel = front.unary_channel().unwrap();
    let warm = Request::builder().uri("/warm").body(Body::empty()).unwrap();
    let reply = timeout(RPC, channel.oneshot(warm)).await.unwrap().unwrap();
    assert_eq!(reply.status(), 200);
    drop(reply);

    let initial_transfers = front.transfers.available_permits();
    let slot = front.upload_bodies.clone().try_acquire_owned().unwrap();
    let initial_uploads = front.upload_bodies.available_permits() + 1;
    let failure = upload(&front, slot, vec![7; 256 << 10]).await.unwrap_err();
    assert_eq!(
        (failure.code(), failure.message()),
        (Code::ResourceExhausted, REFUSAL)
    );
    let body = timeout(RPC, bodies.recv()).await.unwrap().unwrap();
    assert_eq!(front.transfers.available_permits(), initial_transfers);
    assert_eq!(
        front.upload_bodies.available_permits(),
        initial_uploads - 1,
        "early response released the upload charge before transport cleanup"
    );
    assert!(
        server.try_join_next().is_none(),
        "blocked owner disconnected early"
    );
    (front, server, body)
}

#[tokio::test]
async fn early_reply_leaves_upload_charged_until_peer_disconnect() {
    let (front, mut server, _body) = blocked_upload().await;
    let available = front.upload_bodies.available_permits();
    // Control: closing only the disposable peer must return its charge.
    server.shutdown().await;
    let recovered = timeout(
        RPC,
        front
            .upload_bodies
            .clone()
            .acquire_many_owned((available + 1) as u32),
    )
    .await
    .expect("charge did not return after peer disconnect")
    .unwrap();
    drop(recovered);
}

#[tokio::test]
#[ignore = "manual check of the owner transport drain bound"]
async fn abandoned_owner_retires_transport_and_returns_upload_capacity() {
    let (front, mut server, mut body) = blocked_upload().await;
    let budget = front.upload_bodies.clone();
    let free = budget.available_permits();
    // Simulate rollback releasing the last Owner reference while the peer
    // remains connected. Keep the other slots occupied to require the old one.
    let _foreground = budget.clone().try_acquire_many_owned(free as u32).unwrap();
    drop(front);
    let slot = timeout(RETIRE, async {
        let (exit, slot) = tokio::join!(server.join_next(), budget.clone().acquire_owned());
        exit.expect("blocked connection task missing").unwrap();
        slot.unwrap()
    })
    .await
    .expect("abandoned owner failed to close the transport and return the upload charge");
    match timeout(RPC, body.frame())
        .await
        .expect("retired request body still open")
    {
        None | Some(Err(_)) => {}
        Some(Ok(frame)) => panic!("zero-window request received a frame: {frame:?}"),
    }

    let (listener, replacement) = listener().await;
    server.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), service_fn(verify_upload))
            .await;
    });
    assert_eq!(
        upload(&replacement, slot, RECOVERED.to_vec())
            .await
            .unwrap(),
        RECOVERED.len() as i64
    );
}

async fn verify_upload(request: Request<Incoming>) -> Result<Response<Body>, Infallible> {
    assert_eq!(request.uri().path(), WRITE);
    let wire = Limited::new(request.into_body(), 1024)
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert!(wire.len() >= 5);
    assert_eq!(wire[0], 0);
    assert_eq!(
        u32::from_be_bytes(wire[1..5].try_into().unwrap()) as usize,
        wire.len() - 5
    );
    assert_eq!(
        WriteRequest::decode(&wire[5..]).unwrap(),
        WriteRequest {
            resource_name: resource(RECOVERED),
            write_offset: 0,
            finish_write: true,
            data: RECOVERED.to_vec(),
        }
    );
    let reply = WriteResponse {
        committed_size: RECOVERED.len() as i64,
    };
    let mut bytes = Vec::new();
    bytes.push(0);
    bytes.extend_from_slice(&(reply.encoded_len() as u32).to_be_bytes());
    reply.encode(&mut bytes).unwrap();
    let mut trailers = hyper::HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    let frames = tokio_stream::iter([
        Ok::<_, Infallible>(Frame::data(Bytes::from(bytes))),
        Ok(Frame::trailers(trailers)),
    ]);
    Ok(Response::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(frames)))
        .unwrap())
}
