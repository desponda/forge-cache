//! Replay one fully verified large object from its only pinned owner.
use super::{Frontend, OwnedSemaphorePermit, ReadRange, ReadResponse};
use crate::frontend::{
    cluster::stream::{payload_peer_timeout, replay_fetch, replay_response},
    spool_lease::SpoolLease,
};
use std::sync::Arc;
use tokio::time::Instant;
use tonic::{Response, Status, codegen::BoxStream};

pub(super) async fn read(
    peer: &Frontend,
    range: ReadRange,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
    until: Instant,
) -> Result<Response<BoxStream<ReadResponse>>, Status> {
    let transfer = Arc::new(permit);
    let peer_deadline = until.min(Instant::now() + payload_peer_timeout(range.size));
    let retain = range.start..range.end;
    let payload =
        replay_fetch::disposable_foreground(peer, range, lease, transfer.clone(), peer_deadline)
            .await?;
    let output = match payload {
        replay_fetch::ReadPayload::Spooled(spool) => {
            replay_response::stream(spool, retain, transfer, until)
        }
        replay_fetch::ReadPayload::Buffered(bytes) => {
            replay_response::buffered(bytes, retain.start, transfer, until)
        }
    };
    Ok(Response::new(output))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::{
        cas_dir::Dir,
        frontend::owner::Owner,
        incoming::{REPLICA, member_header},
        wire::google::bytestream::ReadRequest,
    };
    use forge_service::store::OBJECT_LIMIT;
    use http_body_util::{BodyExt, Limited, StreamBody};
    use hyper::{HeaderMap, Response as HttpResponse, StatusCode, body::Frame};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use prost::Message;
    use std::{convert::Infallible, net::Ipv4Addr, time::Duration};
    use tokio::{net::TcpListener, sync::Semaphore};
    use tonic::{Code, body::Body, transport::Endpoint};

    #[tokio::test]
    async fn absence_requires_a_valid_opening_status_before_any_response() {
        let dir = Dir::new();
        let size = OBJECT_LIMIT as u64 + 1;
        let lease = SpoolLease::open(&dir.0, 2, 2 * size).unwrap();
        for end in [1, size] {
            for (http, late, expected) in [
                (StatusCode::OK, false, Code::NotFound),
                (StatusCode::OK, true, Code::DataLoss),
                (StatusCode::BAD_GATEWAY, false, Code::DataLoss),
            ] {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
                let address = listener.local_addr().unwrap();
                let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
                let mut peer = Frontend::new(Owner::new(endpoint, address.port()), false);
                let pin = member_header(&[7; 32]);
                peer.replica = Some(pin.clone());
                let server = tokio::spawn(async move {
                    let (socket, _) = listener.accept().await.unwrap();
                    let handler = hyper::service::service_fn(move |request: hyper::Request<_>| {
                        assert_eq!(request.headers()[REPLICA], pin);
                        async move {
                            let body = Limited::new(request.into_body(), 256)
                                .collect()
                                .await
                                .unwrap()
                                .to_bytes();
                            let read = ReadRequest::decode(&body[5..]).unwrap();
                            assert_eq!((read.read_offset, read.read_limit), (0, 0));
                            assert_eq!(
                                read.resource_name,
                                format!("blobs/{}/{size}", "03".repeat(32))
                            );
                            let mut response = Status::not_found("missing blob").into_http();
                            *response.status_mut() = http;
                            if late {
                                response.headers_mut().clear();
                                let mut trailers = HeaderMap::new();
                                trailers.insert(
                                    "grpc-status",
                                    hyper::header::HeaderValue::from_static("5"),
                                );
                                response.headers_mut().insert(
                                    hyper::header::CONTENT_TYPE,
                                    hyper::header::HeaderValue::from_static("application/grpc"),
                                );
                                let frame: Result<_, Infallible> = Ok(Frame::trailers(trailers));
                                *response.body_mut() =
                                    Body::new(StreamBody::new(tokio_stream::once(frame)));
                            }
                            Ok::<HttpResponse<Body>, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(socket), handler)
                        .await;
                });
                let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
                let range = ReadRange {
                    key: [3; 32],
                    size,
                    start: 0,
                    end,
                };
                let actual = read(
                    &peer,
                    range,
                    permit,
                    &lease,
                    Instant::now() + Duration::from_secs(4),
                )
                .await;
                let Err(error) = actual else {
                    panic!("invalid owner reply opened a downstream response");
                };
                assert_eq!(error.code(), expected, "{http}, late={late}: {error}");
                server.abort();
            }
        }
    }
}
