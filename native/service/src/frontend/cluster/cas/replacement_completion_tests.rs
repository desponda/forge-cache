//! Script wire completions that a generated unary client can normalize.
use super::*;
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Method, Request as HttpRequest, Response as HttpResponse,
    body::{Frame, Incoming},
    header::{HeaderMap, HeaderValue},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{convert::Infallible, net::Ipv4Addr};
use tokio::{net::TcpListener, task::JoinHandle};
use tonic::body::Body;

const METHOD: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const STATUS: &str = "grpc-status";

#[derive(Clone, Copy, Debug)]
enum Wire {
    Clean,
    ExtraReply,
    ConflictingStatus([&'static str; 2]),
    LateError,
}

fn message(reply: &api::BatchUpdateBlobsResponse) -> Frame<Bytes> {
    let mut frame = vec![0];
    frame.extend_from_slice(&(reply.encoded_len() as u32).to_be_bytes());
    reply.encode(&mut frame).unwrap();
    Frame::data(frame.into())
}

fn respond(reply: api::BatchUpdateBlobsResponse, wire: Wire) -> HttpResponse<Body> {
    let mut frames = vec![Ok::<_, Status>(message(&reply))];
    let mut trailers = HeaderMap::new();
    trailers.insert(STATUS, HeaderValue::from_static("0"));
    match wire {
        Wire::Clean => (),
        Wire::ExtraReply => frames.push(Ok(message(&api::BatchUpdateBlobsResponse::default()))),
        Wire::ConflictingStatus([first, second]) => {
            trailers.insert(STATUS, HeaderValue::from_static(first));
            trailers.append(STATUS, HeaderValue::from_static(second));
        }
        Wire::LateError => {
            trailers.insert(STATUS, HeaderValue::from_static("14"));
        }
    }
    frames.push(Ok(Frame::trailers(trailers)));
    HttpResponse::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

struct Peer(Frontend, JoinHandle<()>);

impl Drop for Peer {
    fn drop(&mut self) {
        self.1.abort();
    }
}

async fn peer(wire: Wire) -> Peer {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let pin = crate::incoming::member_header(&[7; 32]);
    let expected = pin.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: HttpRequest<Incoming>| {
                    let expected = expected.clone();
                    async move {
                        assert_eq!(request.method(), Method::POST);
                        assert_eq!(request.uri().path(), METHOD);
                        let mut pins = request.headers().get_all(crate::incoming::REPLICA).iter();
                        assert_eq!(pins.next(), Some(&expected));
                        assert!(pins.next().is_none());
                        let payload = Limited::new(request.into_body(), 1024)
                            .collect()
                            .await
                            .unwrap()
                            .to_bytes();
                        assert_eq!(payload[0], 0);
                        assert_eq!(
                            u32::from_be_bytes(payload[1..5].try_into().unwrap()) as usize,
                            payload.len() - 5
                        );
                        let query = api::BatchUpdateBlobsRequest::decode(&payload[5..]).unwrap();
                        let [item] = query.requests.as_slice() else {
                            panic!("expected one write item");
                        };
                        let reply = api::BatchUpdateBlobsResponse {
                            responses: vec![WriteItem {
                                digest: item.digest.clone(),
                                status: None,
                            }],
                        };
                        Ok::<_, Infallible>(respond(reply, wire))
                    }
                }),
            )
            .await;
    });
    let mut frontend = Frontend::new(super::super::connect_owner(port).unwrap(), false);
    frontend.replica = Some(pin);
    Peer(frontend, server)
}

fn query() -> api::BatchUpdateBlobsRequest {
    let data = b"write behind the replacement inventory cursor".to_vec();
    api::BatchUpdateBlobsRequest {
        digest_function: 1,
        requests: vec![api::batch_update_blobs_request::Request {
            digest: Some(api::Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: data.len() as i64,
            }),
            data,
            compressor: 0,
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn replacement_batch_requires_one_reply_and_clean_terminal_status() {
    for wire in [
        Wire::Clean,
        Wire::ExtraReply,
        Wire::ConflictingStatus(["0", "15"]),
        Wire::ConflictingStatus(["14", "0"]),
        Wire::LateError,
    ] {
        let backend = peer(wire).await;
        let channel = backend.0.unary_channel().unwrap();
        let query = query();
        let digest = query.requests[0].digest.clone();
        let result = verified_batch_write(channel, query, deadline()).await;
        if matches!(wire, Wire::Clean) {
            assert_eq!(
                result.unwrap().responses,
                [WriteItem {
                    digest,
                    status: None
                }]
            );
        } else {
            assert_eq!(result.unwrap_err().code(), Code::DataLoss, "{wire:?}");
        }
    }
}
