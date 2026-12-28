//! Exercise the forwarded Verify call with synthetic HTTP/2 responses.
use super::*;
use crate::{
    frontend::owner::Owner,
    incoming::{LARGE_REPLICA, REPLICA, cycle_member_pin, large_member_pin, member_header},
    wire::forge::migration::v1::Entry,
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    HeaderMap, Request as HttpRequest, Response as HttpResponse,
    body::{Frame, Incoming},
    header::HeaderValue,
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{convert::Infallible, net::Ipv4Addr};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tonic::{body::Body, transport::Endpoint};

const KEY: [u8; 32] = [19; 32];
const SIZE: u64 = (16 << 20) + 37;
const WAIT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug)]
enum Wire {
    Refusal(Code),
    RefusalWithPin(Code, &'static str),
    MissWithWrongPin,
    MissWithDuplicatePin,
    NonGrpcMiss,
    WrongMediaType,
    DuplicateMediaType,
    NonOkProof,
    Body {
        receipt: bool,
        status: &'static str,
        duplicate_pin: bool,
        trailer_pin: bool,
    },
}

fn pin() -> HeaderValue {
    large_member_pin(&member_header(&[7; 32]))
}

fn entry() -> Entry {
    Entry {
        digest: KEY.to_vec(),
        size: SIZE,
    }
}

fn response(wire: Wire, pin: &HeaderValue) -> HttpResponse<Body> {
    let reply = |code| {
        Status::with_details(
            code,
            "fixture owner refusal",
            Bytes::from_static(b"details"),
        )
        .into_http()
    };
    match wire {
        Wire::Refusal(code) => reply(code),
        Wire::RefusalWithPin(code, name) => {
            let mut reply = reply(code);
            reply.headers_mut().insert(name, pin.clone());
            reply
        }
        Wire::MissWithWrongPin => {
            let mut reply = reply(Code::NotFound);
            reply
                .headers_mut()
                .insert(REPLICA, cycle_member_pin(&member_header(&[8; 32])));
            reply
        }
        Wire::MissWithDuplicatePin => {
            let mut reply = reply(Code::NotFound);
            reply.headers_mut().append(REPLICA, pin.clone());
            reply.headers_mut().append(REPLICA, pin.clone());
            reply
        }
        Wire::NonGrpcMiss => {
            let mut reply = reply(Code::NotFound);
            reply
                .headers_mut()
                .insert("content-type", HeaderValue::from_static("text/plain"));
            reply
        }
        Wire::WrongMediaType | Wire::DuplicateMediaType | Wire::NonOkProof => {
            let mut valid = response(
                Wire::Body {
                    receipt: true,
                    status: "0",
                    duplicate_pin: false,
                    trailer_pin: false,
                },
                pin,
            );
            match wire {
                Wire::WrongMediaType => {
                    valid
                        .headers_mut()
                        .insert("content-type", HeaderValue::from_static("text/plain"));
                }
                Wire::DuplicateMediaType => {
                    valid
                        .headers_mut()
                        .append("content-type", HeaderValue::from_static("text/plain"));
                }
                _ => *valid.status_mut() = hyper::StatusCode::ACCEPTED,
            }
            valid
        }
        Wire::Body {
            receipt,
            status,
            duplicate_pin,
            trailer_pin,
        } => {
            let mut frames = Vec::new();
            if receipt {
                let payload = entry().encode_to_vec();
                let mut view = vec![0];
                view.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                view.extend(payload);
                frames.push(Ok::<_, Infallible>(Frame::data(Bytes::from(view))));
            }
            let mut trailers = HeaderMap::new();
            trailers.insert("grpc-status", HeaderValue::from_static(status));
            if trailer_pin {
                trailers.insert(REPLICA, pin.clone());
            }
            frames.push(Ok(Frame::trailers(trailers)));

            let mut reply = HttpResponse::builder()
                .header("content-type", "application/grpc")
                .header(REPLICA, pin);
            if duplicate_pin {
                reply = reply.header(REPLICA, pin);
            }
            reply
                .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
                .unwrap()
        }
    }
}

async fn check(wire: Wire) -> Result<(), Status> {
    check_route(wire, false).await
}

async fn check_route(wire: Wire, disposable: bool) -> Result<(), Status> {
    check_sources(wire, None, disposable, pin()).await
}

async fn listen(
    wire: Wire,
    disposable: bool,
    pin: HeaderValue,
    server: &mut JoinSet<Result<(), hyper::Error>>,
) -> Frontend {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let expected = pin.clone();
    server.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: HttpRequest<Incoming>| {
                    let expected = expected.clone();
                    async move {
                        assert_eq!(
                            request.uri().path(),
                            "/forge.migration.v1.ContentVerifier/Verify"
                        );
                        assert_eq!(request.headers().get(REPLICA), Some(&expected));
                        assert_eq!(request.headers().contains_key("grpc-timeout"), disposable);
                        let raw = Limited::new(request.into_body(), 80)
                            .collect()
                            .await
                            .unwrap()
                            .to_bytes();
                        let encoded = entry().encode_to_vec();
                        assert_eq!(raw[0], 0);
                        assert_eq!(&raw[1..5], &(encoded.len() as u32).to_be_bytes());
                        assert_eq!(&raw[5..], encoded.as_slice());
                        Ok::<_, Infallible>(response(wire, &expected))
                    }
                }),
            )
            .await
    });
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    let mut peer = Frontend::new(Owner::new(endpoint, address.port()), false);
    peer.replica = Some(pin);
    peer
}

async fn check_sources(
    primary: Wire,
    fallback: Option<Wire>,
    disposable: bool,
    pin: HeaderValue,
) -> Result<(), Status> {
    let mut server = JoinSet::new();
    let peer = listen(primary, disposable, pin.clone(), &mut server).await;
    let fallback = match fallback {
        Some(wire) => Some(
            listen(
                wire,
                disposable,
                cycle_member_pin(&member_header(&[9; 32])),
                &mut server,
            )
            .await,
        ),
        None => None,
    };
    timeout(WAIT, async {
        if disposable {
            check_disposable_sources(&peer, fallback.as_ref(), (KEY, SIZE), Instant::now() + WAIT)
                .await
        } else {
            check_peer(&peer, KEY, SIZE, true).await
        }
    })
    .await
    .expect("Verify wire fixture deadline")
}

#[tokio::test]
async fn verify_cycle_opening_miss_can_fall_back_but_bad_evidence_cannot() {
    let pin = cycle_member_pin(&member_header(&[7; 32]));
    let miss = Wire::RefusalWithPin(Code::NotFound, REPLICA);
    let proof = Wire::Body {
        receipt: true,
        status: "0",
        duplicate_pin: false,
        trailer_pin: false,
    };
    assert_eq!(
        check_sources(miss, None, true, pin.clone())
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    check_sources(miss, Some(proof), true, pin.clone())
        .await
        .unwrap();

    let corruption = Wire::RefusalWithPin(Code::DataLoss, REPLICA);
    let error = check_sources(corruption, Some(proof), true, pin.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(error.details(), b"details");

    for wire in [
        Wire::Refusal(Code::NotFound),
        Wire::MissWithWrongPin,
        Wire::MissWithDuplicatePin,
        Wire::RefusalWithPin(Code::NotFound, LARGE_REPLICA),
        Wire::Body {
            receipt: true,
            status: "5",
            duplicate_pin: false,
            trailer_pin: false,
        },
        Wire::Body {
            receipt: false,
            status: "5",
            duplicate_pin: false,
            trailer_pin: false,
        },
    ] {
        let error = check_sources(wire, Some(proof), true, pin.clone())
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::DataLoss, "{wire:?}: {error}");
    }
}

#[tokio::test]
async fn verify_disposable_forwards_the_shared_timeout_to_the_owner() {
    check_route(
        Wire::Body {
            receipt: true,
            status: "0",
            duplicate_pin: false,
            trailer_pin: false,
        },
        true,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn verify_preserves_clean_terminal_refusals_and_valid_proof() {
    check(Wire::Body {
        receipt: true,
        status: "0",
        duplicate_pin: false,
        trailer_pin: false,
    })
    .await
    .unwrap();

    for code in [
        Code::NotFound,
        Code::Unavailable,
        Code::ResourceExhausted,
        Code::FailedPrecondition,
    ] {
        let status = check(Wire::Refusal(code)).await.unwrap_err();
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), "fixture owner refusal");
        assert_eq!(status.details(), b"details");
    }
}

#[tokio::test]
async fn verify_rejects_a_late_miss_or_contradictory_pin() {
    for wire in [
        Wire::NonGrpcMiss,
        Wire::WrongMediaType,
        Wire::DuplicateMediaType,
        Wire::NonOkProof,
        Wire::RefusalWithPin(Code::NotFound, REPLICA),
        Wire::RefusalWithPin(Code::Unavailable, LARGE_REPLICA),
        Wire::Body {
            receipt: false,
            status: "5",
            duplicate_pin: false,
            trailer_pin: false,
        },
        Wire::Body {
            receipt: true,
            status: "5",
            duplicate_pin: false,
            trailer_pin: false,
        },
        Wire::Body {
            receipt: true,
            status: "0",
            duplicate_pin: true,
            trailer_pin: false,
        },
        Wire::Body {
            receipt: false,
            status: "14",
            duplicate_pin: false,
            trailer_pin: true,
        },
    ] {
        let error = check(wire).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss, "{wire:?}: {error}");
    }
}
