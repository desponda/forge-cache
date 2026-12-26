use super::*;
use http_body_util::StreamBody;
use prost::bytes::Bytes;
use std::{convert::Infallible, future, sync::Mutex};
use tonic::Code;

const METHOD: &str = "/forge.test.Strict/Check";

#[derive(Clone, PartialEq, Message)]
struct Fixture {
    #[prost(uint32, tag = "1")]
    value: u32,
}

fn data(value: u32) -> Frame<Bytes> {
    let protobuf = Fixture { value }.encode_to_vec();
    let mut frame = vec![0];
    frame.extend((protobuf.len() as u32).to_be_bytes());
    frame.extend(protobuf);
    Frame::data(frame.into())
}

fn trailers(codes: &[&'static str]) -> Frame<Bytes> {
    let mut fields = HeaderMap::new();
    for &code in codes {
        fields.append(STATUS, hyper::header::HeaderValue::from_static(code));
    }
    Frame::trailers(fields)
}

fn reply(frames: Vec<Frame<Bytes>>, stall: bool) -> Response<Body> {
    let frames = tokio_stream::iter(frames.into_iter().map(Ok::<_, Infallible>));
    let body = if stall {
        use tokio_stream::StreamExt;
        Body::new(StreamBody::new(frames.chain(tokio_stream::pending())))
    } else {
        Body::new(StreamBody::new(frames))
    };
    Response::builder()
        .header("content-type", "application/grpc")
        .body(body)
        .unwrap()
}

async fn probe(response: Response<Body>, budget: Duration) -> Result<Fixture, Failure> {
    let reply = Mutex::new(Some(response));
    let service = tower::service_fn(move |request: hyper::Request<Body>| {
        assert_eq!(request.uri().path(), METHOD);
        assert!(request.headers().contains_key("grpc-timeout"));
        // Taking the reply makes any second request a test failure.
        future::ready(Ok::<_, Infallible>(reply.lock().unwrap().take().unwrap()))
    });
    exchange(
        ServiceBuilder::new().map_response(inspect).service(service),
        METHOD,
        Request::new(Fixture { value: 1 }),
        64,
        budget,
    )
    .await
}

#[tokio::test]
async fn generated_unary_drains_the_extra_message_that_strict_rejects() {
    let service = tower::service_fn(|_: hyper::Request<Body>| async {
        Ok::<_, Infallible>(reply(vec![data(7), data(8), trailers(&["0"])], false))
    });
    let mut legacy = Grpc::new(service);
    let decoded: tonic::Response<Fixture> = legacy
        .unary(
            Request::new(Fixture { value: 1 }),
            PathAndQuery::from_static(METHOD),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap();
    assert_eq!(decoded.into_inner(), Fixture { value: 7 });

    let error = probe(
        reply(vec![data(7), data(8), trailers(&["0"])], false),
        Duration::from_secs(1),
    )
    .await
    .unwrap_err();
    assert_eq!(error.protocol_reason(), Some(EXTRA_MESSAGE));
}

#[tokio::test]
async fn only_one_decoded_message_with_an_explicit_ok_trailer_counts() {
    let wet = Duration::from_secs(1);
    assert_eq!(
        probe(reply(vec![data(7), trailers(&["0"])], false), wet)
            .await
            .unwrap(),
        Fixture { value: 7 }
    );
    for (frames, reason) in [
        (
            vec![data(7), data(8), trailers(&["0"])],
            Some(EXTRA_MESSAGE),
        ),
        (
            vec![data(7), trailers(&["0", "14"])],
            Some(INVALID_TRAILERS),
        ),
        (vec![data(7), trailers(&["17"])], Some(INVALID_TRAILERS)),
        (vec![data(7), trailers(&[])], Some(INVALID_TRAILERS)),
        (
            vec![
                data(7),
                Frame::data(Bytes::from_static(&[0, 0])),
                trailers(&["0"]),
            ],
            None,
        ),
        (vec![data(7)], None),
        (vec![trailers(&["0"])], Some(NO_MESSAGE)),
    ] {
        let error = probe(reply(frames, false), wet).await.unwrap_err();
        assert!(error.protocol_reason().is_some(), "{error:?}");
        if let Some(reason) = reason {
            assert_eq!(error.protocol_reason(), Some(reason));
        }
    }
}

#[tokio::test]
async fn rejected_and_contradicted_results_keep_their_codes() {
    let budget = Duration::from_secs(1);
    let refused = Status::resource_exhausted("RPC capacity exhausted").into_http();
    let failure = probe(refused, budget).await.unwrap_err();
    assert!(matches!(&failure, Failure::Before(_)));
    let write = super::super::failed(failure, true);
    assert_eq!(write.transport, Code::ResourceExhausted);
    assert!(write.items.is_none() && write.fatal.is_none());

    let refused = Status::resource_exhausted("RPC capacity exhausted").into_http();
    let failure = probe(refused, budget).await.unwrap_err();
    let read = super::super::failed(failure, false);
    assert_eq!(read.transport, Code::ResourceExhausted);
    assert!(read.items.is_none());
    assert_eq!(read.fatal, Some("read RPC admission capacity exhausted"));

    let failure = probe(reply(vec![data(7), trailers(&["8"])], false), budget)
        .await
        .unwrap_err();
    let contradicted = super::super::failed(failure, true);
    assert_eq!(contradicted.transport, Code::ResourceExhausted);
    assert!(contradicted.items.is_none());
    assert_eq!(
        contradicted.fatal,
        Some("gRPC failed after response message")
    );
}

#[tokio::test]
async fn early_or_duplicate_status_and_direct_owner_headers_refuse() {
    let budget = Duration::from_secs(1);
    let mut early = reply(vec![data(7), trailers(&["0"])], false);
    early.headers_mut().insert(STATUS, "8".parse().unwrap());
    let mut duplicate = Status::resource_exhausted("refused").into_http();
    duplicate.headers_mut().append(STATUS, "0".parse().unwrap());
    let mut wrong_content_type = reply(vec![data(7), trailers(&["0"])], false);
    wrong_content_type
        .headers_mut()
        .insert(hyper::header::CONTENT_TYPE, "text/plain".parse().unwrap());
    for bad in [early, duplicate, wrong_content_type] {
        let error = probe(bad, budget).await.unwrap_err();
        assert_eq!(error.protocol_reason(), Some(INVALID_HEADERS));
    }
    for header in ["x-forge-static-replica-v1", "x-forge-large-replica-v1"] {
        let mut owner = reply(vec![data(7), trailers(&["0"])], false);
        owner
            .headers_mut()
            .insert(header, "member".parse().unwrap());
        let error = probe(owner, budget).await.unwrap_err();
        assert_eq!(error.protocol_reason(), Some(DIRECT_OWNER));
    }
}

#[tokio::test]
async fn deadline_still_applies_after_the_message() {
    let error = probe(reply(vec![data(7)], true), Duration::from_millis(50))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert_eq!(
        error.protocol_reason(),
        Some("client deadline waiting for gRPC completion")
    );
}
