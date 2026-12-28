use super::*;
use crate::wire::forge::migration::v1::Entry;
use http_body_util::{Limited, StreamBody};
use hyper::{Request as HttpRequest, body::Bytes, server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{
    convert::Infallible,
    future::ready,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{io::duplex, sync::Semaphore, task::JoinSet, time::timeout};
use tonic::{Code, transport::Endpoint};

mod cycle;
mod write_progress;

const VERIFY: &str = "/forge.migration.v1.ContentVerifier/Verify";
const WAIT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug)]
enum Wire {
    Clean,
    Initial([&'static str; 2]),
    Trailers([&'static str; 2]),
    Refusal(Code),
}

fn entry() -> Entry {
    Entry {
        digest: vec![7; 32],
        size: 59,
    }
}

fn response(wire: Wire) -> hyper::Response<Body> {
    let mut reply = hyper::Response::builder().header("content-type", "application/grpc");
    if let Wire::Refusal(code) = wire {
        return Status::with_details(code, "owner refusal", Bytes::from_static(b"typed details"))
            .into_http();
    }
    if let Wire::Initial([first, second]) = wire {
        reply = reply
            .header("grpc-status", first)
            .header("grpc-status", second);
    }
    let mut frames = Vec::new();
    if !matches!(wire, Wire::Trailers(_)) {
        let encoded = entry().encode_to_vec();
        let mut payload = vec![0];
        payload.extend((encoded.len() as u32).to_be_bytes());
        payload.extend(encoded);
        frames.push(Ok::<_, Infallible>(Frame::data(Bytes::from(payload))));
    }
    let mut trailers = hyper::HeaderMap::new();
    match wire {
        Wire::Trailers([first, second]) => {
            trailers.append("grpc-status", first.parse().unwrap());
            trailers.append("grpc-status", second.parse().unwrap());
        }
        _ => {
            trailers.insert("grpc-status", "0".parse().unwrap());
        }
    }
    frames.push(Ok(Frame::trailers(trailers)));
    reply
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

async fn proof(wire: Wire) -> Result<Entry, Status> {
    let (client, server) = duplex(16 << 10);
    let stream = Mutex::new(Some(client));
    let channel = Endpoint::from_static("http://proof.test").connect_with_connector_lazy(
        tower::service_fn(move |_| {
            ready(
                stream
                    .lock()
                    .unwrap()
                    .take()
                    .map(TokioIo::new)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
            )
        }),
    );
    let mut servers = JoinSet::new();
    servers.spawn(http2::Builder::new(TokioExecutor::new()).serve_connection(
        TokioIo::new(server),
        service_fn(
            move |request: HttpRequest<hyper::body::Incoming>| async move {
                assert_eq!(request.uri().path(), VERIFY);
                let _ = Limited::new(request.into_body(), 128)
                    .collect()
                    .await
                    .unwrap();
                Ok::<_, Infallible>(response(wire))
            },
        ),
    ));
    let channel = RequestChannel {
        owner: crate::frontend::owner::Owner::new(
            Endpoint::from_static("http://in-memory.test"),
            0,
        ),
        replica: None,
        permit: Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
        channel,
    };
    // The owner-local proof starts decoding directly on RequestChannel.
    timeout(WAIT, async {
        let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(64);
        client.ready().await.unwrap();
        let reply = client
            .server_streaming(
                Request::new(entry()),
                hyper::http::uri::PathAndQuery::from_static(VERIFY),
                tonic_prost::ProstCodec::<Entry, Entry>::default(),
            )
            .await?;
        let mut stream = body(reply)?;
        let message = stream.message().await?.ok_or_else(malformed)?;
        if stream.message().await.map_err(after_evidence)?.is_some() {
            return Err(malformed());
        }
        finish(&mut stream).await.map_err(after_evidence)?;
        Ok(message)
    })
    .await
    .expect("in-memory proof deadline")
}

#[tokio::test]
async fn contradictory_initial_status_is_never_an_owner_miss() {
    for order in [["5", "0"], ["0", "5"]] {
        let error = proof(Wire::Initial(order)).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss, "{order:?}");
    }
}

#[tokio::test]
async fn contradictory_trailers_are_never_an_owner_miss() {
    for order in [["5", "0"], ["0", "5"]] {
        let error = proof(Wire::Trailers(order)).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss, "{order:?}");
    }
}

#[tokio::test]
async fn legitimate_proof_and_typed_refusals_keep_their_meaning() {
    assert_eq!(proof(Wire::Clean).await.unwrap(), entry());
    for code in [Code::NotFound, Code::Unavailable, Code::FailedPrecondition] {
        let error = proof(Wire::Refusal(code)).await.unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(error.message(), "owner refusal");
        assert_eq!(error.details(), b"typed details");
    }
}
