//! Inspect raw HTTP/2 status fields before Tonic normalizes their metadata.
use crate::workload::request;
use http_body_util::BodyExt as _;
use hyper::{
    HeaderMap, Response, StatusCode,
    body::{Body as _, Frame},
    header::CONTENT_TYPE,
    http::uri::PathAndQuery,
};
use prost::Message;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use tokio_stream::Stream;
use tonic::{Status, body::Body, client::Grpc, transport::Channel};
use tower::ServiceBuilder;

const STATUS: &str = "grpc-status";
const REPLY_LIMIT: usize = 4096;

fn has_one_status(headers: &HeaderMap) -> bool {
    let statuses = headers.get_all(STATUS);
    let mut values = statuses.iter();
    values
        .next()
        .is_some_and(|value| matches!(value.as_bytes(), [b'0'..=b'9'] | [b'1', b'0'..=b'6']))
        && values.next().is_none()
}

// Match quorum-load's strict envelope checks. This benchmark talks directly
// to an owner, so its identity metadata is not a router-role check here.
fn inspect(reply: Response<Body>, invalid: Arc<AtomicBool>) -> Response<Body> {
    let headers = reply.headers();
    let content_types = headers.get_all(CONTENT_TYPE);
    let mut content_types = content_types.iter();
    let is_grpc = content_types.next().is_some_and(|value| {
        matches!(
            value.as_bytes(),
            b"application/grpc" | b"application/grpc+proto"
        )
    }) && content_types.next().is_none();
    let ended = reply.body().is_end_stream();
    let valid_status_position = if headers.contains_key(STATUS) {
        // Only a nonzero trailers-only status can arrive in headers.
        ended && has_one_status(headers) && headers[STATUS] != "0"
    } else {
        !ended
    };
    if reply.status() != StatusCode::OK || !is_grpc || !valid_status_position {
        invalid.store(true, Relaxed);
        return Status::data_loss("invalid owner response headers").into_http();
    }
    if ended {
        return reply;
    }
    reply.map(|body| {
        Body::new(body.map_frame(move |frame| match frame.into_trailers() {
            Ok(trailers) if !has_one_status(&trailers) => {
                invalid.store(true, Relaxed);
                let mut replacement = HeaderMap::new();
                Status::data_loss("invalid owner response trailers")
                    .add_header(&mut replacement)
                    .expect("fixed status metadata");
                Frame::trailers(replacement)
            }
            Ok(trailers) => Frame::trailers(trailers),
            Err(data) => data,
        }))
    })
}

// Tonic can drain the source frames ahead of the HTTP/2 writer. Timing
// ends only after the encoded request body has actually finished polling.
struct UploadBody {
    body: Body,
    complete: Arc<AtomicBool>,
}

impl hyper::body::Body for UploadBody {
    type Data = prost::bytes::Bytes;
    type Error = Status;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        use std::task::Poll;
        let this = self.get_mut();
        let frame = std::pin::Pin::new(&mut this.body).poll_frame(cx);
        if matches!(frame, Poll::Ready(None))
            || (matches!(frame, Poll::Ready(Some(Ok(_)))) && this.body.is_end_stream())
        {
            this.complete
                .store(true, std::sync::atomic::Ordering::Release);
        }
        frame
    }
}

/// Malformed acknowledgements are uncredited. Keep actual RPC statuses as
/// errors, including a valid non-OK trailer following a response message.
/// The caller owns the deadline for the full upload and reply.
pub(super) async fn exchange<A, B>(
    channel: &Channel,
    path: &'static str,
    frames: impl Stream<Item = A> + Send + 'static,
) -> Result<Option<B>, Status>
where
    A: Message + Send + Sync + 'static,
    B: Message + Default + Send + Sync + 'static,
{
    let invalid = Arc::new(AtomicBool::new(false));
    let envelope = invalid.clone();
    let complete = Arc::new(AtomicBool::new(false));
    let flag = complete.clone();
    let service = ServiceBuilder::new()
        .map_request(move |request: hyper::Request<Body>| {
            request.map(|body| {
                Body::new(UploadBody {
                    body,
                    complete: flag.clone(),
                })
            })
        })
        .map_response(move |reply| inspect(reply, envelope.clone()))
        .service(channel.clone());
    let mut client = Grpc::new(service).max_decoding_message_size(REPLY_LIMIT);
    let result = async {
        client
            .ready()
            .await
            .map_err(|_| Status::unavailable("owner channel unavailable"))?;
        let mut response = client
            .streaming(
                request(frames),
                PathAndQuery::from_static(path),
                tonic_prost::ProstCodec::default(),
            )
            .await?
            .into_inner();
        let Some(reply) = response.message().await? else {
            return Ok(None);
        };
        if !complete.load(std::sync::atomic::Ordering::Acquire)
            || response.message().await?.is_some()
            || !response.trailers().await?.is_some_and(|terminal| {
                terminal.get(STATUS).map(|value| value.as_encoded_bytes()) == Some(b"0".as_slice())
            })
        {
            return Ok(None);
        }
        Ok(Some(reply))
    }
    .await;
    if invalid.load(Relaxed) {
        Ok(None)
    } else {
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fresh::{
        Outcome,
        mixed::{self, Body as Upload, Kind, UPDATE, WRITE},
    };
    use crate::{
        wire::{
            build::bazel::remote::execution::v2::{
                BatchUpdateBlobsResponse, Digest, batch_update_blobs_response,
            },
            google::{
                bytestream::{WriteRequest, WriteResponse},
                rpc,
            },
        },
        workload::Blob,
    };
    use http_body_util::{Limited, StreamBody};
    use hyper::{
        Request,
        body::{Bytes, Incoming},
        server::conn::http2,
        service::service_fn,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::{convert::Infallible, future, io, sync::Mutex, time::Duration};
    use tokio::{io::duplex, task::JoinSet, time::timeout};
    use tonic::{Code, transport::Endpoint};

    const WAIT: Duration = Duration::from_secs(2);
    const SIZE: usize = 3;

    #[derive(Clone, Copy, Debug)]
    enum Reply {
        Exact,
        WrongEvidence,
        ItemRefusal,
        DuplicateMessage,
        EmptyMessageSet,
        PartialFrame,
        WrongHttpStatus,
        WrongContentType,
        PrematureStatus,
        EarlySuccess,
        DuplicateInitialStatus,
        DuplicateTerminalStatus,
        MalformedTerminalStatus,
        MissingTerminalStatus,
        MissingTrailers,
        InitialRefusal,
        TerminalRefusal,
    }

    #[derive(Debug)]
    enum Expected {
        Acknowledged,
        Invalid,
        Uncredited,
        Rpc(Code),
        Item(Code),
    }

    fn frame(message: &impl Message) -> Bytes {
        let mut bytes = vec![0];
        bytes.extend((message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut bytes).unwrap();
        bytes.into()
    }

    fn fixture_input(kind: Kind, blob: &Blob) -> (Upload, Vec<u8>, &'static str) {
        match kind {
            Kind::Batch => {
                let input = mixed::input(blob);
                let expected = frame(&input).to_vec();
                (Upload::Batch(input), expected, UPDATE)
            }
            Kind::Stream => {
                let name = format!("uploads/test/blobs/{}/{}", blob.hash, blob.size);
                let data = blob.bytes();
                let frames = vec![
                    WriteRequest {
                        resource_name: name,
                        data: data[..1].to_vec(),
                        ..Default::default()
                    },
                    WriteRequest {
                        write_offset: 1,
                        data: data[1..].to_vec(),
                        finish_write: true,
                        ..Default::default()
                    },
                ];
                let expected = frames.iter().flat_map(frame).collect();
                (Upload::Stream(frames), expected, WRITE)
            }
        }
    }

    fn reply_message(kind: Kind, blob: &Blob, fault: Reply) -> Bytes {
        let size = if matches!(fault, Reply::WrongEvidence) {
            SIZE - 1
        } else {
            SIZE
        };
        match kind {
            Kind::Stream => frame(&WriteResponse {
                committed_size: size as i64,
            }),
            Kind::Batch => frame(&BatchUpdateBlobsResponse {
                responses: vec![batch_update_blobs_response::Response {
                    digest: Some(Digest {
                        hash: if matches!(fault, Reply::WrongEvidence) {
                            "00".repeat(32)
                        } else {
                            blob.hash.clone()
                        },
                        size_bytes: SIZE as i64,
                    }),
                    status: matches!(fault, Reply::ItemRefusal).then(|| rpc::Status {
                        code: Code::ResourceExhausted as i32,
                        ..Default::default()
                    }),
                }],
            }),
        }
    }

    fn reply(message: Bytes, fault: Reply) -> Response<Body> {
        use Reply::*;
        let content_type = if matches!(fault, WrongContentType) {
            "application/octet-stream"
        } else {
            "application/grpc"
        };
        let mut response = Response::builder().header(CONTENT_TYPE, content_type);
        if matches!(fault, WrongHttpStatus) {
            response = response.status(StatusCode::BAD_GATEWAY);
        }
        if matches!(fault, PrematureStatus) {
            response = response.header(STATUS, "0");
        }
        if matches!(fault, DuplicateInitialStatus | InitialRefusal) {
            response = response.header(STATUS, "14");
            if matches!(fault, DuplicateInitialStatus) {
                response = response.header(STATUS, "0");
            }
            return response.body(Body::empty()).unwrap();
        }
        let mut frames = Vec::new();
        if !matches!(fault, EmptyMessageSet) {
            frames.push(Ok::<_, Infallible>(Frame::data(message.clone())));
        }
        match fault {
            DuplicateMessage => frames.push(Ok(Frame::data(message))),
            PartialFrame => frames.push(Ok(Frame::data(Bytes::from_static(&[0, 0])))),
            _ => {}
        }
        if !matches!(fault, MissingTrailers) {
            let mut trailers = HeaderMap::new();
            let status = match fault {
                MissingTerminalStatus => None,
                MalformedTerminalStatus => Some("00"),
                TerminalRefusal => Some("14"),
                _ => Some("0"),
            };
            if let Some(status) = status {
                trailers.insert(STATUS, status.parse().unwrap());
            } else {
                // Ensure the transport sees an actual trailer block.
                trailers.insert("x-fixture-trailer", "missing-status".parse().unwrap());
            }
            if matches!(fault, DuplicateTerminalStatus) {
                trailers.append(STATUS, "14".parse().unwrap());
            }
            frames.push(Ok(Frame::trailers(trailers)));
        }
        response
            .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
            .unwrap()
    }

    async fn exercise(kind: Kind, fault: Reply, expected: Expected) {
        let blob = Blob::variant(SIZE, 9);
        let (input, request_bytes, method) = fixture_input(kind, &blob);
        let (client, server) = duplex(8192);
        let mut tasks = JoinSet::new();
        let (hold, _held) = tokio::sync::mpsc::channel(1);
        let response = Mutex::new(Some(reply(reply_message(kind, &blob, fault), fault)));
        tasks.spawn(http2::Builder::new(TokioExecutor::new()).serve_connection(
            TokioIo::new(server),
            service_fn(move |request: Request<Incoming>| {
                let response = response.lock().unwrap().take().expect("single upload");
                let expected = request_bytes.clone();
                let hold = hold.clone();
                async move {
                    assert_eq!(request.uri().path(), method);
                    assert_eq!(request.method(), hyper::Method::POST);
                    if matches!(fault, Reply::EarlySuccess) {
                        // Do not send an HTTP/2 reset while returning a premature acknowledgement.
                        hold.try_send(request.into_body()).unwrap();
                        return Ok::<_, Infallible>(response);
                    }
                    let query = Limited::new(request.into_body(), 512)
                        .collect()
                        .await
                        .unwrap()
                        .to_bytes();
                    assert_eq!(query.as_ref(), expected.as_slice());
                    Ok::<_, Infallible>(response)
                }
            }),
        ));
        let client = Mutex::new(Some(client));
        let channel = Endpoint::from_static("http://mixed.test").connect_with_connector_lazy(
            tower::service_fn(move |_| {
                future::ready(
                    client
                        .lock()
                        .unwrap()
                        .take()
                        .map(TokioIo::new)
                        .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
                )
            }),
        );
        if matches!(fault, Reply::EarlySuccess) {
            let Upload::Stream(frames) = input else {
                unreachable!()
            };
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.try_send(frames.into_iter().next().unwrap()).unwrap();
            let pending = tokio_stream::wrappers::ReceiverStream::new(rx);
            let result = timeout(
                WAIT,
                exchange::<WriteRequest, WriteResponse>(&channel, WRITE, pending),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                result.is_none(),
                "acknowledgement arrived with request body held open"
            );
            drop(tx);
            return;
        }
        let actual = timeout(WAIT, mixed::upload(&channel, input, SIZE))
            .await
            .expect("in-memory mixed upload deadline");
        let passed = match (&expected, &actual) {
            (Expected::Acknowledged, Ok(Outcome::Acknowledged))
            | (Expected::Invalid, Ok(Outcome::InvalidAcknowledgement))
            | (Expected::Uncredited, Ok(Outcome::InvalidAcknowledgement) | Err(_)) => true,
            (Expected::Item(expected), Ok(Outcome::Item(actual))) => expected == actual,
            (Expected::Rpc(expected), Err(actual)) => *expected == actual.code(),
            _ => false,
        };
        assert!(
            passed,
            "{} {fault:?}: expected {expected:?}, got {actual:?}",
            kind.name()
        );
    }

    #[tokio::test]
    async fn success_before_the_upload_ends_is_not_an_acknowledgement() {
        exercise(Kind::Stream, Reply::EarlySuccess, Expected::Invalid).await;
    }

    #[tokio::test]
    async fn both_mixed_rpcs_require_exact_envelopes() {
        use Expected::*;
        use Reply::*;
        for kind in [Kind::Stream, Kind::Batch] {
            for (fault, expected) in [
                (Exact, Acknowledged),
                (WrongEvidence, Invalid),
                (DuplicateMessage, Invalid),
                (EmptyMessageSet, Invalid),
                (PartialFrame, Uncredited),
                (WrongHttpStatus, Invalid),
                (WrongContentType, Invalid),
                (PrematureStatus, Invalid),
                (DuplicateInitialStatus, Invalid),
                (DuplicateTerminalStatus, Invalid),
                (MalformedTerminalStatus, Invalid),
                (MissingTerminalStatus, Invalid),
                (MissingTrailers, Uncredited),
                (InitialRefusal, Rpc(Code::Unavailable)),
                (TerminalRefusal, Rpc(Code::Unavailable)),
            ] {
                exercise(kind, fault, expected).await;
            }
        }
        exercise(Kind::Batch, ItemRefusal, Item(Code::ResourceExhausted)).await;
    }
}
