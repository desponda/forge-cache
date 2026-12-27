//! Check the gRPC envelope before an item verdict can enter the ledger.
use http_body_util::BodyExt as _;
use hyper::{
    HeaderMap, Response, StatusCode,
    body::{Body as _, Frame},
    http::uri::PathAndQuery,
};
use prost::Message;
use std::{fmt, time::Duration};
use tokio::time::{Instant, timeout_at};
use tonic::{Request, Status, body::Body, client::Grpc, transport::Channel};
use tower::ServiceBuilder;

use super::{MAX_MESSAGE, RPC};

const STATUS: &str = "grpc-status";
const INVALID_HEADERS: &str = "invalid gRPC response headers";
const INVALID_TRAILERS: &str = "invalid gRPC response trailers";
const DIRECT_OWNER: &str = "expected a router, found a direct storage owner";
const NO_MESSAGE: &str = "missing gRPC response message";
const EXTRA_MESSAGE: &str = "extra gRPC response message";
const CLIENT_DEADLINE: &str = "client deadline before complete response";

#[derive(Debug)]
pub(super) enum Failure {
    Before(Status),
    After(Status),
    Malformed(&'static str),
}

impl Failure {
    pub(super) fn protocol_reason(&self) -> Option<&'static str> {
        match self {
            Self::Malformed(reason) => Some(reason),
            Self::After(status) if status.message() == CLIENT_DEADLINE => {
                Some("client deadline waiting for gRPC completion")
            }
            Self::After(status) => {
                envelope_reason(status).or(Some("gRPC failed after response message"))
            }
            Self::Before(status) => envelope_reason(status),
        }
    }

    pub(super) fn code(&self) -> tonic::Code {
        match self {
            Self::Before(status) | Self::After(status) => status.code(),
            Self::Malformed(_) => tonic::Code::DataLoss,
        }
    }
}

fn envelope_reason(status: &Status) -> Option<&'static str> {
    match (status.code(), status.message()) {
        (tonic::Code::DataLoss, INVALID_HEADERS) => Some(INVALID_HEADERS),
        (tonic::Code::DataLoss, INVALID_TRAILERS) => Some(INVALID_TRAILERS),
        (tonic::Code::FailedPrecondition, DIRECT_OWNER) => Some(DIRECT_OWNER),
        _ => None,
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(reason) = self.protocol_reason() {
            return write!(f, "{}: {reason}", self.code());
        }
        match self {
            Self::Before(status) | Self::After(status) => status.fmt(f),
            Self::Malformed(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for Failure {}

fn owner_header(headers: &HeaderMap) -> bool {
    headers.contains_key("x-forge-static-replica-v1")
        || headers.contains_key("x-forge-large-replica-v1")
}

fn has_one_status(headers: &HeaderMap) -> bool {
    let statuses = headers.get_all(STATUS);
    let mut values = statuses.iter();
    values
        .next()
        .is_some_and(|value| matches!(value.as_bytes(), [b'0'..=b'9'] | [b'1', b'0'..=b'6']))
        && values.next().is_none()
}

// Tonic may consume a status before exposing the response to the caller.
// Check multiplicity and provenance while the HTTP headers are still distinct.
fn inspect(reply: Response<Body>) -> Response<Body> {
    let headers = reply.headers();
    if owner_header(headers) {
        return Status::failed_precondition(DIRECT_OWNER).into_http();
    }
    let content_types = headers.get_all(hyper::header::CONTENT_TYPE);
    let mut content_types = content_types.iter();
    let is_grpc = content_types.next().is_some_and(|value| {
        matches!(
            value.as_bytes(),
            b"application/grpc" | b"application/grpc+proto"
        )
    }) && content_types.next().is_none();
    if reply.status() != StatusCode::OK || !is_grpc {
        return Status::data_loss(INVALID_HEADERS).into_http();
    }
    let ended = reply.body().is_end_stream();
    if headers.contains_key(STATUS) {
        // Nonzero trailers-only results are valid refusals with no item verdict.
        if !ended || !has_one_status(headers) || headers[STATUS] == "0" {
            return Status::data_loss(INVALID_HEADERS).into_http();
        }
        return reply;
    }
    if ended {
        return Status::data_loss(INVALID_TRAILERS).into_http();
    }

    reply.map(|body| {
        Body::new(body.map_frame(|frame| match frame.into_trailers() {
            Ok(trailers) if owner_header(&trailers) => {
                status_frame(Status::failed_precondition(DIRECT_OWNER))
            }
            Ok(trailers) if !has_one_status(&trailers) => {
                status_frame(Status::data_loss(INVALID_TRAILERS))
            }
            Ok(trailers) => Frame::trailers(trailers),
            Err(data) => data,
        }))
    })
}

fn status_frame(status: Status) -> Frame<prost::bytes::Bytes> {
    let mut headers = HeaderMap::new();
    status.add_header(&mut headers).expect("static gRPC status");
    Frame::trailers(headers)
}

async fn bounded<T>(
    deadline: Instant,
    future: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    timeout_at(deadline, future)
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded(CLIENT_DEADLINE)))
}

pub(super) async fn unary<A, B>(
    channel: Channel,
    path: &'static str,
    query: A,
    limit: usize,
) -> Result<B, Failure>
where
    A: Message + Send + Sync + 'static,
    B: Message + Default + Send + Sync + 'static,
{
    unary_request(channel, path, Request::new(query), limit).await
}

pub(super) async fn unary_request<A, B>(
    channel: Channel,
    path: &'static str,
    request: Request<A>,
    limit: usize,
) -> Result<B, Failure>
where
    A: Message + Send + Sync + 'static,
    B: Message + Default + Send + Sync + 'static,
{
    exchange(
        ServiceBuilder::new().map_response(inspect).service(channel),
        path,
        request,
        limit,
        RPC,
    )
    .await
}

async fn exchange<A, B, T>(
    channel: T,
    path: &'static str,
    mut request: Request<A>,
    limit: usize,
    budget: Duration,
) -> Result<B, Failure>
where
    A: Message + Send + Sync + 'static,
    B: Message + Default + Send + Sync + 'static,
    T: tonic::client::GrpcService<Body>,
    T::ResponseBody: Send + 'static,
    <T::ResponseBody as hyper::body::Body>::Error: Into<tonic::codegen::StdError>,
{
    let deadline = Instant::now() + budget;
    let mut client = Grpc::new(channel)
        .max_encoding_message_size(MAX_MESSAGE)
        .max_decoding_message_size(limit);
    request.set_timeout(budget);
    let response = bounded(deadline, async {
        client
            .ready()
            .await
            .map_err(|_| Status::unavailable("router channel unavailable"))?;
        client
            .server_streaming(
                request,
                PathAndQuery::from_static(path),
                tonic_prost::ProstCodec::default(),
            )
            .await
    })
    .await
    .map_err(Failure::Before)?;
    let mut stream = response.into_inner();
    let first = bounded(deadline, stream.message())
        .await
        .map_err(Failure::Before)?
        .ok_or(Failure::Malformed(NO_MESSAGE))?;
    if bounded(deadline, stream.message())
        .await
        .map_err(Failure::After)?
        .is_some()
    {
        return Err(Failure::Malformed(EXTRA_MESSAGE));
    }
    let terminal = bounded(deadline, stream.trailers())
        .await
        .map_err(Failure::After)?;
    if !terminal.as_ref().is_some_and(|headers| {
        headers.get(STATUS).map(|value| value.as_encoded_bytes()) == Some(b"0".as_slice())
    }) {
        return Err(Failure::Malformed(INVALID_TRAILERS));
    }
    Ok(first)
}

#[cfg(test)]
#[path = "strict_tests.rs"]
pub(super) mod tests;
