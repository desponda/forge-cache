//! Verify terminal status independently before publishing a read, a range
//! proof or an acknowledgement from an owner.
use super::RequestChannel;
use crate::{
    api::{BatchReadBlobsRequest, BatchReadBlobsResponse},
    codec::BatchCodec,
    wire::google::bytestream::{WriteRequest, WriteResponse},
};
use http_body_util::BodyExt;
use hyper::body::{Body as _, Frame};
use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use tokio_stream::StreamExt as _;
use tonic::{Request, Response, Status, Streaming, body::Body, metadata::MetadataMap};
use tower::ServiceExt as _;

#[cfg(test)]
mod tests;

fn malformed() -> Status {
    Status::data_loss("invalid owner RPC completion")
}

// Tonic can report the first status before handing a response or trailers to
// its caller. Inspect the wire envelope once for all forwarded owner calls.
pub(super) fn inspect(reply: hyper::Response<Body>) -> hyper::Response<Body> {
    inspect_owner(reply, None)
}

// Check before tonic turns a trailers-only NotFound into a fallback signal.
// A refusal before admission can lack the echo, but cannot grant any data.
pub(super) fn inspect_owner(
    reply: hyper::Response<Body>,
    echo: Option<&hyper::header::HeaderValue>,
) -> hyper::Response<Body> {
    use crate::incoming::{CYCLE_REPLICA, DISPOSABLE_REPLICA, LARGE_REPLICA, REPLICA};
    let cycle = echo.is_some();
    if let Some(expected) = echo {
        let headers = reply.headers();
        let mut ids = headers.get_all(REPLICA).iter();
        let refused = headers.get("grpc-status").is_some_and(|code| {
            !matches!(
                tonic::Code::from_bytes(code.as_bytes()),
                tonic::Code::Ok | tonic::Code::NotFound
            )
        });
        if !(refused && !headers.contains_key(REPLICA))
            && (ids.next() != Some(expected) || ids.next().is_some())
            || headers.contains_key(CYCLE_REPLICA)
            || headers.contains_key(DISPOSABLE_REPLICA)
            || headers.contains_key(LARGE_REPLICA)
        {
            return malformed().into_http();
        }
    }
    let reply = if cycle { receipt(reply) } else { reply };
    let values = reply.headers().get_all("grpc-status");
    let mut statuses = values.iter();
    let first = statuses.next().is_some();
    let ended = reply.body().is_end_stream();
    if first && (!ended || statuses.next().is_some()) {
        return malformed().into_http();
    }
    if ended {
        return reply;
    }
    reply.map(|body| {
        Body::new(body.map_frame(move |frame| match frame.into_trailers() {
            Ok(mut trailers) => {
                if trailers.get_all("grpc-status").iter().nth(1).is_some()
                    || (cycle
                        && [REPLICA, LARGE_REPLICA, CYCLE_REPLICA, DISPOSABLE_REPLICA]
                            .iter()
                            .any(|name| trailers.contains_key(*name)))
                {
                    trailers.clear();
                    malformed()
                        .add_header(&mut trailers)
                        .expect("fixed gRPC status is valid");
                }
                Frame::trailers(trailers)
            }
            Err(data) => data,
        }))
    })
}

// A pinned proof or record acknowledgement must also have our owners'
// canonical HTTP envelope. Tonic can otherwise accept an OK trailer on
// an error response. RequestChannel already checks status cardinality.
pub(super) fn receipt(reply: hyper::Response<Body>) -> hyper::Response<Body> {
    let mut types = reply.headers().get_all(hyper::header::CONTENT_TYPE).iter();
    if reply.status() != hyper::StatusCode::OK
        || !types
            .next()
            .is_some_and(|v| v == "application/grpc" || v == "application/grpc+proto")
        || types.next().is_some()
    {
        malformed().into_http()
    } else {
        reply
    }
}

pub(super) fn body<T>(reply: Response<Streaming<T>>) -> Result<Streaming<T>, Status> {
    if reply.metadata().contains_key("grpc-status") {
        return Err(malformed());
    }
    Ok(reply.into_inner())
}

// Call only after EOF. Tonic uses the first status. Require exactly one.
pub(super) async fn finish<T>(body: &mut Streaming<T>) -> Result<MetadataMap, Status> {
    let trailers = body.trailers().await?.ok_or_else(malformed)?;
    let values = trailers.get_all("grpc-status");
    let mut statuses = values.iter();
    if statuses.next().map(|v| v.as_encoded_bytes()) != Some(b"0".as_slice())
        || statuses.next().is_some()
    {
        return Err(malformed());
    }
    Ok(trailers)
}

// A unary decoder silently drains extra replies and merges headers with
// trailers. Use the same wire method and bounded decoder but inspect both.
pub(super) const BATCH_REPLY_LIMIT: usize = 8 << 20;

pub(super) async fn batch(
    channel: RequestChannel,
    query: BatchReadBlobsRequest,
) -> Result<Response<BatchReadBlobsResponse>, Status> {
    bounded_batch(channel, query, BATCH_REPLY_LIMIT).await
}

pub(super) async fn bounded_batch(
    channel: RequestChannel,
    query: BatchReadBlobsRequest,
    max_reply: usize,
) -> Result<Response<BatchReadBlobsResponse>, Status> {
    unary(
        channel,
        query,
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
        BatchCodec::<BatchReadBlobsRequest, BatchReadBlobsResponse>::default(),
        max_reply,
        after_evidence,
    )
    .await
    .map(Response::new)
}

// A diagnostic inventory can tolerate a missing owner, but must not interpret
// a contradicted page as an owner absence. Classify errors after the message
// separately for each method.
pub(super) async fn unary<A, B, C>(
    channel: RequestChannel,
    query: A,
    path: &'static str,
    codec: C,
    limit: usize,
    after_reply: fn(Status) -> Status,
) -> Result<B, Status>
where
    A: Send + Sync + 'static,
    B: Send + Sync + 'static,
    C: tonic::codec::Codec<Encode = A, Decode = B>,
{
    let mut client =
        tonic::client::Grpc::new(channel.map_response(receipt)).max_decoding_message_size(limit);
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    let reply = client
        .server_streaming(
            Request::new(query),
            hyper::http::uri::PathAndQuery::from_static(path),
            codec,
        )
        .await?;
    single(reply, after_reply).await
}

// Keep the request streamed. Inspect the response as a stream too, since
// the generated client otherwise discards extra acknowledgements.
pub(super) async fn write(
    channel: RequestChannel,
    frames: impl tokio_stream::Stream<Item = WriteRequest> + Send + 'static,
) -> Result<Response<WriteResponse>, Status> {
    write_observed(channel, frames, Arc::new(WriteProgress::default())).await
}

pub(super) async fn write_observed(
    channel: RequestChannel,
    frames: impl tokio_stream::Stream<Item = WriteRequest> + Send + 'static,
    progress: Arc<WriteProgress>,
) -> Result<Response<WriteResponse>, Status> {
    let frame_progress = progress.clone();
    let frames = frames.map(move |frame| {
        if frame.finish_write {
            frame_progress.finish_frame.store(true, Ordering::Release);
        }
        frame
    });
    let body_progress = progress.clone();
    let channel = channel.map_request(move |request: hyper::Request<Body>| {
        request.map(|body| {
            Body::new(WriteBody {
                body,
                progress: body_progress.clone(),
                watch_first_data: body_progress.watch_silence,
            })
        })
    });
    let mut client =
        tonic::client::Grpc::new(channel.map_response(receipt)).max_decoding_message_size(128);
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    let reply = client
        .streaming(
            Request::new(frames),
            hyper::http::uri::PathAndQuery::from_static("/google.bytestream.ByteStream/Write"),
            tonic_prost::ProstCodec::default(),
        )
        .await?;
    if progress.watch_silence {
        progress.response_started.store(true, Ordering::Relaxed);
    }
    let mut input = body(reply)?;
    let response = input.message().await?.ok_or_else(malformed)?;
    // Sample at the first acknowledgement. Later upload progress cannot
    // authorize it retroactively while we drain the reply's trailers.
    if !progress.request_end.load(Ordering::Acquire) {
        return Err(Status::data_loss(
            "owner acknowledged before upload request completion",
        ));
    }
    if input.message().await.map_err(|_| malformed())?.is_some() {
        return Err(malformed());
    }
    finish(&mut input).await.map_err(|_| malformed())?;
    Ok(Response::new(response))
}

#[derive(Default)]
pub(super) struct WriteProgress {
    finish_frame: AtomicBool,
    request_end: AtomicBool,
    watch_silence: bool,
    first_data: AtomicBool,
    response_started: AtomicBool,
}

impl WriteProgress {
    pub(super) fn watch_silence() -> Self {
        Self {
            watch_silence: true,
            ..Self::default()
        }
    }

    pub(super) fn waiting_for_response(&self) -> bool {
        self.first_data.load(Ordering::Acquire) && !self.response_started.load(Ordering::Relaxed)
    }
}

struct WriteBody {
    body: Body,
    progress: Arc<WriteProgress>,
    watch_first_data: bool,
}

impl hyper::body::Body for WriteBody {
    type Data = prost::bytes::Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let frame = Pin::new(&mut this.body).poll_frame(cx);
        if this.watch_first_data
            && matches!(&frame, Poll::Ready(Some(Ok(frame))) if frame.is_data())
        {
            this.watch_first_data = false;
            this.progress.first_data.store(true, Ordering::Release);
        }
        let ended = match &frame {
            Poll::Ready(None) => true,
            Poll::Ready(Some(Ok(_))) => this.body.is_end_stream(),
            _ => false,
        };
        // Tonic can poll the source ahead of the HTTP/2 writer. Only the
        // encoded body's final poll counts. DATA can still be locally queued.
        if ended && this.progress.finish_frame.load(Ordering::Acquire) {
            this.progress.request_end.store(true, Ordering::Release);
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

async fn single<T>(
    reply: Response<Streaming<T>>,
    after_reply: fn(Status) -> Status,
) -> Result<T, Status> {
    let mut input = body(reply)?;
    let response = input.message().await?.ok_or_else(malformed)?;
    if input.message().await.map_err(after_reply)?.is_some() {
        return Err(malformed());
    }
    finish(&mut input).await.map_err(after_reply)?;
    Ok(response)
}

// A miss after data or a receipt is contradictory. Never count it as an
// ordinary miss, including when deciding to publish a degraded action.
pub(super) fn after_evidence(error: Status) -> Status {
    if error.code() == tonic::Code::NotFound {
        Status::data_loss("replica disappeared mid-read")
    } else {
        error
    }
}
