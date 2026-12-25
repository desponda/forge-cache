//! A read can seed other clients' replies. Verify its terminal status separately
//! from the payload, before publishing any bytes or range proofs.
use super::RequestChannel;
use crate::{
    api::{BatchReadBlobsRequest, BatchReadBlobsResponse},
    codec::BatchCodec,
};
use http_body_util::BodyExt;
use hyper::body::{Body as _, Frame};
use tonic::{Request, Response, Status, Streaming, body::Body, metadata::MetadataMap};
use tower::ServiceExt;

#[cfg(test)]
mod tests;

fn malformed() -> Status {
    Status::data_loss("invalid owner read completion")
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
pub(super) async fn batch(
    channel: RequestChannel,
    query: BatchReadBlobsRequest,
) -> Result<Response<BatchReadBlobsResponse>, Status> {
    unary(
        channel,
        query,
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
        BatchCodec::<BatchReadBlobsRequest, BatchReadBlobsResponse>::default(),
        8 << 20,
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
    // Tonic discards the raw trailers when their first status is a failure.
    // Classify duplicate statuses before decoding so order cannot turn a
    // malformed reply into an ordinary availability failure.
    let channel = channel.map_response(|mut reply: hyper::Response<Body>| {
        // A status in initial headers is valid only for a trailers-only response.
        let count = reply
            .headers()
            .get_all("grpc-status")
            .iter()
            .take(2)
            .count();
        if count > 1 || (count == 1 && !reply.body().is_end_stream()) {
            reply.headers_mut().remove("grpc-status");
            malformed()
                .add_header(reply.headers_mut())
                .expect("fixed gRPC status is valid");
        }
        reply.map(|body| {
            Body::new(body.map_frame(|frame| match frame.into_trailers() {
                Ok(mut trailers) => {
                    if trailers.get_all("grpc-status").iter().nth(1).is_some() {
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
    });
    let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(limit);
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
