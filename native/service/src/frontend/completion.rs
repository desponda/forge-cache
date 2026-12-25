//! A read can seed other clients' replies. Verify its terminal status separately
//! from the payload, before publishing any bytes or range proofs.
use super::RequestChannel;
use crate::{
    api::{BatchReadBlobsRequest, BatchReadBlobsResponse},
    codec::BatchCodec,
};
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};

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
    let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(8 << 20);
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    let reply = client
        .server_streaming(
            Request::new(query),
            hyper::http::uri::PathAndQuery::from_static(
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
            ),
            BatchCodec::<BatchReadBlobsRequest, BatchReadBlobsResponse>::default(),
        )
        .await?;
    let mut input = body(reply)?;
    let response = input.message().await?.ok_or_else(malformed)?;
    if input.message().await.map_err(after_evidence)?.is_some() {
        return Err(malformed());
    }
    finish(&mut input).await.map_err(after_evidence)?;
    Ok(Response::new(response))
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
