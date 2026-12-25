//! Mirror v1 keeps all gRPC and item failures in the measured attempt count.
use super::super::wire::build::bazel::remote::execution::v2 as api;
use super::{Blob, Result, check};
use std::{net::SocketAddrV4, time::Duration};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};

const READ_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const MESSAGE_BOUND: usize = 256 << 10;

pub(super) type Client =
    api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>;

pub(super) fn client(address: SocketAddrV4) -> Result<Client> {
    check!(
        address.ip().is_loopback() && address.port() != 0,
        "expected a loopback mirror router"
    );
    // A shared lazy channel, without a retry layer. Its first connection
    // is charged to the seed call, before any measured warmup.
    let channel = Endpoint::from_shared(format!("http://{address}"))?.connect_lazy();
    Ok(Client::new(channel)
        .max_encoding_message_size(MESSAGE_BOUND)
        .max_decoding_message_size(MESSAGE_BOUND))
}

pub(super) async fn seed(mut client: Client, blob: &Blob) -> Result<()> {
    let mut request = Request::new(api::BatchUpdateBlobsRequest {
        digest_function: 1,
        requests: vec![api::batch_update_blobs_request::Request {
            digest: Some(blob.id.clone()),
            data: blob.data.to_vec(),
            ..Default::default()
        }],
        ..Default::default()
    });
    request.set_timeout(WRITE_TIMEOUT);
    let reply = timeout(WRITE_TIMEOUT, client.batch_update_blobs(request))
        .await??
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        return Err("wrong mirror seed response count".into());
    };
    check!(
        item.digest.as_ref() == Some(&blob.id)
            && item.status.as_ref().is_none_or(|status| status.code == 0),
        "mirror seed was not acknowledged for the exact digest"
    );
    Ok(())
}

pub(super) async fn read_one(client: &mut Client, blob: &Blob) -> Result<Option<String>> {
    let mut request = Request::new(api::BatchReadBlobsRequest {
        digest_function: 1,
        digests: vec![blob.id.clone()],
        ..Default::default()
    });
    request.set_timeout(READ_TIMEOUT);
    match timeout(READ_TIMEOUT, client.batch_read_blobs(request)).await {
        Ok(Ok(reply)) => check_read(reply.into_inner(), blob),
        Ok(Err(status)) => {
            check!(status.code() != Code::Ok, "gRPC returned OK as an error");
            Ok(Some(format!("rpc_{}", status.code() as i32)))
        }
        Err(_) => Ok(Some(format!("rpc_{}", Code::DeadlineExceeded as i32))),
    }
}

pub(super) fn check_read(
    reply: api::BatchReadBlobsResponse,
    blob: &Blob,
) -> Result<Option<String>> {
    let [item] = reply.responses.as_slice() else {
        return Err("wrong mirror read response count".into());
    };
    check!(
        item.digest.as_ref() == Some(&blob.id),
        "wrong mirror read digest or size"
    );
    check!(item.compressor == 0, "unexpected mirror compression");
    let code = item.status.as_ref().map_or(0, |status| status.code);
    if code == 0 {
        check!(
            item.data.as_slice() == blob.data.as_ref(),
            "incorrect successful mirror read"
        );
        Ok(None)
    } else {
        check!(
            item.data.is_empty(),
            "failed mirror read returned payload bytes"
        );
        Ok(Some(format!("item_{code}")))
    }
}
