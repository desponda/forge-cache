use super::{CALL, Result, api, wire::google::bytestream as bs};
use api::{
    action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use sha2::{Digest as _, Sha256};
use std::net::SocketAddrV4;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub(super) struct Item {
    pub(super) bytes: Vec<u8>,
    pub(super) digest: api::Digest,
    action: api::Digest,
}

impl Item {
    pub(super) fn new(tag: u8) -> Self {
        let mut bytes = vec![27; 32 * 1024];
        bytes.extend([tag; 31]);
        let digest = digest(&bytes);
        let action = self::digest(&[b'a', tag]);
        Self {
            bytes,
            digest,
            action,
        }
    }

    fn result(&self) -> api::ActionResult {
        api::ActionResult {
            stdout_digest: Some(self.digest.clone()),
            exit_code: 7,
            ..Default::default()
        }
    }
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(CALL);
    request
}

pub(super) async fn connect(addr: SocketAddrV4) -> Result<Channel> {
    Ok(Endpoint::from_shared(format!("http://{addr}"))?
        .connect_timeout(CALL)
        .timeout(CALL)
        .connect()
        .await?)
}

pub(super) async fn seed(channel: &Channel, item: &Item) -> Result<()> {
    let absent = cas(channel, item)
        .await
        .expect_err("fresh CAS digest already exists");
    assert_eq!(
        absent.downcast_ref::<Status>().map(Status::code),
        Some(Code::NotFound)
    );
    let mut actions = ActionCacheClient::new(channel.clone());
    let lookup = api::GetActionResultRequest {
        action_digest: Some(item.action.clone()),
        digest_function: 1,
        ..Default::default()
    };
    let absent = actions
        .get_action_result(request(lookup))
        .await
        .expect_err("fresh action key already exists");
    assert_eq!(absent.code(), Code::NotFound);

    batch(channel, item).await?;
    let result = item.result();
    let echoed = actions
        .update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(item.action.clone()),
            action_result: Some(result.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await?
        .into_inner();
    assert_eq!(echoed, result);
    Ok(())
}

pub(super) async fn batch(channel: &Channel, item: &Item) -> std::result::Result<(), Status> {
    let mut cas = ContentAddressableStorageClient::new(channel.clone());
    let reply = cas
        .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(item.digest.clone()),
                data: item.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await?
        .into_inner();
    let [row]: [_; 1] = reply.responses.try_into().expect("one write receipt");
    assert_eq!(row.digest.as_ref(), Some(&item.digest));
    // The service omits the per-item status on success.
    assert_eq!(
        row.status.as_ref().map_or(0, |status| status.code),
        Code::Ok as i32,
        "{row:?}"
    );
    Ok(())
}

pub(super) async fn cas(channel: &Channel, item: &Item) -> Result<()> {
    let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone());
    tokio::time::timeout(CALL, async {
        let mut frames = client
            .read(request(bs::ReadRequest {
                resource_name: format!("blobs/{}/{}", item.digest.hash, item.digest.size_bytes),
                ..Default::default()
            }))
            .await?
            .into_inner();
        let mut offset = 0;
        while let Some(frame) = frames.message().await? {
            assert!(!frame.data.is_empty());
            let end = offset + frame.data.len();
            assert_eq!(item.bytes.get(offset..end), Some(frame.data.as_ref()));
            offset = end;
        }
        assert_eq!(offset, item.bytes.len());
        Ok::<_, tonic::Status>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn verify(channel: &Channel, item: &Item) -> Result<()> {
    cas(channel, item).await?;
    let mut actions = ActionCacheClient::new(channel.clone());
    let result = actions
        .get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(item.action.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await?
        .into_inner();
    assert_eq!(result, item.result());
    Ok(())
}

pub(super) async fn verify_after_disconnect(channel: &Channel, item: &Item) -> Result<()> {
    // Allow the existing Channel to re-establish transport at the same address.
    // This retry loop owns only reads; the fixture submits every mutation once.
    tokio::time::timeout(super::START, async {
        loop {
            match verify(channel, item).await {
                Err(error)
                    if error.downcast_ref::<Status>().is_some_and(|status| {
                        matches!(status.code(), Code::Unavailable | Code::Cancelled)
                    }) =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                result => return result,
            }
        }
    })
    .await?
}
