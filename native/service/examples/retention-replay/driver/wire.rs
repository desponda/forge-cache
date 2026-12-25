use crate::{
    Result,
    evidence::{BLOCK, require},
};
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, sync::Arc, time::Duration};
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod generated {
    tonic::include_proto!("api");
}
use generated::build::bazel::remote::execution::v2::{
    self as api, action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const RPC: Duration = Duration::from_secs(10);

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

#[derive(Clone)]
pub(super) struct Blob {
    digest: api::Digest,
    bytes: Arc<[u8]>,
}

pub(super) struct Corpus {
    pub(super) blobs: Vec<Blob>,
    pub(super) action: api::ActionResult,
    action_key: api::Digest,
}

impl Corpus {
    pub(super) fn new(size: usize) -> Self {
        let blobs: Vec<_> = (0..size)
            .map(|i| {
                let mut bytes = vec![0; 2 * BLOCK];
                bytes[BLOCK..].fill((i + 1) as u8);
                Blob {
                    digest: digest(&bytes),
                    bytes: bytes.into(),
                }
            })
            .collect();
        let action = api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "out.o".into(),
                digest: Some(blobs[0].digest.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        Self {
            blobs,
            action,
            action_key: digest(b"compile"),
        }
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

#[derive(Clone)]
pub(super) struct Client(Channel);

impl Client {
    pub(super) async fn connect(address: SocketAddrV4) -> Result<Self> {
        let endpoint = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC)
            .timeout(RPC);
        Ok(Self(tokio::time::timeout(RPC, endpoint.connect()).await??))
    }

    fn cas(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(4 << 20)
    }

    pub(super) async fn update(&self, blob: &Blob) -> Result<api::BatchUpdateBlobsResponse> {
        let mut cas = self.cas();
        let response = tokio::time::timeout(
            RPC,
            cas.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                requests: vec![api::batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.bytes.to_vec(),
                    ..Default::default()
                }],
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await??;
        Ok(response.into_inner())
    }

    pub(super) async fn read(&self, blobs: &[&Blob]) -> Result<Vec<bool>> {
        let mut cas = self.cas();
        let response = tokio::time::timeout(
            RPC,
            cas.batch_read_blobs(request(api::BatchReadBlobsRequest {
                digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await??;
        let responses = response.into_inner().responses;
        require(responses.len() == blobs.len(), "wrong read result count")?;
        responses
            .iter()
            .zip(blobs)
            .map(|(item, blob)| {
                require(
                    item.digest.as_ref() == Some(&blob.digest) && item.compressor == 0,
                    "wrong read digest or compressor",
                )?;
                match item.status.as_ref().map_or(0, |status| status.code) {
                    code if code == Code::Ok as i32 => {
                        require(
                            item.data.as_ref() == blob.bytes.as_ref(),
                            "wrong read payload",
                        )?;
                        Ok(true)
                    }
                    code if code == Code::NotFound as i32 => {
                        require(item.data.is_empty(), "miss returned a payload")?;
                        Ok(false)
                    }
                    _ => Err("unexpected per-item read status".into()),
                }
            })
            .collect()
    }

    pub(super) async fn pinned(&self, blob: &Blob) -> Result<()> {
        require(
            self.read(&[blob]).await? == [true],
            "pinned object disappeared",
        )
    }

    pub(super) async fn exact_presence(&self, present: &[&Blob], absent: &[&Blob]) -> Result<()> {
        let blobs: Vec<_> = present.iter().chain(absent).copied().collect();
        let response = tokio::time::timeout(
            RPC,
            self.cas()
                .find_missing_blobs(request(api::FindMissingBlobsRequest {
                    blob_digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
                    digest_function: 1,
                    ..Default::default()
                })),
        )
        .await??;
        require(
            response
                .into_inner()
                .missing_blob_digests
                .iter()
                .eq(absent.iter().map(|blob| &blob.digest)),
            "wrong FindMissingBlobs result",
        )?;
        let found = self.read(&blobs).await?;
        require(
            found
                .iter()
                .copied()
                .enumerate()
                .all(|(i, found)| found == (i < present.len())),
            "wrong admitted set in full readback",
        )
    }

    pub(super) async fn put_action(&self, corpus: &Corpus) -> Result<()> {
        let mut action = ActionCacheClient::new(self.0.clone());
        tokio::time::timeout(
            RPC,
            action.update_action_result(request(api::UpdateActionResultRequest {
                action_digest: Some(corpus.action_key.clone()),
                action_result: Some(corpus.action.clone()),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await??;
        Ok(())
    }

    pub(super) async fn verify_action(&self, corpus: &Corpus) -> Result<()> {
        let mut action = ActionCacheClient::new(self.0.clone());
        let get = tokio::time::timeout(
            RPC,
            action.get_action_result(request(api::GetActionResultRequest {
                action_digest: Some(corpus.action_key.clone()),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await??;
        require(
            get.into_inner() == corpus.action,
            "action changed after retention workload",
        )
    }
}

pub(super) fn write_outcome(
    response: api::BatchUpdateBlobsResponse,
    blob: &Blob,
    require_ok: bool,
) -> Result<bool> {
    let [item] = response.responses.as_slice() else {
        return Err("wrong write result count".into());
    };
    require(
        item.digest.as_ref() == Some(&blob.digest),
        "wrong write digest",
    )?;
    let code = item.status.as_ref().map_or(0, |status| status.code);
    require(
        code == Code::Ok as i32 || !require_ok && code == Code::ResourceExhausted as i32,
        "unexpected per-item write status",
    )?;
    Ok(code == Code::Ok as i32)
}
