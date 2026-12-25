//! Protocol checks independent of the router's placement and persistence code.

use super::{
    Result, api,
    corpus::{Blob, Record},
    failure, wire,
};
use std::{error::Error as _, fmt, future::Future, time::Duration};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    metadata::{Ascii, MetadataMap, MetadataValue},
    transport::{Channel, Endpoint},
};
use wire::google::{
    bytestream::{
        QueryWriteStatusRequest, ReadRequest, ReadResponse, WriteRequest,
        byte_stream_client::ByteStreamClient,
    },
    rpc,
};

const CONNECT: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(30);
const MAX_UNARY: usize = 512 << 10;
const FRAME: usize = 32 << 10;
const MAX_READ_FRAME: usize = (64 << 10) + 64;
const SHA256: i32 = 1;
const REPLICA: &str = "x-forge-static-replica-v1";
pub(super) const RETRYABLE: &[Code] = &[Code::Unavailable, Code::DeadlineExceeded];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Visibility {
    Present,
    Absent,
    Degraded,
}

pub(super) struct Client {
    cas: api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>,
    actions: api::action_cache_client::ActionCacheClient<Channel>,
    streams: ByteStreamClient<Channel>,
    capabilities: api::capabilities_client::CapabilitiesClient<Channel>,
    owner: Option<MetadataValue<Ascii>>,
}

async fn within<T>(op: &str, call: impl Future<Output = T>) -> Result<T> {
    timeout(RPC, call)
        .await
        .map_err(|_| failure(format!("{op} exceeded the probe deadline")).into())
}

fn owner_refusal(status: &Status) -> bool {
    status.source().is_none()
        && matches!(
            (status.code(), status.message()),
            (Code::Unavailable, "owner unavailable") | (Code::DeadlineExceeded, "owner timed out")
        )
}

fn retryable_refusal(status: &Status) -> bool {
    // The router normalizes owner transport failures and catalog failures
    // into explicit refusals. Tonic can also produce these codes locally,
    // including a source-less Unavailable mapped from HTTP 503.
    owner_refusal(status)
        || (status.source().is_none()
            && status.code() == Code::Unavailable
            && status.message() == "metadata quorum unavailable")
}

fn expect_status<T>(
    op: &str,
    reply: std::result::Result<T, Status>,
    expected: impl fmt::Display,
    accepts: impl FnOnce(&Status) -> bool,
) -> Result<()> {
    match reply {
        Err(error) if accepts(&error) => Ok(()),
        Err(error) => Err(failure(format!(
            "{op} returned {:?} ({:?}), expected {expected}",
            error.code(),
            error.message()
        ))
        .into()),
        Ok(_) => Err(failure(format!("{op} succeeded, expected {expected}")).into()),
    }
}

pub(super) fn expect_error<T>(
    op: &str,
    reply: std::result::Result<T, Status>,
    codes: &[Code],
) -> Result<()> {
    expect_status(
        op,
        reply,
        format_args!("server refusal {codes:?}"),
        |error| {
            codes.contains(&error.code())
                && match error.code() {
                    Code::Unavailable | Code::DeadlineExceeded => retryable_refusal(error),
                    Code::FailedPrecondition => {
                        error.source().is_none()
                            && error.message() == "missing or unsupported action output"
                    }
                    _ => error.source().is_none(),
                }
        },
    )
}

fn expect_owner_refusal<T>(op: &str, reply: std::result::Result<T, Status>) -> Result<()> {
    expect_status(op, reply, "router owner refusal", owner_refusal)
}

fn refused_replica_item(status: Option<&rpc::Status>) -> bool {
    // Batch item failures are sanitized by cluster::cas::failure.
    status.is_some_and(|status| {
        RETRYABLE.contains(&Code::from_i32(status.code))
            && status.message == "replica operation failed"
    })
}

fn item_code(status: Option<rpc::Status>) -> Code {
    status.map_or(Code::Ok, |status| Code::from_i32(status.code))
}

fn match_item(
    expected: &[&Blob],
    seen: &mut [bool],
    digest: Option<&api::Digest>,
) -> Result<usize> {
    let index = expected
        .iter()
        .position(|blob| Some(&blob.digest) == digest)
        .ok_or_else(|| failure("batch reply has a foreign or mis-sized digest"))?;
    if std::mem::replace(&mut seen[index], true) {
        return Err(failure("batch reply repeats a digest").into());
    }
    Ok(index)
}

fn update_items(
    response: api::BatchUpdateBlobsResponse,
    expected: &[&Blob; 2],
    refuse: bool,
) -> Result<()> {
    if response.responses.len() != expected.len() {
        return Err(failure("BatchUpdateBlobs returned the wrong item count").into());
    }
    let mut seen = [false; 2];
    for row in response.responses {
        let index = match_item(expected, &mut seen, row.digest.as_ref())?;
        if refuse {
            if !refused_replica_item(row.status.as_ref()) {
                return Err(failure(format!(
                    "BatchUpdateBlobs item {index} lacked a replica refusal"
                ))
                .into());
            }
        } else {
            let code = item_code(row.status);
            if code != Code::Ok {
                return Err(
                    failure(format!("BatchUpdateBlobs item {index} returned {code:?}")).into(),
                );
            }
        }
    }
    Ok(())
}

fn single_update_item(
    response: api::BatchUpdateBlobsResponse,
    blob: &Blob,
) -> Result<std::result::Result<(), Status>> {
    let [row]: [_; 1] = response
        .responses
        .try_into()
        .map_err(|_| failure("singleton BatchUpdateBlobs returned the wrong item count"))?;
    if row.digest.as_ref() != Some(&blob.digest) {
        return Err(
            failure("singleton BatchUpdateBlobs acknowledgement changed digest or size").into(),
        );
    }
    if let Some(status) = row.status {
        let code = Code::from_i32(status.code);
        if code != Code::Ok {
            return Ok(Err(Status::new(code, status.message)));
        }
    }
    Ok(Ok(()))
}

fn read_items<const N: usize>(
    response: api::BatchReadBlobsResponse,
    expected: [(&Blob, bool); N],
) -> Result<()> {
    if response.responses.len() != expected.len() {
        return Err(failure("BatchReadBlobs returned the wrong item count").into());
    }
    let mut seen = [false; N];
    let blobs = expected.map(|(blob, _)| blob);
    for row in response.responses {
        let index = match_item(&blobs, &mut seen, row.digest.as_ref())?;
        let code = item_code(row.status);
        let (blob, present) = expected[index];
        let (want_code, want_bytes): (_, &[u8]) = if present {
            (Code::Ok, &blob.data)
        } else {
            (Code::NotFound, &[])
        };
        if code != want_code || row.compressor != 0 || row.data.as_ref() != want_bytes {
            return Err(failure(format!(
                "BatchReadBlobs item {index} differs (status {code:?})"
            ))
            .into());
        }
    }
    Ok(())
}

fn missing_items(actual: &[api::Digest], expected: &[api::Digest]) -> Result<()> {
    if actual.len() != expected.len()
        || expected
            .iter()
            .any(|want| actual.iter().filter(|got| *got == want).count() != 1)
    {
        return Err(failure("FindMissingBlobs returned an unexpected digest set").into());
    }
    Ok(())
}

fn refused_read_items(response: api::BatchReadBlobsResponse, expected: [&Blob; 3]) -> Result<()> {
    if response.responses.len() != expected.len() {
        return Err(failure("BatchReadBlobs returned the wrong item count").into());
    }
    let mut seen = [false; 3];
    for row in response.responses {
        let index = match_item(&expected, &mut seen, row.digest.as_ref())?;
        if !refused_replica_item(row.status.as_ref()) || row.compressor != 0 || !row.data.is_empty()
        {
            return Err(failure(format!(
                "BatchReadBlobs item {index} did not refuse cleanly"
            ))
            .into());
        }
    }
    Ok(())
}

fn owner_identity(metadata: &MetadataMap) -> Result<MetadataValue<Ascii>> {
    let ids = metadata.get_all(REPLICA);
    let mut values = ids.iter();
    let id = values
        .next()
        .ok_or_else(|| failure("endpoint did not advertise a storage owner identity"))?;
    let bytes = id.as_encoded_bytes();
    if values.next().is_some()
        || bytes.len() != 64
        || !bytes
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(failure("endpoint advertised an invalid or duplicate owner identity").into());
    }
    Ok(id.clone())
}

impl Client {
    pub(super) async fn connect(port: u16) -> Result<Self> {
        let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
            .connect_timeout(CONNECT)
            .connect()
            .await?;
        Ok(Self {
            cas: api::content_addressable_storage_client::ContentAddressableStorageClient::new(
                channel.clone(),
            )
            .max_decoding_message_size(MAX_UNARY)
            .max_encoding_message_size(MAX_UNARY),
            actions: api::action_cache_client::ActionCacheClient::new(channel.clone())
                .max_decoding_message_size(16 << 10)
                .max_encoding_message_size(16 << 10),
            streams: ByteStreamClient::new(channel.clone())
                .max_decoding_message_size(MAX_READ_FRAME)
                .max_encoding_message_size(FRAME + 512),
            capabilities: api::capabilities_client::CapabilitiesClient::new(channel)
                .max_decoding_message_size(4096),
            owner: None,
        })
    }

    async fn capability_reply(&mut self) -> Result<tonic::Response<api::ServerCapabilities>> {
        Ok(within(
            "GetCapabilities liveness check",
            self.capabilities
                .get_capabilities(api::GetCapabilitiesRequest::default()),
        )
        .await??)
    }

    pub(super) async fn capabilities(&mut self) -> Result<()> {
        self.capability_reply().await?;
        Ok(())
    }

    pub(super) async fn pin_owner(&mut self) -> Result<String> {
        let reply = self.capability_reply().await?;
        let identity = owner_identity(reply.metadata())?;
        let text = identity.to_str()?.to_owned();
        self.owner = Some(identity);
        Ok(text)
    }

    fn read_request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        if let Some(identity) = &self.owner {
            request.metadata_mut().insert(REPLICA, identity.clone());
        }
        request
    }

    pub(super) async fn update(
        &mut self,
        digest: &api::Digest,
        result: &api::ActionResult,
    ) -> Result<std::result::Result<api::ActionResult, Status>> {
        let request = api::UpdateActionResultRequest {
            action_digest: Some(digest.clone()),
            action_result: Some(result.clone()),
            digest_function: SHA256,
            ..Default::default()
        };
        Ok(within(
            "UpdateActionResult",
            self.actions.update_action_result(request),
        )
        .await?
        .map(tonic::Response::into_inner))
    }

    pub(super) async fn action(
        &mut self,
        digest: &api::Digest,
    ) -> Result<std::result::Result<api::ActionResult, Status>> {
        let request = self.read_request(api::GetActionResultRequest {
            action_digest: Some(digest.clone()),
            digest_function: SHA256,
            ..Default::default()
        });
        Ok(
            within("GetActionResult", self.actions.get_action_result(request))
                .await?
                .map(tonic::Response::into_inner),
        )
    }

    async fn batch_update(
        &mut self,
        blobs: &[&Blob],
    ) -> Result<std::result::Result<api::BatchUpdateBlobsResponse, Status>> {
        let request = api::BatchUpdateBlobsRequest {
            digest_function: SHA256,
            requests: blobs
                .iter()
                .map(|blob| api::batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.data.clone(),
                    compressor: 0,
                })
                .collect(),
            ..Default::default()
        };
        Ok(
            within("BatchUpdateBlobs", self.cas.batch_update_blobs(request))
                .await?
                .map(tonic::Response::into_inner),
        )
    }

    /// Retrying a singleton cannot resubmit other items that already committed.
    pub(super) async fn write_single_batch(
        &mut self,
        blob: &Blob,
    ) -> Result<std::result::Result<(), Status>> {
        let reply = match self.batch_update(&[blob]).await? {
            Ok(reply) => reply,
            Err(error) => return Ok(Err(error)),
        };
        single_update_item(reply, blob)
    }

    pub(super) async fn write_stream(
        &mut self,
        blob: &Blob,
        mut name: String,
    ) -> Result<std::result::Result<(), Status>> {
        let data = blob.data.clone();
        let frames = (0..data.len()).step_by(FRAME).map(move |offset| {
            let end = (offset + FRAME).min(data.len());
            WriteRequest {
                resource_name: std::mem::take(&mut name),
                write_offset: offset as i64,
                finish_write: end == data.len(),
                data: data[offset..end].to_vec(),
            }
        });
        let reply = within(
            "ByteStream.Write",
            self.streams.write(tokio_stream::iter(frames)),
        )
        .await?;
        match reply {
            Ok(reply) if reply.get_ref().committed_size == blob.digest.size_bytes => Ok(Ok(())),
            Ok(_) => Err(failure("ByteStream.Write acknowledged the wrong committed size").into()),
            Err(error) => Ok(Err(error)),
        }
    }

    pub(super) async fn write_blobs(&mut self, record: &Record, refuse: bool) -> Result<()> {
        let batch = [&record.output, &record.stderr];
        match self.batch_update(&batch).await? {
            Ok(reply) => update_items(reply, &batch, refuse)?,
            Err(error) if refuse => expect_error::<()>("BatchUpdateBlobs", Err(error), RETRYABLE)?,
            Err(error) => return Err(error.into()),
        }
        let reply = self
            .write_stream(&record.stdout, record.stdout.upload())
            .await?;
        if refuse {
            expect_error("ByteStream.Write", reply, RETRYABLE)?;
        } else {
            reply?;
        }
        Ok(())
    }

    async fn find_missing(
        &mut self,
        digests: Vec<api::Digest>,
    ) -> Result<std::result::Result<api::FindMissingBlobsResponse, Status>> {
        let request = self.read_request(api::FindMissingBlobsRequest {
            blob_digests: digests,
            digest_function: SHA256,
            ..Default::default()
        });
        Ok(
            within("FindMissingBlobs", self.cas.find_missing_blobs(request))
                .await?
                .map(tonic::Response::into_inner),
        )
    }

    pub(super) async fn require_missing(&mut self, expected: Vec<api::Digest>) -> Result<()> {
        let reply = self.find_missing(expected.clone()).await??;
        missing_items(&reply.missing_blob_digests, &expected)
    }

    async fn batch_read_reply(
        &mut self,
        blobs: &[&Blob],
    ) -> Result<std::result::Result<api::BatchReadBlobsResponse, Status>> {
        let request = self.read_request(api::BatchReadBlobsRequest {
            digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
            digest_function: SHA256,
            ..Default::default()
        });
        Ok(within("BatchReadBlobs", self.cas.batch_read_blobs(request))
            .await?
            .map(tonic::Response::into_inner))
    }

    async fn batch_read<const N: usize>(&mut self, expected: [(&Blob, bool); N]) -> Result<()> {
        let blobs = expected.map(|(blob, _)| blob);
        read_items(self.batch_read_reply(&blobs).await??, expected)
    }

    async fn query(
        &mut self,
        name: String,
    ) -> Result<std::result::Result<wire::google::bytestream::QueryWriteStatusResponse, Status>>
    {
        let request = self.read_request(QueryWriteStatusRequest {
            resource_name: name,
        });
        Ok(
            within("QueryWriteStatus", self.streams.query_write_status(request))
                .await?
                .map(tonic::Response::into_inner),
        )
    }

    pub(super) async fn check_wrong_size(&mut self, exact: &Blob) -> Result<()> {
        let mut digest = exact.digest.clone();
        digest.size_bytes += 1;
        let wrong = Blob {
            digest,
            data: Vec::new(),
        };
        // The same hash appears twice in one request. Only the exact length can hit.
        self.batch_read([(exact, true), (&wrong, false)]).await?;
        expect_error(
            "mis-sized QueryWriteStatus",
            self.query(wrong.upload()).await?,
            &[Code::NotFound],
        )?;
        self.read(&wrong, 0, 1, None).await
    }

    /// A degraded read must still return exact payload bytes. Presence and
    /// write-status probes may return a router owner refusal during replica loss.
    pub(super) async fn check_blobs(&mut self, record: &Record, mode: Visibility) -> Result<u64> {
        let present = mode != Visibility::Absent;
        let blobs = record.blobs();
        let digests = blobs.map(|blob| blob.digest.clone());
        let mut find = digests.to_vec();
        let mut expected = Vec::new();
        if present {
            let mut wrong_size = record.output.digest.clone();
            wrong_size.size_bytes += 1;
            find.push(wrong_size.clone());
            expected.push(wrong_size);
        } else {
            expected.clone_from(&find);
        }
        let mut refused = 0;
        let reply = self.find_missing(find).await?;
        match reply {
            Ok(reply) => missing_items(&reply.missing_blob_digests, &expected)?,
            Err(error) if mode == Visibility::Degraded && owner_refusal(&error) => refused += 1,
            Err(error) => return Err(error.into()),
        }

        self.batch_read(blobs.map(|blob| (blob, present))).await?;
        for blob in blobs {
            let reply = self.query(blob.upload()).await?;
            if present {
                match reply {
                    Ok(reply) => {
                        if !reply.complete || reply.committed_size != blob.digest.size_bytes {
                            return Err(failure(
                                "QueryWriteStatus returned an incomplete or mis-sized object",
                            )
                            .into());
                        }
                    }
                    Err(error) if mode == Visibility::Degraded && owner_refusal(&error) => {
                        refused += 1
                    }
                    Err(error) => return Err(error.into()),
                }
            } else {
                expect_error("QueryWriteStatus", reply, &[Code::NotFound])?;
            }
            self.read(blob, 0, 0, present.then_some(blob.data.as_slice()))
                .await?;
        }
        if present {
            // Cross the owner's standard 64 KiB frame boundary at a nonzero slice offset.
            const START: usize = (64 << 10) - 13;
            const SIZE: usize = 47;
            self.read(
                &record.stdout,
                START,
                SIZE,
                Some(&record.stdout.data[START..START + SIZE]),
            )
            .await?;
        }
        Ok(refused)
    }

    pub(super) async fn check_owner_outage(
        &mut self,
        record: &Record,
        unpublished: &Blob,
    ) -> Result<()> {
        let blobs = record.blobs();
        expect_owner_refusal(
            "FindMissingBlobs",
            self.find_missing(blobs.map(|blob| blob.digest.clone()).into())
                .await?,
        )?;
        // With metadata live, the router reports owner failures as per-item
        // statuses. A top-level RPC error cannot witness this read path.
        refused_read_items(self.batch_read_reply(&blobs).await??, blobs)?;
        for blob in blobs {
            expect_owner_refusal("QueryWriteStatus", self.query(blob.upload()).await?)?;
            expect_owner_refusal("ByteStream.Read", self.read_reply(blob, 0, 0, &[]).await?)?;
        }
        expect_error(
            "unpublished QueryWriteStatus",
            self.query(unpublished.upload()).await?,
            &[Code::NotFound],
        )
    }

    async fn read(
        &mut self,
        blob: &Blob,
        offset: usize,
        limit: usize,
        expected: Option<&[u8]>,
    ) -> Result<()> {
        let response = self
            .read_reply(blob, offset, limit, expected.unwrap_or_default())
            .await?;
        if expected.is_some() {
            response?;
        } else {
            expect_error("ByteStream.Read", response, &[Code::NotFound])?;
        }
        Ok(())
    }

    async fn read_reply(
        &mut self,
        blob: &Blob,
        offset: usize,
        limit: usize,
        expected: &[u8],
    ) -> Result<std::result::Result<(), Status>> {
        let check = async {
            let mut body = self.open_read(blob, offset, limit).await?;
            let mut remaining = expected;
            while let Some(frame) = body.message().await? {
                remaining = checked_read_bytes(remaining, &frame.data)?;
            }
            if !remaining.is_empty() {
                return Err(Status::data_loss("short ByteStream.Read body"));
            }
            // Tonic decodes the first status. A replay is evidence only
            // when there is one unambiguous terminal success on the wire.
            let trailers = body
                .trailers()
                .await?
                .ok_or_else(|| Status::data_loss("missing ByteStream.Read trailers"))?;
            let statuses = trailers.get_all("grpc-status");
            let mut codes = statuses.iter();
            if codes.next().map(|code| code.as_encoded_bytes()) != Some(b"0".as_slice())
                || codes.next().is_some()
            {
                return Err(Status::data_loss("invalid ByteStream.Read terminal status"));
            }
            Ok(())
        };
        within("ByteStream.Read", check).await
    }

    pub(super) async fn open_read(
        &mut self,
        blob: &Blob,
        offset: usize,
        limit: usize,
    ) -> std::result::Result<tonic::Streaming<ReadResponse>, Status> {
        let request = self.read_request(ReadRequest {
            resource_name: blob.resource(),
            read_offset: offset as i64,
            read_limit: limit as i64,
        });
        let response = self.streams.read(request).await?;
        if response.metadata().contains_key("grpc-status") {
            return Err(Status::data_loss(
                "unexpected ByteStream.Read status in headers",
            ));
        }
        Ok(response.into_inner())
    }

    pub(super) async fn verify_whole_read(&mut self, blob: &Blob) -> Result<()> {
        self.read(blob, 0, 0, Some(&blob.data)).await
    }
}

pub(super) fn checked_read_bytes<'a>(
    remaining: &'a [u8],
    bytes: &[u8],
) -> std::result::Result<&'a [u8], Status> {
    if bytes.is_empty() {
        return Err(Status::data_loss("empty ByteStream.Read frame"));
    }
    remaining
        .strip_prefix(bytes)
        .ok_or_else(|| Status::data_loss("wrong or excess ByteStream.Read bytes"))
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;

#[cfg(all(test, target_os = "linux"))]
#[path = "read_completion_tests.rs"]
mod read_completion_tests;
