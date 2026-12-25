//! Protocol checks independent of the router's placement and persistence code.

use super::{
    Result, api,
    corpus::{Blob, Record},
    failure, wire,
};
use std::{future::Future, time::Duration};
use tokio::time::timeout;
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};
use wire::google::{
    bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
    rpc,
};

const CONNECT: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(30);
const MAX_UNARY: usize = 512 << 10;
const FRAME: usize = 32 << 10;
const MAX_READ_FRAME: usize = (64 << 10) + 64;
const SHA256: i32 = 1;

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
}

async fn within<T>(op: &str, call: impl Future<Output = T>) -> Result<T> {
    timeout(RPC, call)
        .await
        .map_err(|_| failure(format!("{op} exceeded the probe deadline")).into())
}

fn retryable(code: Code) -> bool {
    matches!(code, Code::Unavailable | Code::DeadlineExceeded)
}

pub(super) fn expect_error<T>(
    op: &str,
    reply: std::result::Result<T, Status>,
    codes: &[Code],
) -> Result<()> {
    match reply {
        Err(error) if codes.contains(&error.code()) => Ok(()),
        Err(error) => Err(failure(format!(
            "{op} returned {:?}, expected {codes:?}",
            error.code()
        ))
        .into()),
        Ok(_) => Err(failure(format!("{op} succeeded, expected {codes:?}")).into()),
    }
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
        let code = item_code(row.status);
        if (refuse && !retryable(code)) || (!refuse && code != Code::Ok) {
            return Err(failure(format!("BatchUpdateBlobs item {index} returned {code:?}")).into());
        }
    }
    Ok(())
}

fn read_items(
    response: api::BatchReadBlobsResponse,
    expected: &[&Blob; 3],
    present: bool,
) -> Result<()> {
    if response.responses.len() != expected.len() {
        return Err(failure("BatchReadBlobs returned the wrong item count").into());
    }
    let mut seen = [false; 3];
    for row in response.responses {
        let index = match_item(expected, &mut seen, row.digest.as_ref())?;
        let code = item_code(row.status);
        let (want_code, want_bytes): (_, &[u8]) = if present {
            (Code::Ok, &expected[index].data)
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
        })
    }

    pub(super) async fn capabilities(&mut self) -> Result<()> {
        within(
            "GetCapabilities liveness check",
            self.capabilities
                .get_capabilities(api::GetCapabilitiesRequest::default()),
        )
        .await??;
        Ok(())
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
        let request = api::GetActionResultRequest {
            action_digest: Some(digest.clone()),
            digest_function: SHA256,
            ..Default::default()
        };
        Ok(
            within("GetActionResult", self.actions.get_action_result(request))
                .await?
                .map(tonic::Response::into_inner),
        )
    }

    pub(super) async fn write_blobs(&mut self, record: &Record, refuse: bool) -> Result<()> {
        let batch = [&record.output, &record.stderr];
        let request = api::BatchUpdateBlobsRequest {
            digest_function: SHA256,
            requests: batch
                .iter()
                .map(|blob| api::batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.data.clone(),
                    compressor: 0,
                })
                .collect(),
            ..Default::default()
        };
        let reply = within("BatchUpdateBlobs", self.cas.batch_update_blobs(request)).await?;
        match reply {
            Ok(reply) => update_items(reply.into_inner(), &batch, refuse)?,
            Err(error) if refuse && retryable(error.code()) => (),
            Err(error) => return Err(error.into()),
        }

        let data = record.stdout.data.clone();
        let mut name = record.stdout.upload();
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
        if refuse {
            expect_error(
                "ByteStream.Write",
                reply,
                &[Code::Unavailable, Code::DeadlineExceeded],
            )?;
        } else if reply?.into_inner().committed_size != record.stdout.digest.size_bytes {
            return Err(failure("ByteStream.Write acknowledged the wrong committed size").into());
        }
        Ok(())
    }

    /// A degraded read must still return exact payload bytes. Presence and
    /// write-status probes may return a retryable refusal if an owner is down.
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
        let request = api::FindMissingBlobsRequest {
            blob_digests: find,
            digest_function: SHA256,
            ..Default::default()
        };
        let mut refused = 0;
        let reply = within("FindMissingBlobs", self.cas.find_missing_blobs(request)).await?;
        match reply {
            Ok(reply) => missing_items(&reply.into_inner().missing_blob_digests, &expected)?,
            Err(error) if mode == Visibility::Degraded && retryable(error.code()) => refused += 1,
            Err(error) => return Err(error.into()),
        }

        let request = api::BatchReadBlobsRequest {
            digests: Vec::from(digests),
            digest_function: SHA256,
            ..Default::default()
        };
        let reply = within("BatchReadBlobs", self.cas.batch_read_blobs(request)).await??;
        read_items(reply.into_inner(), &blobs, present)?;
        for blob in blobs {
            let query = QueryWriteStatusRequest {
                resource_name: blob.upload(),
            };
            let reply = within("QueryWriteStatus", self.streams.query_write_status(query)).await?;
            if present {
                match reply {
                    Ok(reply) => {
                        let reply = reply.into_inner();
                        if !reply.complete || reply.committed_size != blob.digest.size_bytes {
                            return Err(failure(
                                "QueryWriteStatus returned an incomplete or mis-sized object",
                            )
                            .into());
                        }
                    }
                    Err(error) if mode == Visibility::Degraded && retryable(error.code()) => {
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

    async fn read(
        &mut self,
        blob: &Blob,
        offset: usize,
        limit: usize,
        expected: Option<&[u8]>,
    ) -> Result<()> {
        let request = ReadRequest {
            resource_name: blob.resource(),
            read_offset: offset as i64,
            read_limit: limit as i64,
        };
        let check = async {
            let mut body = self.streams.read(request).await?.into_inner();
            let mut remaining = expected.unwrap_or_default();
            while let Some(frame) = body.message().await? {
                if frame.data.is_empty() {
                    return Err(Status::data_loss("empty ByteStream.Read frame"));
                }
                remaining = remaining
                    .strip_prefix(frame.data.as_ref())
                    .ok_or_else(|| Status::data_loss("wrong or excess ByteStream.Read bytes"))?;
            }
            if !remaining.is_empty() {
                return Err(Status::data_loss("short ByteStream.Read body"));
            }
            Ok(())
        };
        let response = within("ByteStream.Read", check).await?;
        if expected.is_some() {
            response?;
        } else {
            expect_error("ByteStream.Read", response, &[Code::NotFound])?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
