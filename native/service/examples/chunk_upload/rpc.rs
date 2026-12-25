use super::{Chunk, Result, SHA256, require, wire};
use hyper::http::uri::PathAndQuery;
use prost::Message;
use serde_json::{Value, json};
use std::{collections::BTreeMap, net::SocketAddrV4, time::Duration};
use tonic::{
    Request, Response, Status, Streaming,
    client::Grpc,
    transport::{Channel, Endpoint},
};
use tonic_prost::ProstCodec;
use wire::{
    build::bazel::remote::execution::v2::{
        Digest, FindMissingBlobsRequest, FindMissingBlobsResponse, GetCapabilitiesRequest,
        GetChunkMappingRequest, GetChunkMappingResponse, RegisterChunkMappingRequest,
        RegisterChunkMappingResponse, ServerCapabilities, chunking_function,
    },
    google::bytestream::{ReadRequest, ReadResponse, WriteRequest, WriteResponse},
};

const CALL: Duration = Duration::from_secs(12);
const MAX_MESSAGE: usize = 1 << 20;
const FRAME: usize = 64 << 10;
const PAGE: usize = 64;
const MAX_READ_MESSAGES: usize = 1024;
const UNKNOWN: i32 = chunking_function::Value::Unknown as i32;
const CAPS: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const FIND: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
const GET: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetChunkMapping";
const REGISTER: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/RegisterChunkMapping";
const READ: &str = "/google.bytestream.ByteStream/Read";
const WRITE: &str = "/google.bytestream.ByteStream/Write";

#[derive(Default)]
pub(super) struct Traffic {
    calls: usize,
    request_messages: usize,
    request_protobuf_bytes: usize,
    response_messages: usize,
    pub(super) payload_sent: usize,
    pub(super) payload_received: usize,
}

impl Traffic {
    fn sent(&mut self, message: &impl Message) {
        self.request_messages += 1;
        self.request_protobuf_bytes += message.encoded_len();
    }

    pub(super) fn request_record_bytes(&self) -> usize {
        self.request_protobuf_bytes + 5 * self.request_messages
    }

    pub(super) fn receipt(&self) -> Value {
        json!({
            "rpc_calls": self.calls,
            "request_messages": self.request_messages,
            "request_payload_bytes": self.payload_sent,
            "request_protobuf_bytes": self.request_protobuf_bytes,
            // The request protobuf count includes the payload above. Add
            // only the gRPC envelope to get uncompressed record bytes.
            "request_grpc_record_bytes": self.request_record_bytes(),
            "response_messages": self.response_messages,
            "response_payload_bytes": self.payload_received,
        })
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(CALL);
    request
}

fn body<T>(response: Response<Streaming<T>>) -> Result<Streaming<T>> {
    require(
        !response.metadata().contains_key("grpc-status"),
        "unexpected gRPC status before data",
    )?;
    Ok(response.into_inner())
}

async fn terminal<T>(stream: &mut Streaming<T>) -> Result<()> {
    let trailers = stream.trailers().await?.ok_or("missing gRPC trailers")?;
    let all = trailers.get_all("grpc-status");
    let mut statuses = all.iter();
    require(
        statuses.next().map(|status| status.as_encoded_bytes()) == Some(b"0".as_slice())
            && statuses.next().is_none(),
        "expected one terminal gRPC status OK",
    )
}

async fn one<T>(response: Response<Streaming<T>>, traffic: &mut Traffic) -> Result<T> {
    let mut stream = body(response)?;
    let message = stream.message().await?.ok_or("missing RPC response")?;
    require(stream.message().await?.is_none(), "extra RPC response")?;
    terminal(&mut stream).await?;
    traffic.response_messages += 1;
    Ok(message)
}

pub(super) struct Owner(Channel);

impl Owner {
    pub(super) fn new(port: u16) -> Result<Self> {
        let addr = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, port);
        Ok(Self(
            Endpoint::from_shared(format!("http://{addr}"))?
                .connect_timeout(CALL)
                .connect_lazy(),
        ))
    }

    async fn grpc(&self) -> Result<Grpc<Channel>> {
        let mut grpc = Grpc::new(self.0.clone())
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        grpc.ready()
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        Ok(grpc)
    }

    async fn receive<I, O>(
        &self,
        path: &'static str,
        message: I,
        traffic: &mut Traffic,
    ) -> Result<Response<Streaming<O>>>
    where
        I: Message + Send + Sync + 'static,
        O: Message + Default + Send + Sync + 'static,
    {
        traffic.calls += 1;
        traffic.sent(&message);
        Ok(self
            .grpc()
            .await?
            .server_streaming(
                request(message),
                PathAndQuery::from_static(path),
                ProstCodec::default(),
            )
            .await?)
    }

    async fn send<I, O>(
        &self,
        path: &'static str,
        messages: Vec<I>,
        traffic: &mut Traffic,
    ) -> Result<O>
    where
        I: Message + Send + Sync + 'static,
        O: Message + Default + Send + Sync + 'static,
    {
        traffic.calls += 1;
        for message in &messages {
            traffic.sent(message);
        }
        let response = self
            .grpc()
            .await?
            .streaming(
                request(tokio_stream::iter(messages)),
                PathAndQuery::from_static(path),
                ProstCodec::default(),
            )
            .await?;
        one(response, traffic).await
    }

    pub(super) async fn capabilities(&self, mapping: bool, traffic: &mut Traffic) -> Result<()> {
        tokio::time::timeout(CALL, async {
            let response = self
                .receive(CAPS, GetCapabilitiesRequest::default(), traffic)
                .await?;
            let reply: ServerCapabilities = one(response, traffic).await?;
            let version = reply
                .high_api_version
                .ok_or("missing server REAPI version")?;
            let cache = reply
                .cache_capabilities
                .ok_or("missing cache capabilities")?;
            require(
                cache.digest_functions.contains(&SHA256),
                "owner must advertise SHA-256",
            )?;
            if mapping {
                require(
                    (version.major, version.minor) >= (2, 13)
                        && version.prerelease.is_empty()
                        && cache.split_blob_support
                        && cache.splice_blob_support,
                    "mapping owner must advertise REAPI 2.13 Get and Register support",
                )
            } else {
                require(
                    !cache.split_blob_support && !cache.splice_blob_support,
                    "control owner must have mapping disabled",
                )
            }
        })
        .await?
    }

    pub(super) async fn expect_missing(
        &self,
        ids: &[&Digest],
        expected: &[&Digest],
        traffic: &mut Traffic,
    ) -> Result<()> {
        let mut outstanding: BTreeMap<_, _> =
            expected.iter().map(|&id| (id.hash.as_str(), id)).collect();
        require(
            outstanding.len() == expected.len(),
            "duplicate expected missing digest",
        )?;
        for page in ids.chunks(PAGE) {
            tokio::time::timeout(CALL, async {
                let message = FindMissingBlobsRequest {
                    blob_digests: page.iter().map(|&id| id.clone()).collect(),
                    digest_function: SHA256,
                    ..Default::default()
                };
                let response = self.receive(FIND, message, traffic).await?;
                let reply: FindMissingBlobsResponse = one(response, traffic).await?;
                for id in reply.missing_blob_digests {
                    require(
                        page.iter().any(|&requested| requested == &id)
                            && outstanding.remove(id.hash.as_str()) == Some(&id),
                        "unexpected, wrong-size or repeated missing digest",
                    )?;
                }
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            })
            .await??;
        }
        require(
            outstanding.is_empty(),
            "expected missing digest already exists",
        )
    }

    pub(super) async fn map_seed(
        &self,
        id: &Digest,
        chunks: &[Chunk<'_>],
        traffic: &mut Traffic,
    ) -> Result<()> {
        tokio::time::timeout(CALL, async {
            let request = GetChunkMappingRequest {
                blob_digest: Some(id.clone()),
                digest_function: SHA256,
                ..Default::default()
            };
            let response = self.receive(GET, request, traffic).await?;
            let mut stream = body(response)?;
            let mut expected = chunks.iter();
            while let Some(page) = stream.message().await? {
                let page: GetChunkMappingResponse = page;
                traffic.response_messages += 1;
                if traffic.response_messages == 1 {
                    require(
                        page.chunking_function == UNKNOWN,
                        "seed mapping must use Forge CDC",
                    )?;
                }
                require(!page.chunk_digests.is_empty(), "empty seed mapping page")?;
                for id in page.chunk_digests {
                    require(
                        expected.next().is_some_and(|chunk| chunk.id == id),
                        "seed mapping disagrees with the expected ordered CDC digests",
                    )?;
                }
            }
            terminal(&mut stream).await?;
            require(expected.next().is_none(), "incomplete seed mapping")
        })
        .await?
    }

    pub(super) async fn put(&self, id: &Digest, bytes: &[u8], traffic: &mut Traffic) -> Result<()> {
        let resource = format!(
            "uploads/chunk-upload-v1/blobs/{}/{}",
            id.hash, id.size_bytes
        );
        let messages = bytes
            .chunks(FRAME)
            .enumerate()
            .map(|(index, data)| WriteRequest {
                resource_name: if index == 0 {
                    resource.clone()
                } else {
                    String::new()
                },
                write_offset: (index * FRAME) as i64,
                data: data.to_vec(),
                finish_write: index * FRAME + data.len() == bytes.len(),
            })
            .collect();
        let reply: WriteResponse =
            tokio::time::timeout(CALL, self.send(WRITE, messages, traffic)).await??;
        require(
            reply.committed_size == id.size_bytes,
            "wrong committed write size",
        )?;
        traffic.payload_sent += bytes.len();
        Ok(())
    }

    pub(super) async fn register(
        &self,
        id: &Digest,
        chunks: &[Chunk<'_>],
        traffic: &mut Traffic,
    ) -> Result<()> {
        let messages = register_pages(id, chunks)?;
        let reply: RegisterChunkMappingResponse =
            tokio::time::timeout(CALL, self.send(REGISTER, messages, traffic)).await??;
        require(
            reply.blob_digest.as_ref() == Some(id),
            "wrong registered parent digest",
        )
    }

    pub(super) async fn check_read(
        &self,
        id: &Digest,
        mut expected: &[u8],
        traffic: &mut Traffic,
    ) -> Result<()> {
        tokio::time::timeout(CALL, async {
            let request = ReadRequest {
                resource_name: format!("blobs/{}/{}", id.hash, id.size_bytes),
                ..Default::default()
            };
            let response = self.receive(READ, request, traffic).await?;
            let mut stream = body(response)?;
            let mut messages = 0;
            while let Some(message) = stream.message().await? {
                let message: ReadResponse = message;
                let data: &[u8] = message.data.as_ref();
                messages += 1;
                require(messages <= MAX_READ_MESSAGES, "too many read frames")?;
                require(
                    !data.is_empty() && expected.starts_with(data),
                    "unexpected or excess parent bytes",
                )?;
                expected = &expected[data.len()..];
                traffic.payload_received += data.len();
            }
            terminal(&mut stream).await?;
            require(expected.is_empty(), "short parent read")?;
            traffic.response_messages += messages;
            Ok(())
        })
        .await?
    }
}

fn register_pages(id: &Digest, chunks: &[Chunk<'_>]) -> Result<Vec<RegisterChunkMappingRequest>> {
    require(
        (1..=4096).contains(&chunks.len()),
        "invalid registration chunk count",
    )?;
    let pages = chunks
        .chunks(PAGE)
        .enumerate()
        .map(|(index, page)| RegisterChunkMappingRequest {
            blob_digest: (index == 0).then(|| id.clone()),
            chunk_digests: page.iter().map(|chunk| chunk.id.clone()).collect(),
            digest_function: if index == 0 { SHA256 } else { 0 },
            chunking_function: UNKNOWN,
            ..Default::default()
        })
        .collect();
    Ok(pages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest;

    #[test]
    fn registration_frames_hold_first_header_only_and_preserve_order() {
        let data: Vec<u8> = (0..=PAGE as u8).rev().collect();
        let parent = digest(&data);
        let chunks: Vec<_> = data
            .chunks(1)
            .map(|bytes| Chunk {
                id: digest(bytes),
                bytes,
            })
            .collect();
        let messages = register_pages(&parent, &chunks).unwrap();
        let [first, second] = &messages[..] else {
            panic!("expected two pages")
        };
        assert_eq!(first.blob_digest.as_ref(), Some(&parent));
        assert_eq!(first.digest_function, SHA256);
        assert_eq!(first.chunking_function, UNKNOWN);
        assert_eq!(
            (second.blob_digest.as_ref(), second.digest_function),
            (None, 0)
        );
        assert!(
            messages
                .iter()
                .flat_map(|page| &page.chunk_digests)
                .eq(chunks.iter().map(|chunk| &chunk.id))
        );
        assert!(register_pages(&parent, &[]).is_err());

        let mut traffic = Traffic::default();
        for message in &messages {
            traffic.sent(message);
        }
        let request_bytes: usize = messages
            .iter()
            .map(|message| message.encode_to_vec().len())
            .sum();
        assert_eq!(
            traffic.receipt()["request_grpc_record_bytes"],
            request_bytes + 10
        );
        assert_eq!(traffic.receipt()["request_payload_bytes"], 0);
    }
}
