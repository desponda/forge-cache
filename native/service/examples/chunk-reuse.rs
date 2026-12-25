//! Verify REAPI 2.13 client-side chunk reuse on an existing loopback endpoint.
#![forbid(unsafe_code)]

#[path = "chunk-reuse/batch.rs"]
mod batch;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)]
pub mod wire {
    tonic::include_proto!("api");
}

use hyper::http::uri::PathAndQuery;
use prost::{Message, bytes::Buf};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{HashMap, HashSet},
    env,
    future::Future,
    io::{self, Write},
    marker::PhantomData,
    ops::Range,
    process::ExitCode,
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{
    Request, Response, Status, Streaming,
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder},
    transport::{Channel, Endpoint},
};
use tonic_prost::{ProstCodec, ProstEncoder};
use wire::{
    build::bazel::remote::execution::v2::{
        Digest, GetCapabilitiesRequest, GetChunkMappingRequest, GetChunkMappingResponse,
        ServerCapabilities, digest_function,
    },
    google::bytestream::{ReadRequest, ReadResponse, WriteRequest, WriteResponse},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const SIZE: usize = 8 << 20;
const AT: usize = 4093;
const INSERT: &[u8] = b"independent-edit-before-the-old-suffix";
const SPARSE: [usize; 4] = [65_537, (1 << 20) + 333, (3 << 20) + 555, (6 << 20) + 777];
const USAGE: &str =
    "usage: chunk-reuse PORT [sparse-edit|inserted-prefix] [--serial|--parallel|--batch] [--wire]";
const FRAME: usize = 64 << 10;
const MAX_MESSAGE: usize = 1 << 20;
const MAX_CHUNKS: usize = 1024;
const MAX_MAPPING_BYTES: usize = 128 << 10;
const MAX_READ_MESSAGES: usize = 512;
const MAX_TRANSFER_FRAMES: usize = 4096;
const CALL: Duration = Duration::from_secs(12);
const OVERALL: Duration = Duration::from_secs(90);
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const MAPPING: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetChunkMapping";

fn require(ok: bool, reason: &'static str) -> Result<()> {
    ok.then_some(()).ok_or_else(|| reason.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    InteriorInsert,
    SparseEdit,
    InsertedPrefix,
}

impl Variant {
    fn parse(arg: Option<&str>) -> Result<Self> {
        match arg {
            None => Ok(Self::InteriorInsert),
            Some("sparse-edit") => Ok(Self::SparseEdit),
            Some("inserted-prefix") => Ok(Self::InsertedPrefix),
            _ => Err(USAGE.into()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::InteriorInsert => "interior-insert",
            Self::SparseEdit => "sparse-edit",
            Self::InsertedPrefix => "inserted-prefix",
        }
    }

    fn seed(self) -> u64 {
        // Each arm has its own deterministic corpus. The default
        // preserves the original A and B digests.
        match self {
            Self::InteriorInsert => 0x6f42_6344_e24d_9371,
            Self::SparseEdit => 0x9fd9_7264_b655_2e1d,
            Self::InsertedPrefix => 0x7284_4c75_3fda_901b,
        }
    }

    fn unchanged_suffix(self) -> usize {
        SIZE - match self {
            Self::InteriorInsert => AT,
            Self::SparseEdit => SPARSE[SPARSE.len() - 1] + 1,
            Self::InsertedPrefix => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FetchMode {
    Serial,
    Parallel,
    Batch,
}

impl FetchMode {
    fn limit(self) -> usize {
        match self {
            Self::Serial | Self::Batch => 1,
            Self::Parallel => 4,
        }
    }
}

fn options(args: impl IntoIterator<Item = String>) -> Result<(u16, Variant, FetchMode, bool)> {
    let mut args = args.into_iter();
    let port = args.next().ok_or(USAGE)?.parse::<u16>()?;
    require(port != 0, USAGE)?;
    let (mut variant, mut fetch, mut wire) = (None, None, false);
    for arg in args {
        match arg.as_str() {
            "--serial" | "--parallel" if fetch.is_none() => {
                fetch = Some(if arg == "--parallel" {
                    FetchMode::Parallel
                } else {
                    FetchMode::Serial
                });
            }
            "--batch" if fetch.is_none() => fetch = Some(FetchMode::Batch),
            "--wire" if !wire => wire = true,
            "sparse-edit" | "inserted-prefix" if variant.is_none() => {
                variant = Some(Variant::parse(Some(&arg))?);
            }
            _ => return Err(USAGE.into()),
        }
    }
    Ok((
        port,
        variant.unwrap_or(Variant::InteriorInsert),
        fetch.unwrap_or(FetchMode::Serial),
        wire || fetch == Some(FetchMode::Batch),
    ))
}

fn corpus(variant: Variant) -> (Vec<u8>, Vec<u8>) {
    let mut a = Vec::with_capacity(SIZE);
    let mut state = variant.seed();
    for _ in 0..SIZE / 8 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        a.extend(state.to_le_bytes());
    }
    let b = match variant {
        Variant::SparseEdit => {
            let mut b = a.clone();
            for offset in SPARSE {
                b[offset] ^= 0xff;
            }
            b
        }
        Variant::InteriorInsert | Variant::InsertedPrefix => {
            let offset = SIZE - variant.unchanged_suffix();
            let mut b = Vec::with_capacity(SIZE + INSERT.len());
            b.extend_from_slice(&a[..offset]);
            b.extend_from_slice(INSERT);
            b.extend_from_slice(&a[offset..]);
            b
        }
    };
    (a, b)
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: hash(bytes),
        size_bytes: bytes.len() as i64,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Chunk {
    hash: String,
    size: usize,
}

impl Chunk {
    fn parse(digest: Digest) -> Result<Self> {
        let size = usize::try_from(digest.size_bytes)?;
        require(
            (1..=SIZE + INSERT.len()).contains(&size),
            "invalid chunk size",
        )?;
        require(
            digest.hash.len() == 64
                && digest
                    .hash
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "expected a lowercase SHA-256 chunk digest",
        )?;
        Ok(Self {
            hash: digest.hash,
            size,
        })
    }
}

#[derive(Default)]
struct Mapping {
    chunks: Vec<Chunk>,
    size: usize,
    messages: usize,
    wire: usize,
    function: i32,
}

impl Mapping {
    fn push(
        &mut self,
        message: GetChunkMappingResponse,
        wire: usize,
        expected: usize,
    ) -> Result<()> {
        require(self.messages < MAX_CHUNKS, "too many mapping messages")?;
        self.messages += 1;
        self.wire += wire;
        require(self.wire <= MAX_MAPPING_BYTES, "mapping exceeds byte limit")?;
        require(
            message.chunk_digests.len() <= MAX_CHUNKS - self.chunks.len(),
            "too many mapped chunks",
        )?;
        if self.messages == 1 {
            self.function = message.chunking_function;
        }
        for digest in message.chunk_digests {
            let chunk = Chunk::parse(digest)?;
            self.size += chunk.size;
            require(self.size <= expected, "mapping exceeds object size")?;
            self.chunks.push(chunk);
        }
        Ok(())
    }

    fn check_size(&self, expected: usize) -> Result<()> {
        require(
            self.size == expected && !self.chunks.is_empty(),
            "incomplete mapping",
        )
    }

    fn receipt(&self, request_bytes: usize) -> Value {
        json!({
            "rpc_calls": 1,
            "chunks": self.chunks.len(),
            "response_messages": self.messages,
            "request_protobuf_bytes": request_bytes,
            "response_protobuf_bytes": self.wire,
            "response_grpc_record_bytes": self.wire + 5 * self.messages,
            "chunking_function": self.function,
        })
    }
}

// Record actual uncompressed protobuf frame sizes, including fields the
// generated message decoder may discard. HTTP/2 framing is outside the count.
struct SizedCodec<I, O>(PhantomData<(I, O)>);
struct SizedDecoder<O>(PhantomData<O>);

impl<I, O> Default for SizedCodec<I, O> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<I: Message + Send + 'static, O: Message + Default + Send + 'static> Codec
    for SizedCodec<I, O>
{
    type Encode = I;
    type Decode = (O, usize);
    type Encoder = ProstEncoder<I>;
    type Decoder = SizedDecoder<O>;

    fn encoder(&mut self) -> Self::Encoder {
        ProstEncoder::default()
    }

    fn decoder(&mut self) -> Self::Decoder {
        SizedDecoder(PhantomData)
    }
}

impl<O: Message + Default + Send + 'static> Decoder for SizedDecoder<O> {
    type Item = (O, usize);
    type Error = Status;

    fn decode(
        &mut self,
        buf: &mut DecodeBuf<'_>,
    ) -> std::result::Result<Option<Self::Item>, Status> {
        let size = buf.remaining();
        let message = O::decode(buf).map_err(|error| Status::data_loss(error.to_string()))?;
        Ok(Some((message, size)))
    }
}

fn request<T>(input: T) -> Request<T> {
    let mut request = Request::new(input);
    request.set_timeout(CALL);
    request
}

fn body<T>(reply: Response<Streaming<T>>) -> Result<Streaming<T>> {
    require(
        !reply.metadata().contains_key("grpc-status"),
        "gRPC reply ended before trailers",
    )?;
    Ok(reply.into_inner())
}

async fn finish<T>(stream: &mut Streaming<T>) -> Result<()> {
    let trailers = stream.trailers().await?.ok_or("missing gRPC trailers")?;
    let values = trailers.get_all("grpc-status");
    let mut statuses = values.iter();
    require(
        statuses.next().map(|status| status.as_encoded_bytes()) == Some(b"0".as_slice())
            && statuses.next().is_none(),
        "invalid terminal gRPC status",
    )
}

async fn one_response<T>(reply: Response<Streaming<T>>) -> Result<T> {
    let mut stream = body(reply)?;
    let response = stream.message().await?.ok_or("missing gRPC response")?;
    require(stream.message().await?.is_none(), "extra gRPC response")?;
    finish(&mut stream).await?;
    Ok(response)
}

async fn grpc(channel: &Channel, limit: usize) -> Result<Grpc<Channel>> {
    let mut client = Grpc::new(channel.clone()).max_decoding_message_size(limit);
    client
        .ready()
        .await
        .map_err(|error| Status::unavailable(error.to_string()))?;
    Ok(client)
}

async fn check_capabilities(channel: &Channel) -> Result<i64> {
    timeout(CALL, async {
        let reply = grpc(channel, 64 << 10)
            .await?
            .server_streaming(
                request(GetCapabilitiesRequest::default()),
                PathAndQuery::from_static(CAPABILITIES),
                ProstCodec::<_, ServerCapabilities>::default(),
            )
            .await?;
        let capabilities = one_response(reply).await?;
        let version = capabilities
            .high_api_version
            .ok_or("missing REAPI version")?;
        require(
            (version.major, version.minor) >= (2, 13)
                && version.patch >= 0
                && version.prerelease.is_empty(),
            "server must support REAPI 2.13 or newer",
        )?;
        let cache = capabilities
            .cache_capabilities
            .ok_or("missing cache capabilities")?;
        require(
            cache.split_blob_support && cache.digest_functions.contains(&SHA256),
            "server must advertise SplitBlob and SHA-256",
        )?;
        Ok(cache.max_batch_total_size_bytes)
    })
    .await?
}

async fn upload(channel: &Channel, id: &Digest, bytes: &[u8], tag: &str) -> Result<()> {
    let resource = format!(
        "uploads/chunk-reuse-{tag}/blobs/{}/{}",
        id.hash, id.size_bytes
    );
    let mut frames = Vec::with_capacity(bytes.len().div_ceil(FRAME));
    for (index, data) in bytes.chunks(FRAME).enumerate() {
        frames.push(WriteRequest {
            resource_name: if index == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: (index * FRAME) as i64,
            data: data.to_vec(),
            finish_write: (index * FRAME) + data.len() == bytes.len(),
        });
    }
    timeout(CALL, async {
        let reply = grpc(channel, 1024)
            .await?
            .streaming(
                request(tokio_stream::iter(frames)),
                PathAndQuery::from_static("/google.bytestream.ByteStream/Write"),
                ProstCodec::<_, WriteResponse>::default(),
            )
            .await?;
        require(
            one_response(reply).await?.committed_size == id.size_bytes,
            "incorrect upload acknowledgement",
        )
    })
    .await?
}

async fn map(channel: &Channel, id: &Digest) -> Result<(Mapping, usize)> {
    timeout(CALL, async {
        let message = GetChunkMappingRequest {
            blob_digest: Some(id.clone()),
            digest_function: SHA256,
            ..Default::default()
        };
        let request_bytes = message.encoded_len();
        let reply = grpc(channel, 64 << 10)
            .await?
            .server_streaming(
                request(message),
                PathAndQuery::from_static(MAPPING),
                SizedCodec::<_, GetChunkMappingResponse>::default(),
            )
            .await?;
        let mut stream = body(reply)?;
        let mut mapping = Mapping::default();
        let expected = usize::try_from(id.size_bytes)?;
        while let Some((message, wire)) = stream.message().await? {
            mapping.push(message, wire, expected)?;
        }
        finish(&mut stream).await?;
        mapping.check_size(expected)?;
        Ok((mapping, request_bytes))
    })
    .await?
}

#[derive(Default)]
struct WireCall {
    request: usize,
    response: usize,
    payloads: Vec<usize>,
}

#[derive(Default)]
struct Traffic {
    calls: usize,
    request: usize,
    response: usize,
    messages: usize,
    envelopes: Vec<(usize, String, WireCall)>,
}

impl Traffic {
    fn record<'a>(
        &mut self,
        offset: usize,
        chunks: impl IntoIterator<Item = &'a Chunk>,
        wire: WireCall,
    ) -> Result<()> {
        self.messages += wire.payloads.len();
        require(
            self.messages <= MAX_TRANSFER_FRAMES,
            "chunk transfer frame budget exceeded",
        )?;
        let mut identity = Sha256::new();
        for chunk in chunks {
            identity.update(chunk.hash.as_bytes());
            identity.update((chunk.size as u64).to_be_bytes());
        }
        self.calls += 1;
        self.request += wire.request;
        self.response += wire.response;
        self.envelopes
            .push((offset, format!("{:x}", identity.finalize()), wire));
        Ok(())
    }

    fn receipt(&self, assembly: &Assembly, elapsed: Duration) -> Value {
        // A parallel completion is recorded against its first object offset.
        // Normalize the receipt to mapping order, not scheduler order.
        let mut envelopes: Vec<_> = self.envelopes.iter().collect();
        envelopes.sort_unstable_by_key(|row| row.0);
        let envelopes: Vec<_> = envelopes
            .into_iter()
            .map(|(offset, digests, call)| {
                json!([offset, digests, call.request, call.response, call.payloads])
            })
            .collect();
        json!({
            "rpc_calls": self.calls,
            "chunks_fetched": assembly.read_calls,
            "payload_bytes": assembly.received_payload_bytes,
            "request_protobuf_bytes": self.request,
            "response_protobuf_bytes": self.response,
            "response_messages": self.messages,
            "request_grpc_record_bytes": self.request + 5 * self.calls,
            "response_grpc_record_bytes": self.response + 5 * self.messages,
            "elapsed_ns": elapsed.as_nanos() as u64,
            "envelopes": envelopes,
        })
    }
}

#[derive(Default)]
struct Download {
    bytes: Vec<u8>,
    traffic: WireCall,
}

async fn read_chunk(channel: &Channel, chunk: &Chunk) -> Result<Download> {
    timeout(CALL, async {
        let input = ReadRequest {
            resource_name: format!("blobs/{}/{}", chunk.hash, chunk.size),
            ..Default::default()
        };
        let mut traffic = WireCall {
            request: input.encoded_len(),
            ..WireCall::default()
        };
        let reply = grpc(channel, MAX_MESSAGE)
            .await?
            .server_streaming(
                request(input),
                PathAndQuery::from_static("/google.bytestream.ByteStream/Read"),
                SizedCodec::<_, ReadResponse>::default(),
            )
            .await?;
        let mut stream = body(reply)?;
        let mut bytes = Vec::with_capacity(chunk.size);
        while let Some((message, wire)) = stream.message().await? {
            traffic.response += wire;
            traffic.payloads.push(message.data.len());
            require(
                traffic.payloads.len() <= MAX_READ_MESSAGES,
                "too many chunk read messages",
            )?;
            require(
                message.data.len() <= chunk.size - bytes.len(),
                "excess chunk bytes",
            )?;
            bytes.extend_from_slice(&message.data);
        }
        finish(&mut stream).await?;
        Ok(Download { bytes, traffic })
    })
    .await?
}

struct Transfer {
    chunk: Chunk,
    offsets: Vec<usize>,
}

struct Assembly {
    traffic: Traffic,
    bytes: Vec<u8>,
    locations: HashMap<Chunk, Range<usize>>,
    read_calls: usize,
    requested_bytes: usize,
    received_payload_bytes: usize,
    from_a_chunks: usize,
    from_a: usize,
    repeated: usize,
}

impl Assembly {
    fn plan(mapping: &Mapping, previous: Option<&Self>) -> Result<(Self, Vec<Transfer>)> {
        require(!mapping.chunks.is_empty(), "empty assembly plan")?;
        let mut output = Self {
            traffic: Traffic::default(),
            bytes: vec![0; mapping.size],
            locations: HashMap::new(),
            read_calls: 0,
            requested_bytes: 0,
            received_payload_bytes: 0,
            from_a_chunks: 0,
            from_a: 0,
            repeated: 0,
        };
        let mut jobs: Vec<Transfer> = Vec::new();
        let mut pending: HashMap<&Chunk, usize> = HashMap::new();
        let mut offset = 0;
        for chunk in &mapping.chunks {
            require(
                chunk.size <= mapping.size - offset,
                "chunk exceeds assembly size",
            )?;
            let end = offset + chunk.size;
            if let Some((source, range)) =
                previous.and_then(|a| a.locations.get(chunk).map(|r| (a, r)))
            {
                output.bytes[offset..end].copy_from_slice(&source.bytes[range.clone()]);
                output.locations.entry(chunk.clone()).or_insert(offset..end);
                output.from_a_chunks += 1;
                output.from_a += chunk.size;
            } else if let Some(&index) = pending.get(chunk) {
                jobs[index].offsets.push(offset);
                output.repeated += chunk.size;
            } else {
                pending.insert(chunk, jobs.len());
                jobs.push(Transfer {
                    chunk: chunk.clone(),
                    offsets: vec![offset],
                });
            }
            offset = end;
        }
        require(offset == mapping.size, "incomplete assembly plan")?;
        Ok((output, jobs))
    }

    fn place(&mut self, transfer: Transfer, bytes: &[u8]) -> Result<()> {
        let Transfer { chunk, offsets } = transfer;
        require(
            bytes.len() == chunk.size && hash(bytes) == chunk.hash,
            "chunk length or digest mismatch",
        )?;
        // Assign every occurrence to its original position, independent of
        // the order in which distinct reads arrive.
        for &offset in &offsets {
            self.bytes[offset..offset + chunk.size].copy_from_slice(bytes);
        }
        let first = offsets[0];
        self.requested_bytes += chunk.size;
        self.locations.insert(chunk, first..first + bytes.len());
        self.read_calls += 1;
        self.received_payload_bytes += bytes.len();
        Ok(())
    }

    fn verify(&self, expected: &[u8], id: &Digest) -> Result<()> {
        require(
            self.requested_bytes == self.received_payload_bytes
                && self.received_payload_bytes + self.from_a + self.repeated == expected.len(),
            "assembly bytes disagree with transfer accounting",
        )?;
        require(
            digest(&self.bytes) == *id,
            "reconstructed blob digest mismatch",
        )?;
        require(
            self.bytes == expected,
            "reconstructed bytes differ from fixture",
        )
    }
}

async fn assemble_from<F, Read>(
    mapping: &Mapping,
    previous: Option<&Assembly>,
    mode: FetchMode,
    mut fetch: F,
) -> Result<Assembly>
where
    F: FnMut(&Chunk) -> Read,
    Read: Future<Output = Result<Download>> + Send + 'static,
{
    let (mut output, jobs) = Assembly::plan(mapping, previous)?;
    if mode == FetchMode::Serial {
        for job in jobs {
            let downloaded = fetch(&job.chunk).await?;
            output
                .traffic
                .record(job.offsets[0], [&job.chunk], downloaded.traffic)?;
            output.place(job, &downloaded.bytes)?;
        }
        return Ok(output);
    }
    let mut jobs = jobs.into_iter();
    let mut pending = JoinSet::new();
    let status: Result<()> = async {
        loop {
            while pending.len() < mode.limit() {
                let Some(job) = jobs.next() else { break };
                let read = fetch(&job.chunk);
                pending.spawn(async move {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>((job, read.await?))
                });
            }
            let Some(result) = pending.join_next().await else {
                return Ok(());
            };
            let (job, downloaded) = result??;
            output
                .traffic
                .record(job.offsets[0], [&job.chunk], downloaded.traffic)?;
            output.place(job, &downloaded.bytes)?;
        }
    }
    .await;
    if status.is_err() {
        // Reap outstanding reads before the caller can advance or report.
        pending.shutdown().await;
    }
    status?;
    Ok(output)
}

async fn assemble(
    channel: &Channel,
    mapping: &Mapping,
    previous: Option<&Assembly>,
    mode: FetchMode,
    advertised_batch: i64,
) -> Result<Assembly> {
    if mode == FetchMode::Batch {
        return batch::assemble(channel, mapping, previous, advertised_batch).await;
    }
    assemble_from(mapping, previous, mode, |chunk| {
        let (channel, chunk) = (channel.clone(), chunk.clone());
        async move { read_chunk(&channel, &chunk).await }
    })
    .await
}

fn missing_chunks(mapping: &Mapping, previous: &Assembly) -> (usize, usize) {
    let unique: HashSet<_> = mapping
        .chunks
        .iter()
        .filter(|chunk| !previous.locations.contains_key(*chunk))
        .collect();
    (unique.len(), unique.iter().map(|chunk| chunk.size).sum())
}

fn aligned_suffix(a: &Mapping, b: &Mapping) -> usize {
    a.chunks
        .iter()
        .rev()
        .zip(b.chunks.iter().rev())
        .take_while(|(a, b)| a == b)
        .map(|(chunk, _)| chunk.size)
        .sum()
}

fn check_reuse_plan(
    a: &Mapping,
    b: &Mapping,
    cached: &Assembly,
    suffix_limit: usize,
) -> Result<(usize, usize, usize)> {
    let (missing, bytes) = missing_chunks(b, cached);
    require(
        missing > 0 && bytes < b.size,
        "expected a partial B download",
    )?;
    let aligned = aligned_suffix(a, b);
    require(
        aligned > 0 && aligned <= suffix_limit,
        "chunk maps did not realign after the edit",
    )?;
    Ok((missing, bytes, aligned))
}

async fn run(port: u16, variant: Variant, mode: FetchMode, wire: bool) -> Result<Value> {
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
        .connect_timeout(CALL)
        .connect()
        .await?;
    let advertised_batch = check_capabilities(&channel).await?;
    let (a, b) = corpus(variant);
    let (a_id, b_id) = (digest(&a), digest(&b));
    upload(&channel, &a_id, &a, "a").await?;
    let (map_a, wire_a) = map(&channel, &a_id).await?;
    let start = Instant::now();
    let cached = assemble(&channel, &map_a, None, mode, advertised_batch).await?;
    cached.verify(&a, &a_id)?;
    let elapsed_a = start.elapsed();

    upload(&channel, &b_id, &b, "b").await?;
    let (map_b, wire_b) = map(&channel, &b_id).await?;
    // Validate the map and its reusable suffix before any B chunk reads.
    // An endpoint offering only the whole B blob as one chunk cannot pass.
    let (missing, missing_bytes, aligned) =
        check_reuse_plan(&map_a, &map_b, &cached, variant.unchanged_suffix())?;
    let start = Instant::now();
    let rebuilt = assemble(&channel, &map_b, Some(&cached), mode, advertised_batch).await?;
    rebuilt.verify(&b, &b_id)?;
    let elapsed_b = start.elapsed();
    require(
        rebuilt.from_a >= aligned
            && missing > 0
            && rebuilt.read_calls == missing
            && rebuilt.received_payload_bytes == missing_bytes,
        "B chunk reads disagree with the missing digest set",
    )?;
    let mut receipt = json!({
        "schema": "forge-chunk-reuse-v1",
        "variant": variant.name(),
        "chunk_transfer_limit": mode.limit(),
        "port": port,
        "logical_a_bytes": a.len(),
        "logical_b_bytes": b.len(),
        "sha256_a": a_id.hash,
        "sha256_b": b_id.hash,
        "capabilities_calls": 1,
        "upload_calls": 2,
        "mapping_a": map_a.receipt(wire_a),
        "mapping_b": map_b.receipt(wire_b),
        "a_chunk_read_calls": cached.traffic.calls,
        "a_chunk_bytes_requested": cached.requested_bytes,
        "a_chunk_payload_bytes_received": cached.received_payload_bytes,
        "b_missing_from_a_chunk_positions": map_b.chunks.len() - rebuilt.from_a_chunks,
        "b_unique_chunk_digests_missing_from_a": missing,
        "b_unique_missing_chunk_bytes": missing_bytes,
        "b_chunk_read_calls": rebuilt.traffic.calls,
        "b_chunk_bytes_requested": rebuilt.requested_bytes,
        "b_chunk_payload_bytes_received": rebuilt.received_payload_bytes,
        "b_reused_bytes": rebuilt.from_a + rebuilt.repeated,
        "b_reused_from_a_bytes": rebuilt.from_a,
        "b_repeated_new_chunk_bytes": rebuilt.repeated,
        "aligned_suffix_bytes": aligned,
    });
    if wire {
        receipt["schema"] = json!("forge-chunk-reuse-transfer-v1");
        receipt["read_method"] = json!(if mode == FetchMode::Batch {
            "batch-read-blobs"
        } else {
            "bytestream"
        });
        receipt["batch_payload_limit"] = if mode == FetchMode::Batch {
            json!(batch::payload_limit(advertised_batch)?)
        } else {
            Value::Null
        };
        receipt["download_a"] = cached.traffic.receipt(&cached, elapsed_a);
        receipt["download_b"] = rebuilt.traffic.receipt(&rebuilt, elapsed_b);
    }
    Ok(receipt)
}

async fn cli() -> Result<()> {
    let (port, variant, mode, wire) = options(env::args().skip(1))?;
    let receipt = timeout(OVERALL, run(port, variant, mode, wire)).await??;
    writeln!(io::stdout().lock(), "{receipt}")?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match cli().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("chunk-reuse: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(bytes: &[&[u8]]) -> GetChunkMappingResponse {
        GetChunkMappingResponse {
            chunk_digests: bytes.iter().map(|bytes| digest(bytes)).collect(),
            ..Default::default()
        }
    }

    fn push(map: &mut Mapping, message: GetChunkMappingResponse, size: usize) -> Result<()> {
        let wire = message.encoded_len();
        map.push(message, wire, size)
    }

    #[test]
    fn ordered_maps_reuse_only_exact_verified_chunks() {
        let mut a = Mapping::default();
        push(&mut a, page(&[b"head"]), 8).unwrap();
        push(&mut a, page(&[]), 8).unwrap();
        push(&mut a, page(&[b"tail"]), 8).unwrap();
        a.check_size(8).unwrap();
        let (mut old, jobs) = Assembly::plan(&a, None).unwrap();
        for (job, bytes) in jobs.into_iter().zip([b"head", b"tail"]) {
            old.place(job, bytes).unwrap();
        }
        old.verify(b"headtail", &digest(b"headtail")).unwrap();

        let mut b = Mapping::default();
        push(&mut b, page(&[b"edited", b"edited", b"tail"]), 16).unwrap();
        let single = page(&[b"edited"]).encoded_len();
        let tail = page(&[b"tail"]).encoded_len();
        assert_eq!(
            b.wire,
            2 * single + tail,
            "mapping charges repeated entries"
        );
        assert_eq!(
            b.receipt(0)["response_grpc_record_bytes"],
            2 * single + tail + 5,
            "one gRPC record for all three positions",
        );
        let (mut rebuilt, mut jobs) = Assembly::plan(&b, Some(&old)).unwrap();
        assert_eq!(jobs.len(), 1);
        let job = jobs.pop().unwrap();
        assert_eq!(job.offsets, [0, 6]);
        assert!(rebuilt.place(job, b"bad!!!").is_err());
        assert_eq!(&rebuilt.bytes[..12], &[0; 12]);
        let (mut rebuilt, mut jobs) = Assembly::plan(&b, Some(&old)).unwrap();
        rebuilt.place(jobs.pop().unwrap(), b"edited").unwrap();
        rebuilt
            .verify(b"editededitedtail", &digest(b"editededitedtail"))
            .unwrap();
        assert!(
            rebuilt
                .verify(b"taileditededited", &digest(b"taileditededited"))
                .is_err()
        );
        assert_eq!(
            (
                rebuilt.read_calls,
                rebuilt.requested_bytes,
                rebuilt.from_a,
                rebuilt.repeated
            ),
            (1, 6, 4, 6)
        );
        assert_eq!(rebuilt.received_payload_bytes, 6);
        assert_eq!(b.chunks.len() - rebuilt.from_a_chunks, 2);
        assert_eq!(missing_chunks(&b, &old), (1, 6));
        assert_eq!(check_reuse_plan(&a, &b, &old, 4).unwrap(), (1, 6, 4));
        assert!(check_reuse_plan(&a, &b, &old, 3).is_err());
        let mut whole_blob = Mapping::default();
        push(&mut whole_blob, page(&[b"editededitedtail"]), 16).unwrap();
        assert!(check_reuse_plan(&a, &whole_blob, &old, 8).is_err());
        assert_eq!(aligned_suffix(&a, &b), 4);
    }

    #[test]
    fn fetch_modes_preserve_existing_invocations() {
        let parse = |args: &[&str]| options(args.iter().map(|arg| (*arg).to_owned()));
        assert_eq!(
            parse(&["19000"]).unwrap(),
            (19000, Variant::InteriorInsert, FetchMode::Serial, false)
        );
        assert_eq!(
            parse(&["19000", "sparse-edit", "--parallel"]).unwrap(),
            (19000, Variant::SparseEdit, FetchMode::Parallel, false),
        );
        assert_eq!(
            parse(&["19000", "--serial", "inserted-prefix"]).unwrap(),
            (19000, Variant::InsertedPrefix, FetchMode::Serial, false),
        );
        assert_eq!(
            parse(&["19000", "--batch"]).unwrap(),
            (19000, Variant::InteriorInsert, FetchMode::Batch, true),
        );
        assert_eq!(
            parse(&["19000", "--wire", "--parallel"]).unwrap(),
            (19000, Variant::InteriorInsert, FetchMode::Parallel, true),
        );
        assert!(parse(&["19000", "--batch", "--parallel"]).is_err());
        assert!(parse(&["19000", "--serial", "--parallel"]).is_err());
        assert!(parse(&["19000", "sparse-edit", "inserted-prefix"]).is_err());
    }

    #[tokio::test]
    async fn parallel_reads_refill_one_slot_and_place_out_of_order_without_duplicates() {
        use tokio::sync::{mpsc, oneshot};

        let data = b"abacdede";
        let mut mapping = Mapping::default();
        push(
            &mut mapping,
            page(&[b"a", b"b", b"a", b"c", b"d", b"e", b"d", b"e"]),
            data.len(),
        )
        .unwrap();
        let (started, mut events) = mpsc::channel(5);
        let (mut release, mut waits) = (HashMap::new(), HashMap::new());
        for &byte in b"abcde" {
            let (go, wait) = oneshot::channel();
            release.insert(byte, go);
            waits.insert(hash(&[byte]), (byte, wait));
        }
        let fetch = |chunk: &Chunk| {
            let (byte, wait) = waits.remove(&chunk.hash).expect("only one read per digest");
            let started = started.clone();
            async move {
                started.send(byte).await?;
                wait.await?;
                Ok(Download {
                    bytes: vec![byte],
                    ..Download::default()
                })
            }
        };
        let control = async {
            let mut batch = [0; 4];
            for byte in &mut batch {
                *byte = events.recv().await.unwrap();
            }
            batch.sort_unstable();
            assert_eq!(&batch, b"abcd");
            assert!(events.try_recv().is_err());

            // Leave a, b and c blocked. The fifth read must use d's slot.
            release.remove(&b'd').unwrap().send(()).unwrap();
            assert_eq!(events.recv().await, Some(b'e'));
            for &byte in b"ecba" {
                release.remove(&byte).unwrap().send(()).unwrap();
            }
        };
        let (rebuilt, ()) = timeout(CALL, async {
            tokio::join!(
                assemble_from(&mapping, None, FetchMode::Parallel, fetch),
                control
            )
        })
        .await
        .expect("controlled reads did not converge");
        let rebuilt = rebuilt.unwrap();
        rebuilt.verify(data, &digest(data)).unwrap();
        assert_eq!(
            (
                rebuilt.read_calls,
                rebuilt.received_payload_bytes,
                rebuilt.repeated
            ),
            (5, 5, 3)
        );
        assert!(events.try_recv().is_err());

        let mut serial_order = Vec::new();
        let mut serial_inputs: HashMap<_, _> =
            b"abcde".iter().map(|&byte| (hash(&[byte]), byte)).collect();
        let serial = assemble_from(&mapping, None, FetchMode::Serial, |chunk| {
            let byte = serial_inputs
                .remove(&chunk.hash)
                .expect("only one serial read per digest");
            serial_order.push(byte);
            async move {
                Ok(Download {
                    bytes: vec![byte],
                    ..Download::default()
                })
            }
        })
        .await
        .unwrap();
        assert_eq!(serial_order, b"abcde");
        assert_eq!(serial.bytes, rebuilt.bytes);
        assert_eq!(serial.requested_bytes, rebuilt.requested_bytes);
        assert_eq!(serial.read_calls, rebuilt.read_calls);
    }

    #[tokio::test]
    async fn failed_or_short_read_reaps_blocked_siblings_without_starting_more_work() {
        use tokio::sync::{mpsc, oneshot};

        for incomplete in [false, true] {
            let mut mapping = Mapping::default();
            push(&mut mapping, page(&[b"aa", b"bb", b"cc", b"dd", b"ee"]), 10).unwrap();
            let (started, mut events) = mpsc::channel(5);
            let (mut release, mut waits) = (HashMap::new(), HashMap::new());
            for &byte in b"abcde" {
                let (go, wait) = oneshot::channel::<()>();
                release.insert(byte, go);
                waits.insert(hash(&[byte; 2]), (byte, wait));
            }
            let fetch = |chunk: &Chunk| {
                let (byte, wait) = waits.remove(&chunk.hash).expect("only one read per digest");
                let started = started.clone();
                async move {
                    started.send(byte).await?;
                    wait.await?;
                    if incomplete {
                        Ok(Download {
                            bytes: vec![byte],
                            ..Download::default()
                        })
                    } else {
                        Err("simulated owner read refusal".into())
                    }
                }
            };
            let control = async {
                let mut batch = [0; 4];
                for byte in &mut batch {
                    *byte = events.recv().await.unwrap();
                }
                batch.sort_unstable();
                assert_eq!(&batch, b"abcd");
                release.remove(&b'b').unwrap().send(()).unwrap();
            };
            let (result, ()) = timeout(CALL, async {
                tokio::join!(
                    assemble_from(&mapping, None, FetchMode::Parallel, fetch),
                    control
                )
            })
            .await
            .expect("failed read did not cancel its siblings");
            let error = result.err().expect("failed assembly returned bytes");
            assert_eq!(
                error.to_string(),
                if incomplete {
                    "chunk length or digest mismatch"
                } else {
                    "simulated owner read refusal"
                },
            );
            assert!(b"acd".iter().all(|byte| release[byte].is_closed()));
            assert!(
                events.try_recv().is_err(),
                "started a fifth read after failure"
            );
        }
    }

    #[test]
    fn rejects_bad_manifest_totals_digests_and_limits() {
        let mut map = Mapping::default();
        push(&mut map, page(&[b"x"]), 2).unwrap();
        assert!(map.check_size(2).is_err());
        assert!(push(&mut map, page(&[b"yz"]), 2).is_err());

        for bad in [
            Digest {
                hash: "a".repeat(64),
                size_bytes: -1,
            },
            Digest {
                hash: "a".repeat(64),
                size_bytes: 0,
            },
            Digest {
                hash: "A".repeat(64),
                size_bytes: 1,
            },
        ] {
            assert!(Chunk::parse(bad).is_err());
        }
        let excess = vec![b"x".as_slice(); MAX_CHUNKS + 1];
        assert!(push(&mut Mapping::default(), page(&excess), SIZE).is_err());
        assert!(
            Mapping::default()
                .push(page(&[]), MAX_MAPPING_BYTES + 1, SIZE)
                .is_err()
        );
        let mut flooded = Mapping {
            messages: MAX_CHUNKS,
            ..Mapping::default()
        };
        assert!(push(&mut flooded, page(&[]), SIZE).is_err());
    }

    #[test]
    fn edit_preserves_exact_suffix() {
        assert_eq!(Variant::parse(None).unwrap(), Variant::InteriorInsert);
        let (a, b) = corpus(Variant::InteriorInsert);
        assert_eq!(a.len(), SIZE);
        assert_eq!(b.len(), SIZE + INSERT.len());
        assert_eq!(&a[..AT], &b[..AT]);
        assert_eq!(&b[AT..AT + INSERT.len()], INSERT);
        assert_eq!(&a[AT..], &b[AT + INSERT.len()..]);

        // Independently calculated from the fixture and CDC v1 boundaries.
        // The live driver accepts other valid content-defined chunkings.
        let a: Vec<_> = forge_storage::split(&a).map(|part| part.len()).collect();
        let b: Vec<_> = forge_storage::split(&b).map(|part| part.len()).collect();
        assert_eq!((a.len(), b.len()), (103, 103));
        assert_eq!((a[0], b[0]), (69_665, 69_703));
        assert_eq!(a[1..], b[1..]);
        assert_eq!(a[1..].iter().sum::<usize>(), 8_318_943);
    }

    #[test]
    fn variants_keep_distinct_corpora_and_realign_after_exact_edits() {
        let sparse = Variant::parse(Some("sparse-edit")).unwrap();
        let prefix = Variant::parse(Some("inserted-prefix")).unwrap();
        assert!(Variant::parse(Some("mixed")).is_err());

        for (variant, chunks, missing, downloaded, suffix) in [
            (sparse, 99, 4, 333_444, 2_055_120),
            (prefix, 102, 1, 112_337, 8_276_309),
        ] {
            let (a, b) = corpus(variant);
            assert_eq!(a.len(), SIZE);
            if variant == sparse {
                assert_eq!(b.len(), SIZE);
                assert!(
                    a.iter()
                        .zip(&b)
                        .enumerate()
                        .filter_map(|(offset, (a, b))| (a != b).then_some(offset))
                        .eq(SPARSE)
                );
            } else {
                assert_eq!(&b[..INSERT.len()], INSERT);
                assert_eq!(&b[INSERT.len()..], a);
            }

            let to_map = |data: &[u8]| Mapping {
                chunks: forge_storage::split(data)
                    .map(|part| Chunk::parse(digest(part)).unwrap())
                    .collect(),
                size: data.len(),
                ..Mapping::default()
            };
            let old = to_map(&a);
            let new = to_map(&b);
            assert_eq!((old.chunks.len(), new.chunks.len()), (chunks, chunks));
            let available: HashSet<_> = old.chunks.iter().collect();
            let unavailable: HashSet<_> = new
                .chunks
                .iter()
                .filter(|chunk| !available.contains(*chunk))
                .collect();
            assert_eq!(unavailable.len(), missing);
            assert_eq!(
                unavailable.iter().map(|chunk| chunk.size).sum::<usize>(),
                downloaded
            );
            assert_eq!(aligned_suffix(&old, &new), suffix);
        }
        assert_ne!(sparse.seed(), prefix.seed());
        assert_ne!(sparse.seed(), Variant::InteriorInsert.seed());
        assert_ne!(prefix.seed(), Variant::InteriorInsert.seed());
    }
}
