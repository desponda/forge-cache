//! Bounded witness for a single Bazel payload. This follows the gRPC framing
//! and early-read checks in quorum_pool/deferred.rs. Watch only the named blob.
use super::*;
use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::body::Frame;
use prost::Message;
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    body::Body,
    codegen::http,
    transport::{Endpoint, Server},
};
use tower::{ServiceExt as _, service_fn};
use wire::google::bytestream::{ReadRequest, ReadResponse};

const ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const STREAM: &str = "/google.bytestream.ByteStream/Read";
const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const LIMIT: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Download {
    Exact,
    Missing,
}

#[derive(Default, Debug)]
struct Witness {
    returned: bool,
    released: bool,
    early: bool,
    requests: usize,
    download: Option<Download>,
}

pub(super) struct Relay {
    pub(super) address: SocketAddr,
    state: Arc<Mutex<Witness>>,
    task: JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn messages<M: Message + Default>(mut bytes: &[u8]) -> Option<Vec<M>> {
    let mut result = Vec::new();
    while !bytes.is_empty() {
        if result.len() == 32 {
            return None;
        }
        let (header, tail) = bytes.split_first_chunk::<5>()?;
        let [compressed, length @ ..] = *header;
        if compressed != 0 {
            return None;
        }
        let size = u32::from_be_bytes(length) as usize;
        result.push(M::decode(tail.get(..size)?).ok()?);
        bytes = &tail[size..];
    }
    Some(result)
}

fn message<M: Message + Default>(bytes: &[u8]) -> Option<M> {
    let mut result = messages(bytes)?;
    if result.len() != 1 {
        return None;
    }
    result.pop()
}

fn status(headers: &http::HeaderMap, trailers: Option<&http::HeaderMap>) -> Option<Code> {
    let initial = headers.get_all("grpc-status");
    let final_status = trailers.map(|headers| headers.get_all("grpc-status"));
    let mut values = initial
        .iter()
        .chain(final_status.iter().flat_map(|values| values.iter()));
    let code = values.next()?.to_str().ok()?.parse::<i32>().ok()?;
    values.next().is_none().then(|| Code::from_i32(code))
}

fn download(path: &str, code: Code, body: &[u8], expected: &api::Digest) -> Option<Download> {
    match code {
        Code::NotFound if body.is_empty() => return Some(Download::Missing),
        Code::Ok => {}
        _ => return None,
    }
    let bytes = if path == STREAM {
        let frames = messages::<ReadResponse>(body)?;
        frames
            .into_iter()
            .flat_map(|frame| frame.data)
            .collect::<Vec<_>>()
    } else {
        let reply = message::<api::BatchReadBlobsResponse>(body)?;
        let mut matched = reply
            .responses
            .into_iter()
            .filter(|response| response.digest.as_ref() == Some(expected));
        let response = matched.next()?;
        if matched.next().is_some() || response.compressor != 0 {
            return None;
        }
        match Code::from_i32(response.status.map_or(0, |status| status.code)) {
            Code::NotFound if response.data.is_empty() => return Some(Download::Missing),
            Code::Ok => response.data.to_vec(),
            _ => return None,
        }
    };
    (digest(&bytes) == *expected).then_some(Download::Exact)
}

async fn forward(
    mut request: http::Request<Body>,
    upstream: tonic::transport::Channel,
    fresh: Endpoint,
    expected: &api::Digest,
    state: Arc<Mutex<Witness>>,
) -> Option<http::Response<Body>> {
    let path = request.uri().path().to_owned();
    let mut target = false;
    if matches!(path.as_str(), STREAM | BATCH) {
        let released_at_start = state.lock().unwrap().released;
        let body = Limited::new(std::mem::replace(request.body_mut(), Body::empty()), LIMIT)
            .collect()
            .await
            .ok()?;
        if body.trailers().is_some() {
            return None;
        }
        let bytes = body.to_bytes();
        let mut whole = true;
        target = if path == STREAM {
            let read = message::<ReadRequest>(&bytes)?;
            whole = read.read_offset == 0
                && (read.read_limit == 0 || read.read_limit >= expected.size_bytes);
            read.resource_name == format!("blobs/{}/{}", expected.hash, expected.size_bytes)
        } else {
            message::<api::BatchReadBlobsRequest>(&bytes)?
                .digests
                .contains(expected)
        };
        if target {
            let mut seen = state.lock().unwrap();
            seen.requests += 1;
            seen.early |= !released_at_start;
            if !whole {
                return None;
            }
        }
        *request.body_mut() = Body::new(Full::new(bytes));
    }

    // Prove that the hold is edge-local across connections. No new connection
    // is attempted to the removed CAS owner by the relay.
    let upstream = if target {
        fresh.connect().await.ok()?
    } else {
        upstream
    };
    let reply = upstream.oneshot(request).await.ok()?;
    if !target && path != ACTION {
        return Some(reply);
    }
    let (parts, body) = reply.into_parts();
    if parts.status != http::StatusCode::OK {
        return None;
    }
    let body = Limited::new(body, LIMIT).collect().await.ok()?;
    let trailers = body.trailers().cloned();
    let bytes = body.to_bytes();
    let code = status(&parts.headers, trailers.as_ref())?;
    if target {
        state.lock().unwrap().download = download(&path, code, &bytes, expected);
    }
    let hit = path == ACTION && code == Code::Ok && trailers.is_some() && {
        let result = message::<api::ActionResult>(&bytes)?;
        matches!(result.output_files.as_slice(), [file]
            if result.exit_code == 0
                && result.output_directories.is_empty()
                && file.path.rsplit('/').next() == Some("payload.bin")
                && file.digest.as_ref() == Some(expected)
                && file.contents.is_empty())
    };
    // A trailers-only RPC ends on its initial HEADERS. Synthesizing even
    // an empty DATA frame turns a normal cache miss into a transport error.
    if trailers.is_none() {
        return bytes
            .is_empty()
            .then(|| http::Response::from_parts(parts, Body::empty()));
    }
    let body = tokio_stream::iter(
        std::iter::once(Ok::<_, Infallible>(Frame::data(bytes))).chain(trailers.into_iter().map(
            move |headers| {
                // Signal when the terminal frame is emitted to Bazel, not
                // just when the upstream action hit reached the relay.
                if hit {
                    state.lock().unwrap().returned = true;
                }
                Ok(Frame::trailers(headers))
            },
        )),
    );
    Some(http::Response::from_parts(
        parts,
        Body::new(StreamBody::new(body)),
    ))
}

impl Relay {
    pub(super) async fn start(upstream: SocketAddr, expected: api::Digest) -> Result<Self> {
        let endpoint = Endpoint::from_shared(format!("http://{upstream}"))?.connect_timeout(RPC);
        let channel = endpoint.connect().await?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let state = Arc::new(Mutex::new(Witness::default()));
        let (witness, expected) = (state.clone(), Arc::new(expected));
        let service = service_fn(move |request| {
            let (channel, endpoint, expected, witness) = (
                channel.clone(),
                endpoint.clone(),
                expected.clone(),
                witness.clone(),
            );
            async move {
                let reply = timeout(RPC, forward(request, channel, endpoint, &expected, witness))
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| {
                        Status::internal("disposable deferred relay failed").into_http()
                    });
                Ok::<_, Infallible>(reply)
            }
        });
        let task = tokio::spawn(async move {
            Server::builder()
                .concurrency_limit_per_connection(8)
                .serve_with_incoming(service, TcpListenerStream::new(listener))
                .await
                .expect("deferred relay listener");
        });
        Ok(Self {
            address,
            state,
            task,
        })
    }

    pub(super) async fn await_hit(&self, gate: &Path) -> Result<()> {
        timeout(Duration::from_secs(50), async {
            loop {
                {
                    let seen = self.state.lock().unwrap();
                    if seen.early || self.task.is_finished() {
                        return Err(format!("deferred witness failed before cut: {seen:?}").into());
                    }
                    if seen.returned && gate.is_file() {
                        return Ok(());
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?
    }

    pub(super) fn release(&self) -> Result<()> {
        let mut seen = self.state.lock().unwrap();
        if !seen.returned || seen.early || seen.requests != 0 {
            return Err(format!("download started before CAS loss: {seen:?}").into());
        }
        seen.released = true;
        Ok(())
    }

    pub(super) fn outcome(&self) -> Result<Download> {
        let seen = self.state.lock().unwrap();
        if !seen.released || seen.early || seen.requests != 1 {
            return Err(format!("invalid deferred read ordering or retry: {seen:?}").into());
        }
        seen.download
            .ok_or_else(|| "missing or invalid deferred download reply".into())
    }
}
