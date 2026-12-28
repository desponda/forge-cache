//! Trusted loopback transport for single-upstream frontends and cluster routers.
mod batch;
pub(super) mod cluster;
mod completion;
mod metrics_http;
mod owner;
mod owner_address;
mod ram;
mod ram_metrics;
mod stream;
mod upload_bodies;

pub(crate) mod spool_lease;

#[cfg(target_os = "linux")]
pub(super) fn validate_ram_setting(name: &str, value: &std::ffi::OsStr) -> std::io::Result<()> {
    ram::validate_setting(name, value)
}

use crate::api::{
    self, action_cache_client::ActionCacheClient, action_cache_server::ActionCache,
    capabilities_client::CapabilitiesClient, capabilities_server::Capabilities,
    content_addressable_storage_client::ContentAddressableStorageClient,
    content_addressable_storage_server::ContentAddressableStorage,
};
use forge_service::store::OBJECT_LIMIT;
use std::{error::Error, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tonic::{Code, Request, Response, Status, transport::Channel};
use upload_bodies::UploadBodies;

#[derive(Clone)]
struct Frontend {
    upstream_timeout: Duration,
    replica: Option<hyper::header::HeaderValue>,
    owner: Arc<owner::Owner>,
    unary: Arc<Semaphore>,
    pending: Option<Arc<batch::Pending>>,
    ram: Option<Arc<ram::Cache>>,
    transfers: Arc<Semaphore>,
    transfer_waiters: Arc<Semaphore>,
    upload_bodies: Arc<UploadBodies>,
    read_bodies: Arc<Semaphore>,
}

pub(super) async fn run(owner: u16, port: u16) -> Result<(), Box<dyn Error>> {
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    if owner == 0 || owner == port {
        return Err("expected a nonzero owner port distinct from the frontend".into());
    }
    for name in [
        "FORGE_INVENTORY_PORT",
        "FORGE_PREFILL_SOURCE",
        "FORGE_REUSE_GAPS",
        "FORGE_TRACK_OWNERS",
        "FORGE_RETENTION",
        "FORGE_MAX_BYTES",
        "FORGE_MAX_PARTS",
        "FORGE_MAX_OBJECTS",
        "FORGE_MIN_FREE_BYTES",
        "FORGE_REQUIRE_EXISTING_STORE",
        "FORGE_LARGE_BLOBS",
        "FORGE_CHUNK_MAPPING",
        "FORGE_LARGE_INVENTORY",
    ] {
        if std::env::var_os(name).is_some() {
            return Err(format!("{name} applies only to storage").into());
        }
    }
    if crate::local_verification()? {
        return Err("local verification requires an owner or cluster authority".into());
    }
    let metrics_port = ram_metrics::port()?;
    let ram = ram::Cache::from_env(metrics_port.is_some())?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    if address.port() == owner {
        return Err("frontend cannot route to itself".into());
    }
    let endpoint = Channel::from_shared(format!("http://127.0.0.1:{owner}"))?
        .buffer_size(8)
        .connect_timeout(Duration::from_secs(2));
    let share = match crate::limit("FORGE_SHARE_READS", 0)? {
        0 => false,
        1 => true,
        _ => return Err("FORGE_SHARE_READS must be 0 or 1".into()),
    };
    let mut frontend = Frontend::new(owner::Owner::new(endpoint, owner), share);
    frontend.ram = ram.clone();
    if shutdown.requested().await {
        return Ok(());
    }
    let service = crate::serve(shutdown, listener, frontend, Default::default(), None);
    if let Some(port) = metrics_port {
        if port == owner {
            return Err("frontend metrics cannot bind the owner port".into());
        }
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
        let metrics = listener.local_addr()?;
        if metrics.port() == owner {
            return Err("frontend metrics cannot bind the owner port".into());
        }
        println!("{address} metrics={metrics}");
        tokio::select! {
            result = service => result,
            result = metrics_http::serve(listener, move |out| ram_metrics::render(ram.as_deref(), out)) => {
                result.map_err(Into::into)
            }
        }
    } else {
        println!("{address}");
        service.await
    }
}

impl Frontend {
    fn new(owner: Arc<owner::Owner>, share: bool) -> Self {
        Self {
            upstream_timeout: OWNER_TIMEOUT,
            replica: None,
            owner,
            unary: Arc::new(Semaphore::new(4)),
            pending: share.then(Arc::default),
            ram: None,
            transfers: Arc::new(Semaphore::new(4)),
            transfer_waiters: Arc::new(Semaphore::new(16)),
            upload_bodies: Arc::new(UploadBodies::new(4)),
            read_bodies: Arc::new(Semaphore::new(8)),
        }
    }

    fn unary_channel(&self) -> Result<RequestChannel, Status> {
        self.request_channel(&self.unary, "owner unary queue full")
    }

    fn request_channel(
        &self,
        pool: &Arc<Semaphore>,
        busy: &'static str,
    ) -> Result<RequestChannel, Status> {
        let permit = pool
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted(busy))?;
        self.dispatch(permit)
    }

    fn upload_slot(&self) -> Result<OwnedSemaphorePermit, Status> {
        self.upload_bodies
            .try_acquire()
            .ok_or_else(|| Status::resource_exhausted("owner upload queue full"))
    }

    fn dispatch(&self, permit: OwnedSemaphorePermit) -> Result<RequestChannel, Status> {
        let permit = Arc::new(permit);
        Ok(RequestChannel {
            replica: self.replica.clone(),
            channel: self.owner.channel(&permit)?,
            owner: self.owner.clone(),
            permit,
        })
    }

    async fn action_channel(&self) -> Result<RequestChannel, Status> {
        // Only an edge forwards actions to a pinned authority. Up to eight
        // admitted unary calls may converge on the four shared outbound slots.
        // Queue within the existing admission budget, never beyond it.
        if self.replica.is_none() {
            return self.unary_channel();
        }
        let permit = tokio::time::timeout(
            Duration::from_millis(100),
            self.unary.clone().acquire_owned(),
        )
        .await
        .map_err(|_| Status::resource_exhausted("action channel busy"))?
        .map_err(|_| Status::unavailable("action channel closed"))?;
        self.dispatch(permit)
    }

    fn cas(&self) -> Result<ContentAddressableStorageClient<RequestChannel>, Status> {
        Ok(self.unary_channel()?.into_cas())
    }
}

// An early owner response can leave the HTTP/2 sender alive. Share one
// permit between the generated client and all outstanding request bytes.
struct RequestChannel {
    replica: Option<hyper::header::HeaderValue>,
    channel: Channel,
    owner: Arc<owner::Owner>,
    permit: Arc<OwnedSemaphorePermit>,
}

impl RequestChannel {
    fn into_cas(self) -> ContentAddressableStorageClient<Self> {
        ContentAddressableStorageClient::new(self).max_decoding_message_size(8 << 20)
    }
}

type HttpRequest = hyper::Request<tonic::body::Body>;

impl tower::Service<HttpRequest> for RequestChannel {
    type Response = <Channel as tower::Service<HttpRequest>>::Response;
    type Error = tonic::transport::Error;
    type Future = owner::ResponseFuture;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        if self.owner.is_retiring() {
            return std::task::Poll::Ready(Ok(()));
        }
        self.channel.poll_ready(cx)
    }

    fn call(&mut self, mut request: HttpRequest) -> Self::Future {
        if let Some(id) = &self.replica {
            request
                .headers_mut()
                .insert(crate::incoming::REPLICA, id.clone());
        }
        self.owner
            .call(&mut self.channel, request, self.permit.clone())
    }
}

const OWNER_TIMEOUT: Duration = Duration::from_secs(25);

// The server enforces the caller's deadline. Avoid copying caller metadata
// into a fresh owner request or exposing owner transport headers.
impl Frontend {
    async fn forward<T>(
        &self,
        call: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<Response<T>, Status> {
        forward_until(call, tokio::time::Instant::now() + self.upstream_timeout).await
    }
}

// Only a concrete socket refusal or reset on an owner RPC can justify
// abandoning a prepared catalog placement. Never infer provenance from a
// peer's status code, message, timeout or an admission error.
#[derive(Debug)]
struct OwnerDisconnected;

impl std::fmt::Display for OwnerDisconnected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("owner connection lost")
    }
}

impl Error for OwnerDisconnected {}

fn disconnected(error: &Status) -> bool {
    error.code() == Code::Unavailable
        && error
            .source()
            .is_some_and(|cause| cause.is::<OwnerDisconnected>())
}

fn owner_unavailable(error: &Status) -> Status {
    use std::io::{Error as IoError, ErrorKind};

    let mut status = Status::unavailable("owner unavailable");
    let mut cause = error.source();
    while let Some(source) = cause {
        if let Some(io) = source.downcast_ref::<IoError>()
            && matches!(
                io.kind(),
                ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset
            )
        {
            // Keep the classification in-process only, without forwarding
            // the transport's details or relying on wire metadata.
            status.set_source(Arc::new(OwnerDisconnected));
            break;
        }
        cause = source.source();
    }
    status
}

async fn forward_until<T>(
    call: impl Future<Output = Result<Response<T>, Status>>,
    deadline: tokio::time::Instant,
) -> Result<Response<T>, Status> {
    match tokio::time::timeout_at(deadline, call).await {
        Err(_) => Err(Status::deadline_exceeded("owner timed out")),
        Ok(reply) => owner_response(reply),
    }
}

fn owner_response<T>(reply: Result<Response<T>, Status>) -> Result<Response<T>, Status> {
    match reply {
        Err(e)
            if e.source().is_some()
                && matches!(
                    e.code(),
                    Code::Unknown | Code::Cancelled | Code::Unavailable
                ) =>
        {
            Err(owner_unavailable(&e))
        }
        Err(e) => Err(e),
        Ok(response) => Ok(Response::new(response.into_inner())),
    }
}

#[tonic::async_trait]
impl Capabilities for Frontend {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        let mut reply = self
            .forward(
                CapabilitiesClient::new(self.unary_channel()?)
                    .max_decoding_message_size(4096)
                    .get_capabilities(request.into_inner()),
            )
            .await?;
        limit_frontend_capabilities(reply.get_mut());
        Ok(reply)
    }
}

fn limit_frontend_capabilities(reply: &mut api::ServerCapabilities) {
    if let Some(cache) = &mut reply.cache_capabilities {
        // Upstream may offer digest streaming. The forwarding surface
        // only implements the ordinary CAS RPCs and ByteStream.
        cache.split_blob_support = false;
        cache.splice_blob_support = false;
        let size = &mut cache.max_cas_blob_size_bytes;
        // Frontend uploads still use the standard in-memory bound. A zero
        // owner value means unlimited uploads in REAPI.
        if *size == 0 || *size > OBJECT_LIMIT as i64 {
            *size = OBJECT_LIMIT as i64;
        }
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Frontend {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        self.forward(self.cas()?.find_missing_blobs(request.into_inner()))
            .await
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        self.read_batch(request.into_inner()).await
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        self.forward(self.cas()?.batch_update_blobs(request.into_inner()))
            .await
    }
}

#[tonic::async_trait]
impl ActionCache for Frontend {
    async fn get_action_result(
        &self,
        request: Request<api::GetActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        self.forward(
            ActionCacheClient::new(self.action_channel().await?)
                .get_action_result(request.into_inner()),
        )
        .await
    }

    async fn update_action_result(
        &self,
        request: Request<api::UpdateActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        self.forward(
            ActionCacheClient::new(self.action_channel().await?)
                .update_action_result(request.into_inner()),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_capability_keeps_stricter_owner_limits() {
        const LIMIT: i64 = 16 << 20;
        for (owner, proxy) in [
            (0, LIMIT),
            (1 << 20, 1 << 20),
            (LIMIT, LIMIT),
            (128 << 20, LIMIT),
        ] {
            let mut reply = api::ServerCapabilities {
                cache_capabilities: Some(api::CacheCapabilities {
                    max_cas_blob_size_bytes: owner,
                    max_batch_total_size_bytes: 3 << 20,
                    ..Default::default()
                }),
                ..Default::default()
            };
            limit_frontend_capabilities(&mut reply);
            let cache = reply.cache_capabilities.unwrap();
            assert_eq!(cache.max_cas_blob_size_bytes, proxy);
            assert_eq!(cache.max_batch_total_size_bytes, 3 << 20);
        }
        let mut reply = api::ServerCapabilities::default();
        limit_frontend_capabilities(&mut reply);
        assert!(reply.cache_capabilities.is_none());
    }
}
