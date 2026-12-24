//! Trusted loopback transport to one Forge owner. No local storage or write retries.
mod batch;
mod stream;

use crate::api::{
    self, action_cache_client::ActionCacheClient, action_cache_server::ActionCache,
    capabilities_client::CapabilitiesClient, capabilities_server::Capabilities,
    content_addressable_storage_client::ContentAddressableStorageClient,
    content_addressable_storage_server::ContentAddressableStorage,
};
use std::{error::Error, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tonic::{Code, Request, Response, Status, transport::Channel};

#[derive(Clone)]
struct Frontend {
    channel: Channel,
    unary: Arc<Semaphore>,
    pending: Option<Arc<batch::Pending>>,
    transfers: Arc<Semaphore>,
    transfer_waiters: Arc<Semaphore>,
    upload_bodies: Arc<Semaphore>,
}

pub(super) async fn run(owner: u16, port: u16) -> Result<(), Box<dyn Error>> {
    if owner == 0 || owner == port {
        return Err("expected a nonzero owner port distinct from the frontend".into());
    }
    for name in [
        "FORGE_INVENTORY_PORT",
        "FORGE_TRACK_OWNERS",
        "FORGE_MAX_BYTES",
        "FORGE_MAX_PARTS",
        "FORGE_MAX_OBJECTS",
    ] {
        if std::env::var_os(name).is_some() {
            return Err(format!("{name} applies only to storage").into());
        }
    }
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    if address.port() == owner {
        return Err("frontend cannot route to itself".into());
    }
    let channel = Channel::from_shared(format!("http://127.0.0.1:{owner}"))?
        .buffer_size(8)
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy();
    let share = match crate::limit("FORGE_SHARE_READS", 0)? {
        0 => false,
        1 => true,
        _ => return Err("FORGE_SHARE_READS must be 0 or 1".into()),
    };
    let frontend = Frontend::new(channel, share);
    println!("{address}");
    crate::serve(listener, frontend).await?;
    Ok(())
}

impl Frontend {
    fn new(channel: Channel, share: bool) -> Self {
        Self {
            channel,
            unary: Arc::new(Semaphore::new(4)),
            pending: share.then(Arc::default),
            transfers: Arc::new(Semaphore::new(4)),
            transfer_waiters: Arc::new(Semaphore::new(16)),
            upload_bodies: Arc::new(Semaphore::new(4)),
        }
    }

    fn unary_permit(&self) -> Result<OwnedSemaphorePermit, Status> {
        self.unary
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("frontend busy"))
    }

    fn cas(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.channel.clone())
            .max_decoding_message_size(8 << 20)
    }
}

const OWNER_TIMEOUT: Duration = Duration::from_secs(25);

// The server enforces the caller's deadline. Avoid copying caller metadata
// into a fresh owner request or exposing owner transport headers.
async fn forward<T>(
    call: impl Future<Output = Result<Response<T>, Status>>,
) -> Result<Response<T>, Status> {
    forward_until(call, tokio::time::Instant::now() + OWNER_TIMEOUT).await
}

async fn forward_until<T>(
    call: impl Future<Output = Result<Response<T>, Status>>,
    deadline: tokio::time::Instant,
) -> Result<Response<T>, Status> {
    match tokio::time::timeout_at(deadline, call).await {
        Err(_) => Err(Status::deadline_exceeded("owner timed out")),
        Ok(Err(e))
            if e.source().is_some()
                && matches!(
                    e.code(),
                    Code::Unknown | Code::Cancelled | Code::Unavailable
                ) =>
        {
            Err(Status::unavailable("owner unavailable"))
        }
        Ok(Err(e)) => Err(e),
        Ok(Ok(response)) => Ok(Response::new(response.into_inner())),
    }
}

#[tonic::async_trait]
impl Capabilities for Frontend {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        let _permit = self.unary_permit()?;
        forward(
            CapabilitiesClient::new(self.channel.clone())
                .max_decoding_message_size(4096)
                .get_capabilities(request.into_inner()),
        )
        .await
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Frontend {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        let _permit = self.unary_permit()?;
        forward(self.cas().find_missing_blobs(request.into_inner())).await
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let _permit = self.unary_permit()?;
        self.read_batch(request.into_inner()).await
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let _permit = self.unary_permit()?;
        forward(self.cas().batch_update_blobs(request.into_inner())).await
    }
}

#[tonic::async_trait]
impl ActionCache for Frontend {
    async fn get_action_result(
        &self,
        request: Request<api::GetActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        let _permit = self.unary_permit()?;
        forward(
            ActionCacheClient::new(self.channel.clone()).get_action_result(request.into_inner()),
        )
        .await
    }

    async fn update_action_result(
        &self,
        request: Request<api::UpdateActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        let _permit = self.unary_permit()?;
        forward(
            ActionCacheClient::new(self.channel.clone()).update_action_result(request.into_inner()),
        )
        .await
    }
}
