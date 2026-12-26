//! Snapshot the routing table once per RPC. The watch borrow never crosses
//! an await. Requests finishing on an older table retain their own Arc.
use super::{
    super::{Capabilities, Cluster, api},
    follow::{Access, Follower},
};
use crate::{
    ContentAddressableStorage,
    api::action_cache_server::ActionCache,
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse, byte_stream_server::ByteStream,
    },
};
use std::sync::Arc;
use tokio::sync::watch;
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};

#[derive(Clone)]
pub(in crate::frontend::cluster) struct Route {
    pub(in crate::frontend::cluster) cluster: Cluster,
    pub(in crate::frontend::cluster) generation: u64,
    pub(in crate::frontend::cluster) fingerprint: String,
    pub(in crate::frontend::cluster) action_pin: String,
    pub(in crate::frontend::cluster) follower_pin: Option<String>,
    pub(in crate::frontend::cluster) follower: Option<Arc<Follower>>,
}

#[derive(Clone)]
pub(in crate::frontend::cluster) struct Router(watch::Sender<Arc<Route>>);

tokio::task_local! {
    static MUTATION_ROUTE: Arc<Route>;
}

impl Router {
    pub(in crate::frontend::cluster) fn new(route: Route) -> Self {
        Self(watch::channel(Arc::new(route)).0)
    }

    pub(in crate::frontend::cluster) fn snapshot(&self) -> Arc<Route> {
        self.0.borrow().clone()
    }

    // A canceled RPC can leave a blocking action or debt commit queued. Keep
    // its original route pinned until the blocking job exits so the preceding
    // masked route drains before replacement inventory and closure scans.
    pub(in crate::frontend::cluster) fn mutation_snapshot() -> Option<Arc<Route>> {
        MUTATION_ROUTE.try_with(Arc::clone).ok()
    }

    // An old worker must never pin a routing snapshot through drain. Cancellation
    // can leave a blocking transaction in flight, so retirement also checks the
    // committed generation under the store lock.
    pub(in crate::frontend::cluster) async fn recover(&self) {
        let mut revision = self.0.subscribe();
        loop {
            let (cluster, generation) = {
                let route = revision.borrow_and_update();
                (route.cluster.clone(), route.generation)
            };
            if cluster
                .shards
                .iter()
                .flatten()
                .any(|peer| peer.owner.is_masked())
            {
                if revision.changed().await.is_err() {
                    return;
                }
                continue;
            }
            tokio::select! {
                _ = cluster.recover(generation) => return,
                changed = revision.changed() => if changed.is_err() { return; }
            }
        }
    }

    pub(super) fn swap(&self, route: Arc<Route>) -> Arc<Route> {
        self.0.send_replace(route)
    }
}

#[tonic::async_trait]
impl Capabilities for Router {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        self.snapshot().cluster.get_capabilities(request).await
    }
}

#[tonic::async_trait]
impl ActionCache for Router {
    async fn get_action_result(
        &self,
        request: Request<api::GetActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        match self.access(false).await? {
            Access::Direct(route, _lease) => route.cluster.get_action_result(request).await,
            Access::Delegate(authority) => authority.get_action_result(request).await,
        }
    }
    async fn update_action_result(
        &self,
        request: Request<api::UpdateActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        match self.access(false).await? {
            Access::Direct(route, _lease) => {
                let _writer = route.cluster.foreground_writer();
                MUTATION_ROUTE
                    .scope(route.clone(), route.cluster.update_action_result(request))
                    .await
            }
            Access::Delegate(authority) => authority.update_action_result(request).await,
        }
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Router {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        match self.access(false).await? {
            Access::Direct(route, _lease) => route.cluster.find_missing_blobs(request).await,
            Access::Delegate(authority) => authority.find_missing_blobs(request).await,
        }
    }
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        match self.access(false).await? {
            Access::Direct(route, _lease) => {
                let _writer = route.cluster.foreground_writer();
                MUTATION_ROUTE
                    .scope(route.clone(), route.cluster.batch_update_blobs(request))
                    .await
            }
            Access::Delegate(authority) => authority.batch_update_blobs(request).await,
        }
    }
    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        match self.access(true).await? {
            Access::Direct(route, _lease) => route.cluster.batch_read_blobs(request).await,
            Access::Delegate(authority) => authority.batch_read_blobs(request).await,
        }
    }
}

#[tonic::async_trait]
impl ByteStream for Router {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        match self.access(true).await? {
            Access::Direct(route, _lease) => route.cluster.read(request).await,
            Access::Delegate(authority) => authority.read(request).await,
        }
    }
    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        match self.access(false).await? {
            Access::Direct(route, _lease) => {
                let _writer = route.cluster.foreground_writer();
                MUTATION_ROUTE
                    .scope(route.clone(), route.cluster.write(request))
                    .await
            }
            Access::Delegate(authority) => authority.write(request).await,
        }
    }
    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        match self.access(false).await? {
            Access::Direct(route, _lease) => route.cluster.query_write_status(request).await,
            Access::Delegate(authority) => authority.query_write_status(request).await,
        }
    }
}
