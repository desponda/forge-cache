//! Snapshot the routing table once per RPC. The watch borrow never crosses
//! an await. Requests finishing on an older table retain their own Arc.
use super::super::{Capabilities, Cluster, api};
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
}

#[derive(Clone)]
pub(in crate::frontend::cluster) struct Router(watch::Sender<Arc<Route>>);

impl Router {
    pub(in crate::frontend::cluster) fn new(route: Route) -> Self {
        Self(watch::channel(Arc::new(route)).0)
    }

    pub(in crate::frontend::cluster) fn snapshot(&self) -> Arc<Route> {
        self.0.borrow().clone()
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
        self.snapshot().cluster.get_action_result(request).await
    }
    async fn update_action_result(
        &self,
        request: Request<api::UpdateActionResultRequest>,
    ) -> Result<Response<api::ActionResult>, Status> {
        self.snapshot().cluster.update_action_result(request).await
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Router {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        self.snapshot().cluster.find_missing_blobs(request).await
    }
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        self.snapshot().cluster.batch_update_blobs(request).await
    }
    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        self.snapshot().cluster.batch_read_blobs(request).await
    }
}

#[tonic::async_trait]
impl ByteStream for Router {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        self.snapshot().cluster.read(request).await
    }
    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.snapshot().cluster.write(request).await
    }
    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.snapshot().cluster.query_write_status(request).await
    }
}
