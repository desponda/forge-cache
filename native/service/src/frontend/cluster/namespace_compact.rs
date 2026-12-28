use super::*;
use crate::bytestream::{CanonicalUpload, WriteIntake, transfer};
use crate::wire::google::bytestream::{
    QueryWriteStatusResponse, ReadResponse, WriteResponse, byte_stream_server::ByteStream,
};
use api::{
    action_cache_client::ActionCacheClient,
    action_cache_server::{ActionCache, ActionCacheServer},
    capabilities_server::Capabilities,
    content_addressable_storage_server::ContentAddressableStorage,
};
use tonic::{Request, Response, Streaming, codegen::BoxStream};

#[derive(Clone)]
struct Listener {
    children: Arc<[Cluster; 2]>,
    writes: Arc<Semaphore>,
}

impl Listener {
    fn child(&self, named: bool) -> &Cluster {
        &self.children[usize::from(named)]
    }

    fn unary(&self, instance: &mut String) -> Result<&Cluster, Status> {
        let named = match instance.as_str() {
            "" => false,
            "canary" => true,
            _ => return Err(Status::invalid_argument("unknown instance")),
        };
        instance.clear();
        Ok(self.child(named))
    }

    fn resource(&self, name: &mut String, upload: bool) -> Result<&Cluster, Status> {
        if name.len() > 4096 {
            return Err(Status::resource_exhausted("resource name too long"));
        }
        let named = if let Some(suffix) = name.strip_prefix("canary/") {
            crate::bytestream::resource(suffix, upload)?;
            name.drain(.."canary/".len());
            true
        } else {
            let expected = if upload { "uploads" } else { "blobs" };
            if name.split('/').next() != Some(expected) {
                return Err(Status::invalid_argument("unknown resource instance"));
            }
            false
        };
        Ok(self.child(named))
    }
}

macro_rules! unary {
    ($service:ident, $($method:ident($input:ident) -> $output:ident),+ $(,)?) => {
        #[tonic::async_trait]
        impl $service for Listener {
            $(async fn $method(&self, mut request: Request<api::$input>)
                -> Result<Response<api::$output>, Status> {
                self.unary(&mut request.get_mut().instance_name)?.$method(request).await
            })+
        }
    };
}
unary!(Capabilities, get_capabilities(GetCapabilitiesRequest) -> ServerCapabilities);
unary!(ActionCache,
    get_action_result(GetActionResultRequest) -> ActionResult,
    update_action_result(UpdateActionResultRequest) -> ActionResult,
);
unary!(ContentAddressableStorage,
    find_missing_blobs(FindMissingBlobsRequest) -> FindMissingBlobsResponse,
    batch_read_blobs(BatchReadBlobsRequest) -> BatchReadBlobsResponse,
    batch_update_blobs(BatchUpdateBlobsRequest) -> BatchUpdateBlobsResponse,
);

#[tonic::async_trait]
impl ByteStream for Listener {
    async fn read(
        &self,
        mut request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        self.resource(&mut request.get_mut().resource_name, false)?
            .read(request)
            .await
    }

    async fn query_write_status(
        &self,
        mut request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.resource(&mut request.get_mut().resource_name, true)?
            .query_write_status(request)
            .await
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        // Bound publication independently of the payload lease, which can
        // drain before the final reply. Both children use the same owner pools.
        let _call = self
            .writes
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("write admission exhausted"))?;
        let pool = self.children[0].transport();
        let permit = transfer(&pool.transfers, &pool.transfer_waiters).await?;
        let intake = WriteIntake::open(request.into_inner(), permit).await?;
        let name = intake.original_name();
        if name.len() > 4096 {
            return Err(Status::resource_exhausted("resource name too long"));
        }
        if let Some(canonical) = name.strip_prefix("canary/") {
            let canonical = CanonicalUpload::parse(canonical)?;
            self.child(true).write_named_intake(intake, canonical).await
        } else if name.starts_with("uploads/") {
            self.child(false).write_standard_intake(intake).await
        } else {
            Err(Status::invalid_argument("unknown upload instance"))
        }
    }
}

#[tokio::test]
async fn named_and_default_routes_keep_custody_and_refuse_cross_route_writes() {
    timeout(Duration::from_secs(30), async {
        let mut fixture = Fixture::default();
        let (base, base_pins, base_actions) = fixture.triple().await;
        let (named, named_pins, named_actions) = fixture.triple().await;
        let mut peers = connect(vec![base, named]).unwrap();
        for (peer, pin) in peers
            .iter_mut()
            .flatten()
            .zip(base_pins.into_iter().chain(named_pins))
        {
            peer.replica = Some(pin);
        }
        let mut peers = peers.into_iter();
        let listener = Listener {
            children: Arc::new([
                cluster(peers.next().unwrap(), base_actions),
                cluster(peers.next().unwrap(), named_actions),
            ]),
            writes: Arc::new(Semaphore::new(20)),
        };
        let mut routes = crate::owner_routes(listener.clone());
        routes.add_service(ActionCacheServer::new(listener).max_decoding_message_size(2 << 20));
        let port = fixture
            .listen(routes.routes(), AdmissionLayer::new(None))
            .await;
        let channel = channel(port).await;
        let mut stream = ByteStreamClient::new(channel.clone());
        let mut actions = ActionCacheClient::new(channel);
        let bytes = b"same immutable output";
        let key = digest(b"same action key");
        split_write(&mut stream, "", bytes).await;
        absent(&mut stream, "canary/", bytes).await;
        for owner in named {
            absent(
                &mut ByteStreamClient::new(super::channel(owner).await),
                "",
                bytes,
            )
            .await;
        }

        for (instance, exit_code) in [("", 7), ("canary", 9)] {
            let request = api::UpdateActionResultRequest {
                instance_name: instance.into(),
                action_digest: Some(key.clone()),
                action_result: Some(api::ActionResult {
                    exit_code,
                    output_files: vec![api::OutputFile {
                        path: "out".into(),
                        digest: Some(digest(bytes)),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            };
            if instance == "canary" {
                assert_eq!(
                    actions
                        .get_action_result(api::GetActionResultRequest {
                            instance_name: instance.into(),
                            action_digest: Some(key.clone()),
                            ..Default::default()
                        })
                        .await
                        .unwrap_err()
                        .code(),
                    Code::NotFound
                );
                split_write(&mut stream, "canary/", bytes).await;
            }
            actions.update_action_result(request).await.unwrap();
        }
        for (instance, exit_code) in [("", 7), ("canary", 9)] {
            let result = actions
                .get_action_result(api::GetActionResultRequest {
                    instance_name: instance.into(),
                    action_digest: Some(key.clone()),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(result.exit_code, exit_code);
            assert_eq!(result.output_files[0].digest, Some(digest(bytes)));
        }

        let refused = b"no cross-namespace write";
        let mut first = frame("canary/", refused);
        first.data.clear();
        first.finish_write = false;
        let status = stream
            .write(tokio_stream::iter([first, frame("", refused)]))
            .await
            .unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (Code::InvalidArgument, "upload resource changed")
        );
        absent(&mut stream, "canary/", refused).await;
        absent(&mut stream, "", refused).await;
        for owner in named {
            exact(
                &mut ByteStreamClient::new(super::channel(owner).await),
                "",
                bytes,
            )
            .await;
        }

        for service in &mut fixture.services[3..6] {
            timeout(Duration::from_secs(3), service.stop())
                .await
                .expect("named owner drained");
        }
        let status = stream
            .write(tokio_stream::iter([frame("canary/", refused)]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        absent(&mut stream, "", refused).await;
        exact(&mut stream, "", bytes).await;
        drop(actions);
        drop(stream);
        fixture.finish().await;
    })
    .await
    .expect("compact namespace fixture deadline");
}
