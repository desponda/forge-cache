use super::*;
use std::{net::SocketAddrV4, process::Command};
use tonic::{
    Request, Response,
    transport::{Channel, Endpoint},
};

const MESSAGE: usize = 256 << 10;
pub(super) const RPC: Duration = Duration::from_secs(8);
pub(super) const PROBE: Duration = Duration::from_millis(1_500);
pub(super) const STOP: Duration = Duration::from_secs(3);
const START: Duration = Duration::from_secs(10);

pub(super) fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

pub(super) fn deadline(until: Instant, maximum: Duration) -> Duration {
    let limit = until.saturating_duration_since(Instant::now()).min(maximum);
    assert!(!limit.is_zero(), "matrix case exceeded its time budget");
    limit
}

pub(super) fn triple(ports: [u16; 3]) -> String {
    let [a, b, c] = ports;
    format!("{a},{b},{c}")
}

pub(super) struct Peer {
    service: support::Service,
    client: Client,
}

impl Peer {
    pub(super) fn start(
        root: &TestRoot,
        dir: &Path,
        port: u16,
        router: Option<(&[[u16; 3]], u8)>,
        until: Instant,
    ) -> Self {
        let mut command = command();
        command
            .env("FORGE_MAX_BYTES", (16 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024");
        if router.is_some() {
            command.arg("cluster");
        }
        command.arg(dir).arg(port.to_string());
        if let Some((groups, acks)) = router {
            command.args(groups.iter().copied().map(triple));
            if acks == 2 {
                command.env("FORGE_MIRROR_ACKS", "2");
            }
        }
        let service = root
            .start(command, deadline(until, START))
            .unwrap_or_else(|error| {
                panic!("{} did not announce a listener: {error}", dir.display())
            });
        assert!(service.ready.inventory.is_none());
        let address = service.ready.address;
        assert!(port == 0 || port == address.port());
        Self {
            service,
            client: Client::new(address, until),
        }
    }

    pub(super) fn port(&self) -> u16 {
        self.service.ready.address.port()
    }

    pub(super) fn client(&self) -> &Client {
        &self.client
    }

    pub(super) fn stop(self, expect_kill: bool) -> Result<(), String> {
        let Self {
            mut service,
            client,
        } = self;
        let address = service.ready.address;
        drop(client);
        let result = service
            .crash(STOP)
            .map_err(|error| format!("{address} cleanup: {error}"))?;
        if expect_kill && result.status.signal() != Some(9) {
            return Err(format!(
                "{address} exited before injected SIGKILL: {result:?}"
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Client {
    cas: api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>,
    actions: api::action_cache_client::ActionCacheClient<Channel>,
    until: Instant,
}

pub(super) type Batch = Result<Vec<Code>, Status>;

impl Client {
    fn new(address: SocketAddrV4, until: Instant) -> Self {
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(deadline(until, RPC))
            .connect_lazy();
        Self {
            cas: api::content_addressable_storage_client::ContentAddressableStorageClient::new(
                channel.clone(),
            )
            .max_encoding_message_size(MESSAGE)
            .max_decoding_message_size(MESSAGE),
            actions: api::action_cache_client::ActionCacheClient::new(channel)
                .max_encoding_message_size(MESSAGE)
                .max_decoding_message_size(MESSAGE),
            until,
        }
    }

    async fn call<I, R>(
        &self,
        value: I,
        nominal: Duration,
        send: impl AsyncFnOnce(Request<I>) -> Result<Response<R>, Status>,
    ) -> Result<R, Status> {
        let limit = deadline(self.until, nominal);
        let mut request = Request::new(value);
        request.set_timeout(limit);
        let outcome = match timeout(limit, send(request)).await {
            Ok(result) => result.map(Response::into_inner),
            Err(_) => Err(Status::deadline_exceeded("matrix client timeout")),
        };
        deadline(self.until, Duration::MAX);
        if let Err(status) = &outcome {
            assert!(
                matches!(
                    status.code(),
                    Code::Unavailable | Code::NotFound | Code::DeadlineExceeded
                ),
                "{status}"
            );
        }
        outcome
    }

    pub(super) async fn write(&self, items: &[Blob]) -> Batch {
        let mut cas = self.cas.clone();
        let reply = self
            .call(
                api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: items
                        .iter()
                        .map(|blob| api::batch_update_blobs_request::Request {
                            digest: Some(blob.digest.clone()),
                            data: blob.data.clone(),
                            compressor: 0,
                        })
                        .collect(),
                    ..Default::default()
                },
                RPC,
                async |request| cas.batch_update_blobs(request).await,
            )
            .await?;
        assert_eq!(reply.responses.len(), items.len());
        Ok(reply
            .responses
            .into_iter()
            .zip(items)
            .map(|(entry, blob)| {
                assert_eq!(
                    entry.digest.as_ref(),
                    Some(&blob.digest),
                    "write echo or order changed"
                );
                Code::from_i32(entry.status.map_or(0, |status| status.code))
            })
            .collect())
    }

    pub(super) async fn read(&self, items: &[Blob], limit: Duration) -> Batch {
        let mut cas = self.cas.clone();
        let reply = self
            .call(
                api::BatchReadBlobsRequest {
                    digest_function: 1,
                    digests: items.iter().map(|blob| blob.digest.clone()).collect(),
                    ..Default::default()
                },
                limit,
                async |request| cas.batch_read_blobs(request).await,
            )
            .await?;
        assert_eq!(reply.responses.len(), items.len());
        Ok(reply
            .responses
            .into_iter()
            .zip(items)
            .map(|(entry, blob)| {
                assert_eq!(
                    entry.digest.as_ref(),
                    Some(&blob.digest),
                    "read echo or order changed"
                );
                assert_eq!(entry.compressor, 0);
                let code = Code::from_i32(entry.status.map_or(0, |status| status.code));
                if code == Code::Ok {
                    assert!(entry.data == blob.data, "wrong successful read bytes");
                } else {
                    assert!(entry.data.is_empty(), "failed read returned payload bytes");
                }
                code
            })
            .collect())
    }

    pub(super) async fn find(&self, items: &[Blob]) -> Result<Vec<api::Digest>, Status> {
        let mut cas = self.cas.clone();
        self.call(
            api::FindMissingBlobsRequest {
                digest_function: 1,
                blob_digests: items.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            },
            PROBE,
            async |request| cas.find_missing_blobs(request).await,
        )
        .await
        .map(|reply| reply.missing_blob_digests)
    }

    pub(super) async fn update(&self, digest: &api::Digest, value: &api::ActionResult) -> Code {
        let mut actions = self.actions.clone();
        let result = self
            .call(
                api::UpdateActionResultRequest {
                    digest_function: 1,
                    action_digest: Some(digest.clone()),
                    action_result: Some(value.clone()),
                    ..Default::default()
                },
                RPC,
                async |request| actions.update_action_result(request).await,
            )
            .await;
        match result {
            Ok(reply) => {
                assert_eq!(&reply, value);
                Code::Ok
            }
            Err(status) => status.code(),
        }
    }

    pub(super) async fn action(&self, digest: &api::Digest, expected: &api::ActionResult) {
        let mut actions = self.actions.clone();
        let result = self
            .call(
                api::GetActionResultRequest {
                    digest_function: 1,
                    action_digest: Some(digest.clone()),
                    ..Default::default()
                },
                RPC,
                async |request| actions.get_action_result(request).await,
            )
            .await;
        assert_eq!(&result.unwrap(), expected);
    }
}
