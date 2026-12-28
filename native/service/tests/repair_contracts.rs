#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Repair diagnostic, fairness and strict-resumption verdicts against real owners.

#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod metrics_http;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[path = "repair_contracts/cli.rs"]
mod cli;
#[path = "repair_contracts/fairness.rs"]
mod fairness;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[path = "repair_contracts/resumption.rs"]
mod resumption;
#[path = "repair_contracts/status.rs"]
mod status;

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant as StdInstant},
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest,
    GetActionResultRequest, UpdateActionResultRequest, action_cache_client::ActionCacheClient,
    batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(3);
const RPC: Duration = Duration::from_secs(8);
const SAMPLE: Duration = Duration::from_millis(250);
const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";

struct Fixture {
    root: TestRoot,
    deadline: StdInstant,
}

impl Fixture {
    fn new(limit: Duration) -> Self {
        Self {
            root: TestRoot::new().unwrap(),
            deadline: StdInstant::now() + limit,
        }
    }

    fn store(&self, name: &str) -> PathBuf {
        self.root.store(name).unwrap()
    }

    fn start(&self, ports: Ports<'_>, command: impl FnOnce(u16) -> Command) -> Service {
        let (rpc, metrics, reservations) = match ports {
            Ports::Fresh { inventory: true } => {
                let [rpc, inventory] = restart_ports::reserve().expect("reserve fixture endpoints");
                (
                    reserved_address(&rpc),
                    Some(reserved_address(&inventory)),
                    [Some(rpc), Some(inventory)],
                )
            }
            Ports::Fresh { inventory: false } => {
                let [rpc] = restart_ports::reserve().expect("reserve fixture endpoint");
                (reserved_address(&rpc), None, [Some(rpc), None])
            }
            Ports::Restart(node) => {
                assert!(
                    node.service.is_none(),
                    "restart requires a reaped fixture service"
                );
                (node.address, node.metrics, [None, None])
            }
        };
        let mut command = command(rpc.port());
        if let Some(address) = metrics {
            inventory(&mut command, address.port());
        }
        // Keep the listener reservations until the entire command is ready.
        for reservation in reservations.into_iter().flatten() {
            restart_ports::release(reservation);
        }
        let service = self
            .root
            .start_until(command, START, self.deadline)
            .unwrap_or_else(|error| {
                panic!("fixture readiness at {rpc} with inventory {metrics:?}: {error:?}")
            });
        assert_eq!(service.ready.address, rpc);
        assert_eq!(service.ready.inventory, metrics);
        service
    }
}

struct Blob {
    data: Vec<u8>,
    digest: Digest,
    prefix: u8,
}

impl Blob {
    fn new(bytes: impl Into<Vec<u8>>) -> Self {
        let data = bytes.into();
        let hash = Sha256::digest(&data);
        Self {
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: data.len() as i64,
            },
            prefix: hash[0],
            data,
        }
    }
}

struct Node {
    dir: PathBuf,
    address: SocketAddrV4,
    metrics: Option<SocketAddrV4>,
    service: Option<Service>,
}

enum Ports<'a> {
    Fresh { inventory: bool },
    Restart(&'a Node),
}

fn reserved_address(listener: &TcpListener) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port())
}

fn inventory(command: &mut Command, port: u16) {
    command.env("FORGE_INVENTORY_PORT", port.to_string());
    command.env("FORGE_MAX_BYTES", (1 << 20).to_string());
    command.env("FORGE_MAX_OBJECTS", "128");
}

impl Node {
    fn owner(root: &Fixture, slot: usize, metrics: bool) -> Self {
        let dir = root.store(&format!("owner-{slot}"));
        let service = root.start(Ports::Fresh { inventory: metrics }, |port| {
            let mut command = root.root.owner(&dir, port);
            command.env("TOKIO_WORKER_THREADS", "2");
            command
        });
        Self::new(dir, service)
    }

    fn new(dir: PathBuf, service: Service) -> Self {
        Self {
            dir,
            address: service.ready.address,
            metrics: service.ready.inventory,
            service: Some(service),
        }
    }

    fn crash(&mut self) {
        let mut service = self.service.take().expect("service already stopped");
        let exit = service.crash(EXIT).expect("crash and reap fixture service");
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    }

    fn rejoin(&mut self, root: &Fixture) {
        let service = root.start(Ports::Restart(self), |port| {
            let mut command = root.root.owner(&self.dir, port);
            command.env(STRICT, "1").env("TOKIO_WORKER_THREADS", "2");
            command
        });
        self.service = Some(service);
    }
}

fn router(root: &Fixture, dir: &Path, owners: &[Node], ports: Ports<'_>, degraded: bool) -> Node {
    let groups: Vec<_> = owners
        .as_chunks::<3>()
        .0
        .iter()
        .map(|group| std::array::from_fn(|i| group[i].address.port()))
        .collect();
    assert_eq!(groups.len() * 3, owners.len());
    let service = root.start(ports, |port| {
        let mut command = root.root.router(dir, port, &groups);
        command.env("TOKIO_WORKER_THREADS", "2");
        if degraded {
            command.env("FORGE_MIRROR_ACKS", "2");
        }
        if dir.join("members.v1").exists() {
            command.env(STRICT, "1");
        }
        command
    });
    Node::new(dir.to_owned(), service)
}

struct Client(Channel);

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

impl Client {
    async fn connect(node: &Node) -> Self {
        let channel = Endpoint::from_shared(format!("http://{}", node.address))
            .unwrap()
            .connect_timeout(EXIT)
            .timeout(RPC)
            .connect()
            .await
            .expect("connect to fixture service");
        Self(channel)
    }

    async fn put(&self, blobs: &[Blob]) {
        let response = ContentAddressableStorageClient::new(self.0.clone())
            .batch_update_blobs(request(BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: blobs
                    .iter()
                    .map(|blob| batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: blob.data.clone(),
                        compressor: 0,
                    })
                    .collect(),
                ..Default::default()
            }))
            .await
            .expect("acknowledge fixture writes")
            .into_inner();
        assert_eq!(response.responses.len(), blobs.len());
        for (row, blob) in response.responses.into_iter().zip(blobs) {
            assert_eq!(row.digest.as_ref(), Some(&blob.digest));
            assert_eq!(row.status.map_or(0, |status| status.code), 0);
        }
    }

    async fn verify(&self, blobs: &[Blob], present: bool) {
        if blobs.is_empty() {
            return;
        }
        let response = ContentAddressableStorageClient::new(self.0.clone())
            .batch_read_blobs(request(BatchReadBlobsRequest {
                digest_function: 1,
                digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            }))
            .await
            .expect("read fixture blobs")
            .into_inner();
        assert_eq!(response.responses.len(), blobs.len());
        for (row, blob) in response.responses.into_iter().zip(blobs) {
            assert_eq!(row.digest.as_ref(), Some(&blob.digest));
            assert_eq!(row.compressor, 0);
            let code = row
                .status
                .map_or(Code::Ok, |status| Code::from_i32(status.code));
            if present {
                assert_eq!(code, Code::Ok);
                assert_eq!(row.data.as_ref(), blob.data);
            } else {
                assert_eq!(code, Code::NotFound);
                assert!(row.data.is_empty());
            }
        }
    }

    async fn strict_presence(&self, blobs: &[Blob], available: bool) {
        let result = ContentAddressableStorageClient::new(self.0.clone())
            .find_missing_blobs(request(FindMissingBlobsRequest {
                digest_function: 1,
                blob_digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            }))
            .await;
        if available {
            assert!(result.unwrap().into_inner().missing_blob_digests.is_empty());
        } else {
            assert_eq!(result.unwrap_err().code(), Code::Unavailable);
        }
    }

    async fn write_action(&self, key: &Digest, result: &ActionResult) {
        let response = ActionCacheClient::new(self.0.clone())
            .update_action_result(request(UpdateActionResultRequest {
                digest_function: 1,
                action_digest: Some(key.clone()),
                action_result: Some(result.clone()),
                ..Default::default()
            }))
            .await
            .expect("write fixture action")
            .into_inner();
        assert_eq!(&response, result);
    }

    async fn read_action(&self, key: &Digest, result: &ActionResult) {
        let response = ActionCacheClient::new(self.0.clone())
            .get_action_result(request(GetActionResultRequest {
                digest_function: 1,
                action_digest: Some(key.clone()),
                ..Default::default()
            }))
            .await
            .expect("read fixture action")
            .into_inner();
        assert_eq!(&response, result);
    }
}

fn status_report(counts: &[(usize, usize)]) -> Value {
    json!({
        "version": 1, "generation": "1", "capacity": 65536,
        "entries": counts.iter().map(|&(count, _)| count).sum::<usize>(),
        "logical_bytes": counts.iter().map(|&(_, bytes)| bytes).sum::<usize>(),
        "groups": counts.iter().enumerate().map(|(group, &(entries, logical_bytes))|
            json!({ "group": group, "entries": entries, "logical_bytes": logical_bytes })
        ).collect::<Vec<_>>()
    })
}

async fn observe(path: &Path, rebind: bool) -> Value {
    timeout(Duration::from_secs(7), async {
        loop {
            match cli::sample(cli::Call::start(path).finish().await) {
                Ok(report) => return report,
                Err(error) if cli::busy(&error) || (rebind && error.contains(cli::ABSENT)) => {}
                Err(error) => panic!("unexpected repair status error: {error}"),
            }
            sleep(SAMPLE).await;
        }
    })
    .await
    .expect("repair status deadline")
}

async fn expect_report(path: &Path, expected: Value, converging: bool, rebind: bool) {
    timeout(Duration::from_secs(15), async {
        loop {
            let report = observe(path, rebind).await;
            if report == expected {
                return;
            }
            assert!(converging, "expected {expected}, observed {report}");
            let counts = report["groups"]
                .as_array()
                .unwrap()
                .iter()
                .map(|group| {
                    (
                        group["entries"].as_u64().unwrap() as usize,
                        group["logical_bytes"].as_u64().unwrap() as usize,
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(report, status_report(&counts));
            assert_eq!(
                report["groups"].as_array().unwrap().len(),
                expected["groups"].as_array().unwrap().len()
            );
            sleep(SAMPLE).await;
        }
    })
    .await
    .expect("repair status convergence deadline");
}
