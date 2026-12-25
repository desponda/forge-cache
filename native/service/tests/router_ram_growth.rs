#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Exercise a router's verified RAM entries across a real live append.

#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)]
#[path = "../examples/growth-load/process.rs"]
mod process;
#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest as _, Sha256};
use std::{fs::File, net::SocketAddrV4, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, Digest, FindMissingBlobsRequest,
        content_addressable_storage_client::ContentAddressableStorageClient as Cas,
    },
    google::bytestream::{
        ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient as ByteStream,
    },
};

const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(8);
const GROW: Duration = Duration::from_secs(25);
const RAM: usize = 4096;

struct Blob {
    bytes: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn moving(label: &[u8], bucket: u16) -> Self {
        let bytes = label.repeat(8);
        let hash = Sha256::digest(&bytes);
        assert_eq!(u16::from_le_bytes([hash[0], hash[1]]), bucket);
        Self {
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: bytes.len() as i64,
            },
            bytes,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

fn channel(service: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .timeout(RPC)
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy()
}

fn triple(root: &TestRoot, label: &str) -> [Service; 3] {
    std::array::from_fn(|member| {
        let path = root.store(&format!("{label}-{member}")).unwrap();
        let mut cmd = root.owner(&path, 0);
        cmd.env("FORGE_PREFILL_SOURCE", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(cmd, START).expect("start isolated owner")
    })
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn put(channel: &Channel, blob: &Blob) {
    let frame = WriteRequest {
        resource_name: format!("uploads/ram-growth/{}", blob.resource()),
        write_offset: 0,
        finish_write: true,
        data: blob.bytes.clone(),
    };
    let result = tokio::time::timeout(
        RPC,
        ByteStream::new(channel.clone()).write(tokio_stream::iter([frame])),
    )
    .await
    .expect("upload deadline")
    .unwrap()
    .into_inner();
    assert_eq!(result.committed_size, blob.digest.size_bytes);
}

async fn stream(channel: &Channel, blob: &Blob, limit: usize) -> Result<(), Status> {
    tokio::time::timeout(RPC, async {
        let mut body = ByteStream::new(channel.clone())
            .read(ReadRequest {
                resource_name: blob.resource(),
                read_offset: 0,
                read_limit: limit as i64,
            })
            .await?
            .into_inner();
        let mut remaining = if limit == 0 {
            &blob.bytes[..]
        } else {
            &blob.bytes[..limit]
        };
        while let Some(reply) = body.message().await? {
            assert!(!reply.data.is_empty() && remaining.starts_with(&reply.data));
            remaining = &remaining[reply.data.len()..];
        }
        assert!(remaining.is_empty(), "short ByteStream read");
        Ok(())
    })
    .await
    .expect("ByteStream read deadline")
}

async fn batch(channel: &Channel, blob: &Blob) {
    let reply = tokio::time::timeout(
        RPC,
        Cas::new(channel.clone()).batch_read_blobs(BatchReadBlobsRequest {
            digests: vec![blob.digest.clone()],
            digest_function: 1,
            ..Default::default()
        }),
    )
    .await
    .expect("batch read deadline")
    .unwrap()
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected exactly one result");
    };
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    assert_eq!(item.digest.as_ref(), Some(&blob.digest));
    assert_eq!(item.data.as_ref(), blob.bytes.as_slice());
    assert_eq!(item.compressor, 0);
}

async fn missing(channel: &Channel, blobs: [&Blob; 2]) -> Result<Vec<Digest>, Status> {
    tokio::time::timeout(
        RPC,
        Cas::new(channel.clone()).find_missing_blobs(FindMissingBlobsRequest {
            blob_digests: blobs.map(|blob| blob.digest.clone()).into(),
            digest_function: 1,
            ..Default::default()
        }),
    )
    .await
    .expect("presence deadline")
    .map(|reply| reply.into_inner().missing_blob_digests)
}

async fn grow(path: &Path, ports: [u16; 3]) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .arg("grow-live")
        .arg(path)
        .args(["1", "1"])
        .arg(format!("{},{},{}", ports[0], ports[1], ports[2]));
    let mut child = process::Process::start(&mut cmd, path).expect("start growth command");
    let report = tokio::time::timeout(GROW, child.wait())
        .await
        .expect("growth deadline")
        .expect("growth succeeds");
    assert!(
        report.starts_with("generation=2 ")
            && report
                .split_ascii_whitespace()
                .any(|value| value == "moved=2"),
        "{report}"
    );
    assert!(
        report
            .split_ascii_whitespace()
            .any(|value| value == "writes=6"),
        "{report}"
    );
}

async fn metrics(address: SocketAddrV4) -> [u64; 4] {
    let body = http::scrape(address).await;
    [
        "resident_bytes",
        "resident_keys",
        "verified_fills_total",
        "hits_total",
    ]
    .map(|name| {
        let prefix = format!("forge_cache_frontend_ram_{name} ");
        let mut rows = body.lines().filter_map(|line| line.strip_prefix(&prefix));
        let count = rows.next().expect("router RAM metric").parse().unwrap();
        assert!(rows.next().is_none(), "duplicate router RAM metric {name}");
        count
    })
}

async fn source_selections(address: SocketAddrV4) -> u64 {
    let body = http::scrape(address).await;
    let values: Vec<u64> = body
        .lines()
        .filter(|row| row.starts_with("forge_mirror_read_selected_items_total{group=\"0\","))
        .map(|row| row.rsplit_once(' ').unwrap().1.parse().unwrap())
        .collect();
    assert_eq!(values.len(), 3, "expected all three authority peers");
    values.into_iter().sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_ram_honors_busy_placement_and_survives_route_refresh() {
    let root = TestRoot::new().unwrap();
    let original = triple(&root, "edge-original");
    let added = triple(&root, "edge-added");
    let old_ports = original.each_ref().map(|owner| owner.ready.address.port());
    let new_ports = added.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("edge-actions").unwrap();
    let mut authority = root.router(&actions, 0, &[old_ports]);
    authority
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2");
    let authority = root.start(authority, START).expect("start live authority");
    let authority_metrics = authority.ready.inventory.expect("authority metrics");
    let routed = channel(&authority);

    let mut edge = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    edge.env_clear()
        .env("FORGE_FRONTEND_RAM_BYTES", RAM.to_string())
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2")
        .arg("cluster-live-edge")
        .arg(&actions)
        .arg("0")
        .arg(authority.ready.address.port().to_string());
    let edge = root
        .start(edge, START)
        .expect("start RAM-enabled live edge");
    let edge_metrics = edge.ready.inventory.expect("edge metrics");
    let reader = channel(&edge);
    let hot = Blob::moving(b"ram-hot-1", 46762);
    let cold = Blob::moving(b"ram-range-1", 45039);
    let blobs = [&hot, &cold];
    for blob in blobs {
        put(&routed, blob).await;
    }
    stream(&reader, &hot, 0).await.unwrap();
    batch(&reader, &hot).await;
    let warm = metrics(edge_metrics).await;
    assert_eq!(warm, [hot.bytes.len() as u64, 1, 1, 1]);

    // Use the same exclusive placement lock as publication. Unchanged
    // edge cache counters plus the authority's two verified owner selections
    // distinguish delegation from a successful local RAM hit or direct read.
    let placement = File::open(actions.join("placement.v1")).unwrap();
    placement.try_lock().expect("hold publication lock");
    let before = source_selections(authority_metrics).await;
    batch(&reader, &hot).await;
    stream(&reader, &hot, 7).await.unwrap();
    assert_eq!(source_selections(authority_metrics).await, before + 2);
    assert_eq!(metrics(edge_metrics).await, warm);
    placement.unlock().expect("allow live append");

    grow(&actions, new_ports).await;
    for owner in &added {
        let direct = channel(owner);
        for blob in blobs {
            stream(&direct, blob, 0).await.unwrap();
        }
    }
    for owner in original {
        stop(owner);
    }
    // Presence has no evidence left in the old group and must be delegated.
    assert!(missing(&reader, blobs).await.unwrap().is_empty());
    stop(authority);
    assert_eq!(
        missing(&reader, blobs).await.unwrap_err().code(),
        Code::Unavailable
    );
    // This range was never requested from the edge. Only the refreshed
    // placement can reach its active owners without a delegate.
    stream(&reader, &cold, 7).await.unwrap();
    assert_eq!(metrics(edge_metrics).await, warm);

    for owner in added {
        stop(owner);
    }
    batch(&reader, &hot).await;
    stream(&reader, &hot, 7).await.unwrap();
    assert_eq!(
        stream(&reader, &cold, 7).await.unwrap_err().code(),
        Code::Unavailable
    );
    assert_eq!(
        metrics(edge_metrics).await,
        [warm[0], warm[1], warm[2], warm[3] + 2]
    );

    placement
        .try_lock()
        .expect("hold publication lock during authority loss");
    assert_eq!(
        stream(&reader, &hot, 7).await.unwrap_err().code(),
        Code::Unavailable
    );
    placement.unlock().expect("restore direct read lease");
    stream(&reader, &hot, 7).await.unwrap();
    assert_eq!(
        metrics(edge_metrics).await,
        [warm[0], warm[1], warm[2], warm[3] + 3]
    );
    stop(edge);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_ram_survives_live_growth_without_satisfying_replica_presence() {
    let root = TestRoot::new().unwrap();
    let original = triple(&root, "original");
    let added = triple(&root, "added");
    let old_ports = original.each_ref().map(|owner| owner.ready.address.port());
    let new_ports = added.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("actions").unwrap();
    let mut cmd = root.router(&actions, 0, &[old_ports]);
    cmd.env("FORGE_FRONTEND_RAM_BYTES", RAM.to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "first-hit")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2");
    let router = root.start(cmd, START).expect("start RAM-enabled authority");
    let routed = channel(&router);
    let dashboard = router.ready.inventory.expect("router metrics listener");
    assert_eq!(metrics(dashboard).await, [0; 4]);

    // Fixed vectors for the first equal-weight append, independently
    // witnessed by exact copies on the new triple.
    let hot = Blob::moving(b"ram-hot-1", 46762);
    let partial = Blob::moving(b"ram-range-1", 45039);
    let blobs = [&hot, &partial];
    for blob in blobs {
        put(&routed, blob).await;
    }
    for owner in &added {
        assert_eq!(
            missing(&channel(owner), blobs).await.unwrap(),
            [hot.digest.clone(), partial.digest.clone()]
        );
    }
    stream(&routed, &hot, 0).await.unwrap();
    stream(&routed, &partial, 7).await.unwrap();
    let warmed = metrics(dashboard).await;
    assert_eq!(warmed[..3], [hot.bytes.len() as u64, 1, 1]);

    grow(&actions, new_ports).await;
    for owner in &added {
        let direct = channel(owner);
        assert!(missing(&direct, blobs).await.unwrap().is_empty());
        for blob in blobs {
            stream(&direct, blob, 0).await.unwrap();
        }
    }
    for owner in original {
        stop(owner);
    }
    // Presence must use the new group even for the resident key.
    assert!(missing(&routed, blobs).await.unwrap().is_empty());
    for owner in added {
        stop(owner);
    }
    assert_eq!(
        missing(&routed, blobs).await.unwrap_err().code(),
        Code::Unavailable
    );
    // Both entry points use the original fill, on the same router/channel.
    batch(&routed, &hot).await;
    stream(&routed, &hot, 0).await.unwrap();
    assert_eq!(
        stream(&routed, &partial, 7).await.unwrap_err().code(),
        Code::Unavailable
    );
    let after = metrics(dashboard).await;
    assert_eq!(after[..3], warmed[..3]);
    assert_eq!(after[3], warmed[3] + 2);
    stop(router);
}
