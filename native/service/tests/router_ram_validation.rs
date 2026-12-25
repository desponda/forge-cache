#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "telemetry/http.rs"]
#[allow(dead_code)]
mod http;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest, Sha256};
use std::{net::SocketAddrV4, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, content_addressable_storage_client::ContentAddressableStorageClient as Cas,
    },
    google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};

const FRAME: usize = 64 << 10;
const WAIT: Duration = Duration::from_secs(12);
const STOP: Duration = Duration::from_secs(5);

struct Blob {
    digest: api::Digest,
    bytes: Vec<u8>,
}

impl Blob {
    fn in_group(group: u8, size: usize) -> Self {
        for seed in 0..=u8::MAX {
            let bytes: Vec<u8> = (0..size)
                .map(|offset| ((offset % 251) as u8).wrapping_add(seed))
                .collect();
            let digest = Sha256::digest(&bytes);
            // Initial two-group placement alternates buckets. The low bit of
            // the first digest byte alone determines the expected group.
            if digest[0] & 1 == group {
                return Self {
                    digest: api::Digest {
                        hash: format!("{digest:x}"),
                        size_bytes: size as i64,
                    },
                    bytes,
                };
            }
        }
        panic!("no synthetic blob for group {group}");
    }

    fn read(&self, offset: i64, limit: i64) -> ReadRequest {
        ReadRequest {
            resource_name: format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes),
            read_offset: offset,
            read_limit: limit,
        }
    }
}

async fn connect(address: SocketAddrV4) -> Channel {
    timeout(
        WAIT,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect(),
    )
    .await
    .unwrap()
    .unwrap()
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(WAIT);
    request
}

async fn seed(owner: &Service, blob: &Blob) {
    let channel = connect(owner.ready.address).await;
    let reply = timeout(
        WAIT,
        Cas::new(channel).batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        })),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one owner write acknowledgement");
    };
    assert_eq!(item.digest.as_ref(), Some(&blob.digest));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
}

async fn stream(channel: &Channel, read: ReadRequest, expected: &[u8]) -> Code {
    timeout(WAIT, async {
        let mut client = ByteStreamClient::new(channel.clone());
        let mut stream = match client.read(request(read)).await {
            Ok(reply) => reply.into_inner(),
            Err(error) => return error.code(),
        };
        let mut offset = 0;
        loop {
            match stream.message().await {
                Ok(Some(frame)) => {
                    assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
                    let end = offset + frame.data.len();
                    assert_eq!(expected.get(offset..end), Some(frame.data.as_ref()));
                    offset = end;
                }
                Ok(None) => {
                    assert_eq!(offset, expected.len());
                    return Code::Ok;
                }
                Err(error) => {
                    assert_eq!(offset, 0, "a rejected read emitted payload");
                    return error.code();
                }
            }
        }
    })
    .await
    .expect("complete ByteStream deadline")
}

async fn batch(
    channel: &Channel,
    body: api::BatchReadBlobsRequest,
) -> Result<Vec<api::batch_read_blobs_response::Response>, Code> {
    timeout(
        WAIT,
        Cas::new(channel.clone()).batch_read_blobs(request(body)),
    )
    .await
    .expect("batch read deadline")
    .map(|response| response.into_inner().responses)
    .map_err(|error| error.code())
}

fn check_item(
    item: &api::batch_read_blobs_response::Response,
    digest: &api::Digest,
    code: Code,
    expected: &[u8],
) {
    assert_eq!(item.digest.as_ref(), Some(digest));
    assert_eq!(
        item.status.as_ref().map_or(0, |status| status.code),
        code as i32
    );
    assert_eq!(item.compressor, 0);
    assert_eq!(item.data.as_ref(), expected);
}

async fn batch_exact(channel: &Channel, blob: &Blob) {
    let items = batch(
        channel,
        api::BatchReadBlobsRequest {
            digests: vec![blob.digest.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let [item] = items.as_slice() else {
        panic!("expected one batch read item");
    };
    check_item(item, &blob.digest, Code::Ok, &blob.bytes);
}

#[derive(Debug, Eq, PartialEq)]
struct Ram {
    bytes: usize,
    keys: usize,
    fills: usize,
    hits: usize,
    evictions: usize,
}

async fn ram(address: SocketAddrV4) -> Ram {
    let report = http::scrape(address).await;
    let value = |suffix: &str| {
        let prefix = format!("forge_cache_frontend_ram_{suffix} ");
        let mut lines = report.lines().filter_map(|line| line.strip_prefix(&prefix));
        let value = lines
            .next()
            .unwrap_or_else(|| panic!("missing series {suffix}"));
        assert!(lines.next().is_none(), "duplicate series {suffix}");
        value.parse().unwrap()
    };
    Ram {
        bytes: value("resident_bytes"),
        keys: value("resident_keys"),
        fills: value("verified_fills_total"),
        hits: value("hits_total"),
        evictions: value("evictions_total"),
    }
}

async fn validate_warm_reads(channel: &Channel, hot: &Blob) {
    let mut bad_name = hot.read(0, 0);
    bad_name.resource_name.insert_str(0, "test/");
    let mut compressed = hot.read(0, 0);
    compressed
        .resource_name
        .replace_range(..5, "compressed-blobs/zstd");
    for (read, code) in [
        (bad_name, Code::InvalidArgument),
        (compressed, Code::InvalidArgument),
        (hot.read(0, -1), Code::InvalidArgument),
        (hot.read(-1, 1), Code::OutOfRange),
        (hot.read(hot.digest.size_bytes + 1, 0), Code::OutOfRange),
    ] {
        assert_eq!(stream(channel, read, &[]).await, code);
    }

    let mut wrong_size = hot.read(0, 0);
    wrong_size.resource_name = format!("blobs/{}/{}", hot.digest.hash, hot.bytes.len() + 1);
    assert_eq!(stream(channel, wrong_size, &[]).await, Code::NotFound);
    let mut oversized = hot.read(0, 0);
    oversized.resource_name = format!("blobs/{}/{}", hot.digest.hash, (16 << 20) + 1);
    assert_eq!(stream(channel, oversized, &[]).await, Code::NotFound);

    let mut malformed = hot.digest.clone();
    malformed.hash.make_ascii_uppercase();
    assert_ne!(malformed.hash, hot.digest.hash);
    let mut negative = hot.digest.clone();
    negative.size_bytes = -1;
    let mut wrong_size = hot.digest.clone();
    wrong_size.size_bytes += 1;
    let items = batch(
        channel,
        api::BatchReadBlobsRequest {
            digests: vec![
                malformed.clone(),
                hot.digest.clone(),
                negative.clone(),
                wrong_size.clone(),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let [bad, valid, bad_len, miss] = items.as_slice() else {
        panic!("batch changed cardinality");
    };
    check_item(bad, &malformed, Code::InvalidArgument, &[]);
    check_item(valid, &hot.digest, Code::Ok, &hot.bytes);
    check_item(bad_len, &negative, Code::InvalidArgument, &[]);
    check_item(miss, &wrong_size, Code::NotFound, &[]);

    let single = api::BatchReadBlobsRequest {
        digests: vec![hot.digest.clone()],
        ..Default::default()
    };
    let over_bytes = (3 << 20) / hot.bytes.len() + 1;
    let mut count_only = vec![
        api::Digest {
            size_bytes: 1,
            ..hot.digest.clone()
        };
        4097
    ];
    count_only[0] = hot.digest.clone();
    for (body, code) in [
        (
            api::BatchReadBlobsRequest {
                instance_name: "test".into(),
                ..single.clone()
            },
            Code::InvalidArgument,
        ),
        (
            api::BatchReadBlobsRequest {
                digest_function: 2,
                ..single.clone()
            },
            Code::InvalidArgument,
        ),
        (
            api::BatchReadBlobsRequest {
                digests: vec![hot.digest.clone(); over_bytes],
                ..Default::default()
            },
            Code::InvalidArgument,
        ),
        (
            api::BatchReadBlobsRequest {
                digests: count_only,
                ..Default::default()
            },
            Code::ResourceExhausted,
        ),
    ] {
        assert_eq!(batch(channel, body).await.unwrap_err(), code);
    }

    assert_eq!(
        stream(channel, hot.read(hot.digest.size_bytes, 0), &[]).await,
        Code::Ok
    );
    let tail = hot.bytes.len() - 3;
    assert_eq!(
        stream(channel, hot.read(tail as i64, 20), &hot.bytes[tail..]).await,
        Code::Ok
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_ram_validation_and_shared_second_hit_budget() {
    let root = TestRoot::new().unwrap();
    let a = Blob::in_group(0, FRAME + 19);
    let b = Blob::in_group(1, FRAME + 37);
    let mut owners = Vec::new();
    let mut groups = [[0; 3]; 2];
    for (group, blob) in [&a, &b].into_iter().enumerate() {
        for (slot, port) in groups[group].iter_mut().enumerate() {
            let dir = root.store(&format!("owner-{group}-{slot}")).unwrap();
            let mut command = root.owner(&dir, 0);
            command.env("TOKIO_WORKER_THREADS", "2");
            let owner = root.start(command, WAIT).unwrap();
            *port = owner.ready.address.port();
            // Seed only the independently assigned triple.
            seed(&owner, blob).await;
            owners.push(owner);
        }
    }
    let actions = root.store("actions").unwrap();
    let mut command = root.router(&actions, 0, &groups);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_FRONTEND_RAM_BYTES", b.bytes.len().to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit");
    let mut router = root.start(command, WAIT).unwrap();
    let metrics = router.ready.inventory.expect("cluster metrics endpoint");
    let channel = connect(router.ready.address).await;

    let empty = Ram {
        bytes: 0,
        keys: 0,
        fills: 0,
        hits: 0,
        evictions: 0,
    };
    assert_eq!(ram(metrics).await, empty);
    let partial = a.read((FRAME - 2) as i64, 6);
    for _ in 0..2 {
        assert_eq!(
            stream(&channel, partial.clone(), &a.bytes[FRAME - 2..FRAME + 4]).await,
            Code::Ok
        );
        assert_eq!(
            ram(metrics).await,
            empty,
            "a partial miss performed a cache fill"
        );
    }
    batch_exact(&channel, &a).await;
    assert_eq!(ram(metrics).await, Ram { fills: 1, ..empty });
    assert_eq!(stream(&channel, a.read(0, 0), &a.bytes).await, Code::Ok);
    let warm = ram(metrics).await;
    assert_eq!(
        warm,
        Ram {
            bytes: a.bytes.len(),
            keys: 1,
            fills: 2,
            ..empty
        }
    );

    validate_warm_reads(&channel, &a).await;
    let validated = ram(metrics).await;
    assert_eq!(
        validated,
        Ram {
            hits: validated.hits,
            ..warm
        }
    );
    assert!(
        validated.hits > warm.hits,
        "validation did not exercise a resident lookup"
    );

    assert_eq!(stream(&channel, b.read(0, 0), &b.bytes).await, Code::Ok);
    assert_eq!(
        ram(metrics).await,
        Ram {
            fills: 3,
            ..validated
        }
    );
    batch_exact(&channel, &b).await;
    let admitted = ram(metrics).await;
    assert_eq!(
        admitted,
        Ram {
            bytes: b.bytes.len(),
            fills: 4,
            evictions: 1,
            ..validated
        }
    );

    let presence = || api::FindMissingBlobsRequest {
        blob_digests: vec![b.digest.clone()],
        ..Default::default()
    };
    let mut cas = Cas::new(channel.clone());
    assert!(
        timeout(WAIT, cas.find_missing_blobs(request(presence())))
            .await
            .unwrap()
            .unwrap()
            .into_inner()
            .missing_blob_digests
            .is_empty()
    );

    // Eliminate all origin reads as an explanation for successful cache hits.
    for mut owner in owners {
        assert!(owner.terminate(STOP).unwrap().status.success());
    }
    batch_exact(&channel, &b).await;
    assert_eq!(stream(&channel, b.read(0, 0), &b.bytes).await, Code::Ok);
    let after = ram(metrics).await;
    assert_eq!(
        after,
        Ram {
            hits: admitted.hits + 2,
            ..admitted
        }
    );

    assert_eq!(
        timeout(WAIT, cas.find_missing_blobs(request(presence())))
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Code::Unavailable
    );

    let evicted = batch(
        &channel,
        api::BatchReadBlobsRequest {
            digests: vec![a.digest.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let [item] = evicted.as_slice() else {
        panic!("expected one failed batch item");
    };
    check_item(item, &a.digest, Code::Unavailable, &[]);

    drop((cas, channel));
    assert!(router.terminate(STOP).unwrap().status.success());
}
