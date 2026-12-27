//! Dashboard coverage against exact, independently seeded large-owner stores.
use super::*;
use crate::restart_ports::{release, reserve};
use hyper::Method;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use wire::forge::migration::v1::{CapacityRequest, migration_client::MigrationClient};

const MARKER: &str = "x-forge-large-inventory-v1";
const CHUNK: usize = 256 << 10;
const SMALL_COUNT: usize = 32;
const LIMITS: [[usize; 3]; 3] = [
    [32 << 20, 64, 4096],
    [24 << 20, 48, 2048],
    [40 << 20, 80, 512],
];
// Byte 7 has no interior CDC cut. The full chunks share one physical extent.
// The short tail has its own extent, but all manifest occurrences cost parts.
const PARENT_PARTS: usize = DEFAULT_SIZE.div_ceil(CHUNK);
const PARENT_STORED: usize = CHUNK + DEFAULT_SIZE % CHUNK;

fn launch_owner(
    root: &TestRoot,
    dir: &Path,
    port: u16,
    slot: usize,
    inventory: bool,
    strict: bool,
) -> Service {
    let [bytes, objects, parts] = LIMITS[slot];
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", if inventory { "1" } else { "0" })
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        )
        .env("FORGE_MAX_BYTES", bytes.to_string())
        .env("FORGE_MAX_OBJECTS", objects.to_string())
        .env("FORGE_MAX_PARTS", parts.to_string());
    root.start(command, START).expect("large inventory owner")
}

async fn get(address: SocketAddrV4, path: &str) -> Value {
    let reply = http::request(address, Method::GET, path, &[]).await;
    assert_eq!(reply.status, 200, "{path}: {}", reply.body);
    assert_eq!(reply.headers["content-type"], "application/json");
    serde_json::from_str(&reply.body).expect("dashboard JSON")
}

fn quota(limit: usize, used: usize) -> Value {
    json!({
        "limit":limit.to_string(), "used":used.to_string(), "remaining":(limit-used).to_string()
    })
}

fn used(slot: usize) -> [usize; 3] {
    let extra = if slot == 0 { SMALL_COUNT } else { 0 };
    [PARENT_STORED + extra * 4, 1 + extra, PARENT_PARTS + extra]
}

fn check_capacity(report: &Value, dirs: &[impl AsRef<Path>; 3], missing: Option<(usize, &str)>) {
    assert_eq!(report["generation"], 1);
    assert_eq!(report["complete"], missing.is_none());
    let groups = report["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["group"], 0);
    let rows = groups[0]["owners"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for (slot, row) in rows.iter().enumerate() {
        assert_eq!(row["slot"], slot);
        if let Some((failed, status)) = missing
            && slot == failed
        {
            if status == "offline" {
                assert!(
                    matches!(
                        row["status"].as_str(),
                        Some("timeout" | "transport_error" | "rpc_error")
                    ),
                    "{row}"
                );
            } else {
                assert_eq!(row["status"], status);
            }
            assert_eq!(row.get("capacity"), Some(&Value::Null));
            continue;
        }
        assert_eq!(row["status"], "ok");
        let capacity = &row["capacity"];
        let [bytes, objects, parts] = used(slot);
        let [byte_limit, object_limit, part_limit] = LIMITS[slot];
        assert_eq!(capacity["bytes"], quota(byte_limit, bytes));
        assert_eq!(capacity["objects"], quota(object_limit, objects));
        assert_eq!(capacity["parts"], quota(part_limit, parts));
        assert_eq!(capacity["committed_end_bytes"], bytes.to_string());
        assert_eq!(capacity["reserved_tail_bytes"], "0");
        assert_eq!(capacity["action_result_bytes"], "0");
        assert_eq!(capacity["segment_writable"], true);
        assert_eq!(capacity["payload_file_bytes"], bytes.to_string());
        for (field, name) in [
            ("payload_file_bytes", "payload.v1.seg"),
            ("index_file_bytes", "index.large.v1.redb"),
        ] {
            let file = fs::metadata(dirs[slot].as_ref().join(name)).unwrap();
            assert_eq!(capacity[field], file.len().to_string(), "{field}");
        }
    }
    let headroom = missing.map_or_else(
        || {
            json!({
                "bytes": (LIMITS[1][0] - used(1)[0]).to_string(),
                "objects": (LIMITS[0][1] - used(0)[1]).to_string(),
                "parts": (LIMITS[2][2] - used(2)[2]).to_string()
            })
        },
        |_| Value::Null,
    );
    assert_eq!(groups[0].get("quota_headroom"), Some(&headroom));
}

async fn check_pages(address: SocketAddrV4, model: &[api::Digest], available: [bool; 3]) {
    let mut path = "/api/cluster?group=0".to_owned();
    for (index, expected) in model.chunks(SMALL_COUNT).enumerate() {
        let page = get(address, &path).await;
        assert_eq!(page["generation"], 1);
        assert_eq!(page["group"], 0);
        assert_eq!(page["groups"], 1);
        assert_eq!(page["complete"], available == [true; 3]);
        assert_eq!(page["available"], json!(available));
        let rows = page["rows"].as_array().unwrap();
        assert_eq!(rows.len(), expected.len());
        for (row, digest) in rows.iter().zip(expected) {
            let copies: [Option<bool>; 3] = std::array::from_fn(|slot| {
                available[slot].then_some(slot == 0 || digest.size_bytes > BOUNDARY as i64)
            });
            assert_eq!(row["hash"], digest.hash);
            assert_eq!(row["size"], digest.size_bytes);
            assert_eq!(row["assigned_group"], 0);
            assert_eq!(row["copies"], json!(copies));
        }
        if index == 0 {
            let cursor = &expected.last().unwrap().hash;
            assert_eq!(page["next"], cursor.as_str());
            path = format!("/api/cluster?group=0&after={cursor}");
        } else {
            assert_eq!(page.get("next"), Some(&Value::Null));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_dashboard_reports_pinned_capacity_inventory_and_partial_visibility() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("large dashboard fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let [third_port] = reserve::<1>().expect("reserve restarting owner port");
    let first = launch_owner(&root, &dirs[0], 0, 0, true, false);
    let second = launch_owner(&root, &dirs[1], 0, 1, true, false);
    let third = launch_owner(&root, &dirs[2], release(third_port), 2, true, false);
    let owners = [&first, &second, &third].map(|child| child.ready.address);
    let ports = owners.map(|address| address.port());
    let actions = root.path().join("authority");
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let mut command = root.router(&actions, 0, &[ports]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_CLUSTER_SPOOL_DIR", &spool)
        .env("FORGE_CLUSTER_DASHBOARD", "1");
    let Err(error) = root.start(command, START) else {
        panic!("large dashboard started without an inventory listener");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("dashboard startup refusal must exit");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr
            .contains("FORGE_CLUSTER_DASHBOARD=1 requires FORGE_INVENTORY_PORT"),
        "{exit:?}"
    );
    assert!(!actions.exists());

    let actions = root.store("authority").unwrap();
    let mut command = root.router(&actions, 0, &[ports]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_CLUSTER_SPOOL_DIR", &spool)
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    let router = root.start(command, START).expect("start large dashboard");
    let address = router.ready.inventory.unwrap();

    let data = [7_u8; WRITE_FRAME];
    let mut hash = Sha256::new();
    for offset in (0..DEFAULT_SIZE).step_by(data.len()) {
        hash.update(&data[..data.len().min(DEFAULT_SIZE - offset)]);
    }
    let parent = api::Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: DEFAULT_SIZE as i64,
    };
    let blob = format!("blobs/{}/{}", parent.hash, parent.size_bytes);
    let upload =
        upload_frames(format!("uploads/dashboard/{blob}"), DEFAULT_SIZE).map(|mut frame| {
            frame.data.fill(7);
            frame
        });
    let mut routed = Streams::new(connect(router.ready.address).await);
    let reply = routed.write(request(upload, None)).await.unwrap();
    assert_eq!(reply.into_inner().committed_size, parent.size_bytes);
    drop(routed);
    assert_empty_spool(&spool);

    let mut model = vec![parent.clone()];
    let requests = (0..SMALL_COUNT as u32)
        .map(|id| {
            let data = id.to_le_bytes().to_vec();
            let digest = api::Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: 4,
            };
            model.push(digest.clone());
            api::batch_update_blobs_request::Request {
                digest: Some(digest),
                data,
                ..Default::default()
            }
        })
        .collect();
    let first_channel = connect(owners[0]).await;
    let pin = owner_pin(first_channel.clone(), None).await;
    let response = api::content_addressable_storage_client::ContentAddressableStorageClient::new(
        first_channel,
    )
    .batch_update_blobs(request(
        api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests,
            ..Default::default()
        },
        Some(&pin),
    ))
    .await
    .unwrap()
    .into_inner();
    assert_eq!(response.responses.len(), SMALL_COUNT);
    for (item, digest) in response.responses.into_iter().zip(&model[1..]) {
        assert_eq!(item.digest.as_ref(), Some(digest));
        assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    }
    model.sort_unstable_by(|a, b| a.hash.cmp(&b.hash));

    check_pages(address, &model, [true; 3]).await;
    let lookup = format!("/api/lookup?hash={}", parent.hash);
    let exact = get(address, &lookup).await;
    assert_eq!(exact["hash"], parent.hash);
    assert_eq!(exact["size"], parent.size_bytes);
    assert_eq!(exact["copies"], json!([true, true, true]));
    check_capacity(&get(address, "/api/capacity").await, &dirs, None);

    // A correctly typed pin cannot stand in for the inventory-profile marker.
    let channel = connect(owners[2]).await;
    let pin = owner_pin(channel.clone(), None).await;
    let mut direct = Streams::new(channel.clone()).max_decoding_message_size(READ_FRAME + 16);
    let mut body = direct
        .read(request(
            ReadRequest {
                resource_name: blob,
                read_offset: 0,
                read_limit: 0,
            },
            Some(&pin),
        ))
        .await
        .unwrap()
        .into_inner();
    let mut observed = 0;
    let mut digest = Sha256::new();
    while let Some(frame) = timeout(RPC, body.message()).await.unwrap().unwrap() {
        assert!(!frame.data.is_empty() && frame.data.len() <= READ_FRAME);
        assert!(frame.data.iter().all(|&byte| byte == 7));
        observed += frame.data.len();
        assert!(observed <= DEFAULT_SIZE);
        digest.update(frame.data);
    }
    assert_eq!(observed, DEFAULT_SIZE);
    assert_eq!(format!("{:x}", digest.finalize()), parent.hash);
    drop((body, direct));

    let mut migration = MigrationClient::new(channel);
    for marker in [None, Some("2")] {
        let mut query = request(CapacityRequest {}, Some(&pin));
        if let Some(value) = marker {
            query.metadata_mut().insert(MARKER, Pin::from_static(value));
        }
        let error = migration.get_capacity(query).await.unwrap_err();
        assert_eq!(
            (error.code(), error.message()),
            (Code::FailedPrecondition, "capacity profile mismatch")
        );
    }
    drop(migration);
    stop(third);

    check_pages(address, &model, [true, true, false]).await;
    let exact = get(address, &lookup).await;
    assert_eq!(exact["size"], parent.size_bytes);
    assert_eq!(exact["available"], json!([true, true, false]));
    assert_eq!(exact["copies"], json!([true, true, null]));
    check_capacity(
        &get(address, "/api/capacity").await,
        &dirs,
        Some((2, "offline")),
    );

    // The same enrolled store remains reachable without the opt-in, but its
    // absent capacity RPC must not be interpreted as a zero-usage owner.
    let third = launch_owner(&root, &dirs[2], ports[2], 2, false, true);
    owner_pin(connect(owners[2]).await, Some(&pin)).await;
    let capacity = timeout(Duration::from_secs(10), async {
        loop {
            let capacity = get(address, "/api/capacity").await;
            if capacity["groups"][0]["owners"][2]["status"] == "unsupported" {
                break capacity;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("reopened owner did not return the opt-out status");
    check_capacity(&capacity, &dirs, Some((2, "unsupported")));
    let reply = http::request(address, Method::GET, &lookup, &[]).await;
    assert_eq!(reply.status, 503);
    assert!(reply.body.is_empty());

    stop(router);
    let mut cli = std::process::Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cli.env_clear().arg("cluster-capacity").arg(&actions);
    let Err(error) = root.start(cli, START) else {
        panic!("standard capacity CLI accepted a large placement");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("wrong-profile CLI must exit");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr
            .contains("invalid placement revision or checksum"),
        "{exit:?}"
    );
    [first, second, third].into_iter().for_each(stop);
}
