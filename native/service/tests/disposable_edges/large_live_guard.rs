//! Restart an active large edge with fenced scratch and changing owner evidence.
use super::{large_fixture::*, *};
use forge_service::store::Store;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{fs, os::unix::fs::FileExt as _};
use tonic::{Request, transport::Endpoint};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};

const SIZE: u64 = (16 << 20) + 1;
const TRANSFER: Duration = Duration::from_secs(30);

fn live_edge(map: &Path, state: &Path, spool: Option<&Path>) -> Command {
    let mut command = fleet_command("edge", map, state);
    command.arg("0");
    if let Some(path) = spool {
        command.arg("--spool").arg(path);
    }
    command
}

fn inventory_owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = command();
    command
        .arg(dir)
        .arg(port.to_string())
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1");
    let service = root.start(command, START).expect("strict large owner");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn seed(root: &TestRoot, dir: &Path, last: u8) -> api::Digest {
    let mut hash = Sha256::new();
    for _ in 0..(SIZE >> 16) {
        hash.update([0; 64 << 10]);
    }
    hash.update([last]);
    let key: [u8; 32] = hash.finalize().into();
    let placement = placement_oracle::Placement::initial(1)
        .unwrap()
        .append(1)
        .unwrap();
    assert_eq!(placement.route(&key), 1, "fixture digest must move");
    let path = root.path().join("sparse-fixture");
    let source = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    source.set_len(SIZE).unwrap();
    source.write_all_at(&[last], SIZE - 1).unwrap();
    Store::open_large(dir, 129 << 20, 1024, 4096, true)
        .unwrap()
        .put_large(key, SIZE, source)
        .unwrap();
    fs::remove_file(path).unwrap();
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: SIZE as i64,
    }
}

async fn range(edge: &Service, key: &api::Digest, expected: Result<u8, Code>) {
    let channel = Endpoint::from_shared(format!("http://{}", edge.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect_lazy();
    let mut wire = ByteStreamClient::new(channel);
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", key.hash, key.size_bytes),
        read_offset: key.size_bytes - 2,
        read_limit: 2,
    });
    request.set_timeout(TRANSFER);
    timeout(TRANSFER, async {
        let response = wire.read(request).await;
        match expected {
            Err(code) => {
                assert_eq!(
                    response.unwrap_err().code(),
                    code,
                    "expected opening refusal"
                );
            }
            Ok(last) => {
                let mut body = response.unwrap().into_inner();
                let mut bytes = Vec::with_capacity(2);
                while let Some(frame) = body.message().await.unwrap() {
                    assert!(!frame.data.is_empty() && bytes.len() + frame.data.len() <= 2);
                    bytes.extend_from_slice(&frame.data);
                }
                assert_eq!(bytes, [0, last]);
            }
        }
    })
    .await
    .expect("large restart range deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_live_restart_fences_wrong_spool_and_owner_then_recovers() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("large live guard deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("large.layout");
    let state = root.path().join("live-state");
    let [
        base_dir,
        added_dir,
        foreign_dir,
        standard_dir,
        a,
        b,
        spool,
        occupied,
    ] = [
        "base", "added", "foreign", "standard", "ac-a", "ac-b", "spool", "occupied",
    ]
    .map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let base_pin = prepare_large(&base_dir);
    let added_pin = prepare_large(&added_dir);
    assert_ne!(prepare_large(&foreign_dir), added_pin);
    prepare(&standard_dir);
    let pins = [&a, &b].map(|dir| prepare(dir));
    let [base_socket, added_socket, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let action_ports = [&ac_a, &ac_b].map(|socket| socket.local_addr().unwrap().port());
    let old_only = seed(&root, &base_dir, 1);
    let base = inventory_owner(&root, &base_dir, restart_ports::release(base_socket));
    let port = restart_ports::release(added_socket);
    let added = inventory_owner(&root, &added_dir, port);
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(format!("{}={base_pin}", base.ready.address.port()))
            .arg(member_list(action_ports, &pins)),
    );
    setup(&mut fleet_command("init", &map, &state));
    let prepared: Value = serde_json::from_str(&setup(
        fleet_command("prepare", &map, &state).arg(format!("{port}={added_pin}")),
    ))
    .unwrap();
    assert_eq!(prepared["phase"], "prepared");
    let stage = prepared["stage_sha256"].as_str().unwrap();
    let active = setup(fleet_command("activate", &map, &state).arg(stage));
    assert_eq!(
        serde_json::from_str::<Value>(&active).unwrap()["phase"],
        "active"
    );

    // Change only the owner's availability or identity, and use a cold edge
    // in each case. The original store keeps an exact historical moved copy.
    stop(added);
    let added_only = seed(&root, &added_dir, 2);
    let sentinel = occupied.join("keep");
    fs::write(&sentinel, b"prior data").unwrap();
    refused(&mut live_edge(&map, &state, None));
    refused(&mut live_edge(&map, &state, Some(&occupied)));
    assert_eq!(fs::read(&sentinel).unwrap(), b"prior data");

    let start = || {
        root.start(live_edge(&map, &state, Some(&spool)), START)
            .expect("strict large live edge on private spool")
    };
    let no_owner = start();
    range(&no_owner, &old_only, Ok(1)).await;
    range(&no_owner, &added_only, Err(Code::NotFound)).await;
    stop(no_owner);

    let standard = owner(&root, &standard_dir, port);
    let edge = start();
    range(&edge, &old_only, Err(Code::Unavailable)).await;
    stop(edge);
    stop(standard);

    let foreign = inventory_owner(&root, &foreign_dir, port);
    let edge = start();
    range(&edge, &old_only, Err(Code::Unavailable)).await;
    stop(edge);
    stop(foreign);

    let recovered = inventory_owner(&root, &added_dir, port);
    let edge = start();
    range(&edge, &old_only, Ok(1)).await;
    range(&edge, &added_only, Ok(2)).await;
    stop(edge);
    assert_empty(&spool);
    assert_eq!(setup(&mut fleet_command("status", &map, &state)), active);
    stop(recovered);
    stop(base);
}
