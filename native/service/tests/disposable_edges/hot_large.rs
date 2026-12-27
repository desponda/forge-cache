//! Fixed large edges may retain small verified data, never spooled objects.
use super::{large_fixture::*, *};
use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::fs;
use tonic::{Request, transport::Endpoint};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};

const LARGE_SIZE: u64 = (16 << 20) + 1;
const LARGE_READ: Duration = Duration::from_secs(30);

fn sparse_fixture(root: &TestRoot, dir: &Path) -> api::Digest {
    let block = [0; 64 << 10];
    let mut hash = Sha256::new();
    for _ in 0..LARGE_SIZE / block.len() as u64 {
        hash.update(block);
    }
    hash.update(&block[..(LARGE_SIZE % block.len() as u64) as usize]);
    let key = hash.finalize();
    let path = root.path().join("sparse-input");
    let source = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    source.set_len(LARGE_SIZE).unwrap();
    Store::open_large(dir, 129 << 20, 1024, 4096, true)
        .unwrap()
        .put_large(key.into(), LARGE_SIZE, source)
        .unwrap();
    fs::remove_file(path).unwrap();
    api::Digest {
        hash: format!("{key:x}"),
        size_bytes: LARGE_SIZE as i64,
    }
}

async fn read_large(edge: &Service, key: &api::Digest, expected: Code) {
    let channel = Endpoint::from_shared(format!("http://{}", edge.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect_lazy();
    let mut stream = ByteStreamClient::new(channel).max_decoding_message_size((64 << 10) + 32);
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", key.hash, key.size_bytes),
        ..Default::default()
    });
    request.set_timeout(LARGE_READ);
    timeout(LARGE_READ, async {
        let response = stream.read(request).await;
        if expected != Code::Ok {
            assert_eq!(response.unwrap_err().code(), expected);
            return;
        }

        let mut body = response.unwrap().into_inner();
        let mut received = 0;
        let mut hash = Sha256::new();
        while let Some(frame) = body.message().await.expect("complete large read") {
            assert!(!frame.data.is_empty());
            received += frame.data.len() as u64;
            assert!(received <= LARGE_SIZE);
            hash.update(&frame.data);
        }
        assert_eq!(received, LARGE_SIZE);
        assert_eq!(format!("{:x}", hash.finalize()), key.hash);
    })
    .await
    .expect("large read deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_large_edge_retains_small_reads_but_not_spooled_objects() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("fixed large edge RAM fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let [owner_dir, a, b, spool] =
        ["large", "ac-a", "ac-b", "spool"].map(|name| root.store(name).unwrap());
    let spool = spool.canonicalize().unwrap();
    let pin = prepare_large(&owner_dir);
    let action_pins = [&a, &b].map(|dir| prepare(dir));
    let [socket, left, right] = restart_ports::reserve().unwrap();
    let action_ports = [&left, &right].map(|socket| socket.local_addr().unwrap().port());
    let large = sparse_fixture(&root, &owner_dir);
    let owner = large_owner(&root, &owner_dir, restart_ports::release(socket));
    let layout = root.path().join("large.layout");
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(format!("{}={pin}", owner.ready.address.port()))
            .arg(member_list(action_ports, &action_pins)),
    );
    let start = || {
        let mut cmd = edge_command(&layout, Some(&spool));
        // Both payloads would fit together if the per-object limit were lost.
        cmd.env("FORGE_FRONTEND_RAM_BYTES", (32 << 20).to_string())
            .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit");
        root.start(cmd, START).expect("fixed large edge with RAM")
    };
    let hot = start();
    let small = Blob::new(b"small verified payload on a dedicated large owner");
    let client = Client::new(&hot);
    client.put(&[&small]).await;
    client.missing(&[&small], &[]).await;
    client.stream(&small, 0, 0, Code::Ok).await;
    client.read(&[&small], &[Code::Ok]).await;
    for _ in 0..2 {
        read_large(&hot, &large, Code::Ok).await;
    }

    lose(owner).await;
    // The authority path must observe the outage even while the bytes are hot.
    client.ready_for(&[&small], &[&small]).await;
    assert_eq!(
        client.query(&small).await.unwrap_err().code(),
        Code::NotFound
    );
    client.stream(&small, 3, 11, Code::Ok).await;
    client.read(&[&small], &[Code::Ok]).await;
    read_large(&hot, &large, Code::NotFound).await;
    drop(client);
    stop(hot);
    assert_empty(&spool);

    let cold = start();
    Client::new(&cold).read(&[&small], &[Code::NotFound]).await;
    stop(cold);
    assert_empty(&spool);
}
