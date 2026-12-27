//! Metadata requests through a real fixed-roster large edge.
use super::{large_fixture::*, *};
use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::future::Future;
use tonic::{Request, Response, Status, transport::Channel};
use wire::google::bytestream::{QueryWriteStatusRequest, byte_stream_client::ByteStreamClient};

type CasClient = api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>;

const BATCH: i64 = 3 << 20;
const LIMIT: i64 = 128 << 20;
const STORED_SIZE: usize = (16 << 20) + 1;
const WIRE_WAIT: Duration = Duration::from_secs(10);

fn open_large(dir: &Path) -> Store {
    Store::open_large(dir, 129 << 20, 1024, 4096, true).expect("prepared large store")
}

fn seed_large(root: &TestRoot, dirs: &[PathBuf; 2]) -> (api::Digest, usize) {
    const ZEROS: &[u8] = &[0; 64 << 10];
    let mut hash = Sha256::new();
    for offset in (0..STORED_SIZE).step_by(ZEROS.len()) {
        hash.update(&ZEROS[..(STORED_SIZE - offset).min(ZEROS.len())]);
    }
    let hash = hash.finalize();
    let slot = usize::from(hash[0] & 1);
    let key = api::Digest {
        hash: format!("{hash:x}"),
        size_bytes: STORED_SIZE as i64,
    };
    // Seed via a sparse input and the real admission path, without a large
    // client buffer or a duplicate end-to-end upload test.
    let path = root.path().join("zero-source");
    let source = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    source.set_len(STORED_SIZE as u64).unwrap();
    open_large(&dirs[slot])
        .put_large(hash.into(), STORED_SIZE as u64, source)
        .unwrap();
    std::fs::remove_file(path).unwrap();
    (key, slot)
}

fn declared(prefix: &str, size_bytes: i64) -> api::Digest {
    api::Digest {
        hash: prefix.repeat(32),
        size_bytes,
    }
}

fn clients(edge: &Service) -> (CasClient, ByteStreamClient<Channel>) {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", edge.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect_lazy();
    (
        CasClient::new(channel.clone()),
        ByteStreamClient::new(channel),
    )
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(WIRE_WAIT);
    request
}

async fn rpc<T>(call: impl Future<Output = Result<Response<T>, Status>>) -> Result<T, Status> {
    timeout(WIRE_WAIT + Duration::from_secs(1), call)
        .await
        .expect("large presence RPC deadline")
        .map(Response::into_inner)
}

async fn missing(cas: &mut CasClient, keys: &[api::Digest]) -> Result<Vec<api::Digest>, Status> {
    let response = rpc(
        cas.find_missing_blobs(request(api::FindMissingBlobsRequest {
            blob_digests: keys.to_vec(),
            digest_function: 1,
            ..Default::default()
        })),
    )
    .await?;
    Ok(response.missing_blob_digests)
}

async fn upload_status(stream: &mut ByteStreamClient<Channel>, key: &api::Digest, expected: Code) {
    let response = rpc(stream.query_write_status(request(QueryWriteStatusRequest {
        resource_name: format!("uploads/presence/blobs/{}/{}", key.hash, key.size_bytes),
    })))
    .await;
    if expected == Code::Ok {
        let proof = response.expect("committed object status");
        assert!(proof.complete);
        assert_eq!(proof.committed_size, key.size_bytes);
    } else {
        assert_eq!(response.unwrap_err().code(), expected, "{key:?}");
    }
}

async fn batch_bounds(cas: &mut CasClient) {
    // Neither shard alone exceeds the unary budget. Only the declarations
    // are sent, so the over-budget update cannot allocate a large body.
    let first = declared("02", 2 << 20);
    let second = declared("03", BATCH - first.size_bytes);
    let read = |digests| {
        request(api::BatchReadBlobsRequest {
            digests,
            digest_function: 1,
            ..Default::default()
        })
    };
    let exact = vec![first.clone(), second.clone()];
    let reply = rpc(cas.batch_read_blobs(read(exact.clone())))
        .await
        .unwrap();
    assert_eq!(reply.responses.len(), exact.len());
    for (item, key) in reply.responses.into_iter().zip(exact) {
        assert_eq!(item.digest, Some(key));
        assert_eq!(item.status.unwrap().code, Code::NotFound as i32);
        assert!(item.data.is_empty());
    }
    let over = vec![
        first,
        api::Digest {
            size_bytes: second.size_bytes + 1,
            ..second
        },
    ];
    assert_eq!(
        rpc(cas.batch_read_blobs(read(over.clone())))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let update = api::BatchUpdateBlobsRequest {
        requests: over
            .into_iter()
            .map(|key| api::batch_update_blobs_request::Request {
                digest: Some(key),
                ..Default::default()
            })
            .collect(),
        digest_function: 1,
        ..Default::default()
    };
    assert_eq!(
        rpc(cas.batch_update_blobs(request(update)))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let dirs = ["cas-a", "cas-b"].map(|name| root.store(name).unwrap());
    let cas_pins = dirs.each_ref().map(|dir| prepare_large(dir));
    let ac_pins = ["ac-a", "ac-b"].map(|name| prepare(&root.store(name).unwrap()));
    let [cas_a, cas_b, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let ports = [&cas_a, &cas_b].map(|socket| socket.local_addr().unwrap().port());
    // These requests use CAS only. Keep the unused action sockets reserved
    // and let the edge construct its normal lazy action channels.
    let ac_ports = [&ac_a, &ac_b].map(|socket| socket.local_addr().unwrap().port());
    let (large, lost_slot) = seed_large(&root, &dirs);
    let small_data = on_slot((1 - lost_slot) as u16, |n| {
        format!("small owner {n}").into_bytes()
    });
    let small = digest(&small_data);
    open_large(&dirs[1 - lost_slot])
        .put(Sha256::digest(&small_data).into(), &small_data)
        .unwrap();
    let mut owners = [
        Some(large_owner(&root, &dirs[0], restart_ports::release(cas_a))),
        Some(large_owner(&root, &dirs[1], restart_ports::release(cas_b))),
    ];
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(member_list(ports, &cas_pins))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    let start_edge = || {
        root.start(edge_command(&layout, Some(&spool)), START)
            .unwrap()
    };
    let edge = start_edge();
    let (mut cas, mut stream) = clients(&edge);
    let at_limit = declared("04", LIMIT);
    let over_limit = declared("04", LIMIT + 1);
    let keys = [large.clone(), small.clone(), at_limit.clone()];
    assert_eq!(
        missing(&mut cas, &keys).await.unwrap(),
        std::slice::from_ref(&at_limit)
    );
    assert_eq!(
        missing(&mut cas, &[small.clone(), over_limit.clone()])
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    upload_status(&mut stream, &large, Code::Ok).await;
    upload_status(&mut stream, &small, Code::Ok).await;
    upload_status(&mut stream, &at_limit, Code::NotFound).await;
    upload_status(&mut stream, &over_limit, Code::InvalidArgument).await;
    batch_bounds(&mut cas).await;
    drop((cas, stream));
    stop(edge);
    lose(owners[lost_slot].take().unwrap()).await;

    // A fresh edge sees an opening disconnect, so only that shard's
    // preexisting digest becomes missing.
    let edge = start_edge();
    let (mut cas, mut stream) = clients(&edge);
    assert_eq!(
        missing(&mut cas, &keys).await.unwrap(),
        [large.clone(), at_limit]
    );
    upload_status(&mut stream, &large, Code::NotFound).await;
    upload_status(&mut stream, &small, Code::Ok).await;
    drop((cas, stream));
    stop(edge);
    stop(owners[1 - lost_slot].take().unwrap());
    assert_empty(&spool);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_large_presence_and_upload_status_keep_their_own_limits() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("large presence fixture deadline");
}
