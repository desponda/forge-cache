//! Strict publication of an action with a streamed large dependency.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, net::SocketAddrV4, os::unix::fs::FileExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(35);
const FRAME: usize = 32 << 10;
const PREFIX: usize = 16 << 20;
const SIZE: i64 = (PREFIX + 1) as i64;
const REPEATED: u8 = 0x59;
const TAIL: u8 = 0xab;
type Actions = api::action_cache_client::ActionCacheClient<Channel>;

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command.env("FORGE_LARGE_BLOBS", "1");
    root.start(command, START)
        .expect("start dedicated large owner")
}

fn stop(mut service: Service) {
    let exit = service
        .terminate(START)
        .expect("reap large action fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn connect(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(START)
        .timeout(RPC)
        .connect()
        .await
        .expect("connect to large action fixture service")
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn dependency() -> api::Digest {
    let mut hash = Sha256::new();
    let frame = [REPEATED; FRAME];
    for _ in 0..PREFIX / FRAME {
        hash.update(frame.as_slice());
    }
    api::Digest {
        hash: format!("{:x}", hash.chain_update([TAIL]).finalize()),
        size_bytes: SIZE,
    }
}

async fn upload(channel: Channel, blob_name: &str) {
    let mut name = format!("uploads/large-action/{blob_name}");
    let frames = tokio_stream::iter((0..=PREFIX).step_by(FRAME).map(move |offset| {
        let finish = offset == PREFIX;
        WriteRequest {
            resource_name: if offset == 0 {
                std::mem::take(&mut name)
            } else {
                String::new()
            },
            write_offset: offset as i64,
            finish_write: finish,
            data: if finish {
                vec![TAIL]
            } else {
                vec![REPEATED; FRAME]
            },
        }
    }));
    let mut stream = ByteStreamClient::new(channel);
    let reply = timeout(RPC, stream.write(request(frames)))
        .await
        .expect("routed upload deadline")
        .expect("strict large upload acknowledged")
        .into_inner();
    assert_eq!(reply.committed_size, SIZE);
}

fn action_result(output: &api::Digest) -> api::ActionResult {
    api::ActionResult {
        exit_code: 17,
        // Four references exceed 64 MiB by sum. They require only one
        // verified dependency because all four refer to the same bytes.
        output_files: (0..3)
            .map(|i| api::OutputFile {
                path: format!("output-{i}.bin"),
                digest: Some(output.clone()),
                ..Default::default()
            })
            .collect(),
        stdout_digest: Some(output.clone()),
        ..Default::default()
    }
}

fn update(
    key: &api::Digest,
    result: &api::ActionResult,
) -> Request<api::UpdateActionResultRequest> {
    request(api::UpdateActionResultRequest {
        action_digest: Some(key.clone()),
        action_result: Some(result.clone()),
        digest_function: 1,
        ..Default::default()
    })
}

fn get(key: &api::Digest) -> Request<api::GetActionResultRequest> {
    request(api::GetActionResultRequest {
        action_digest: Some(key.clone()),
        digest_function: 1,
        ..Default::default()
    })
}

fn corrupt_first_chunk(dir: &Path) {
    // The dependency was the first write to every disposable owner. Change
    // a byte well outside the tail range used to confirm the damage.
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .expect("open stopped fixture payload");
    let mut original = [0];
    file.read_exact_at(&mut original, 0).unwrap();
    assert_eq!(original, [REPEATED]);
    file.write_all_at(&[REPEATED ^ 1], 0).unwrap();
    file.sync_data().unwrap();
}

async fn assert_damaged(owner: &Service, blob_name: &str) {
    let mut client = ByteStreamClient::new(connect(owner.ready.address).await);
    let error = timeout(RPC, async {
        let result = client
            .read(request(ReadRequest {
                resource_name: blob_name.to_owned(),
                read_offset: SIZE - 1,
                read_limit: 1,
            }))
            .await;
        match result {
            Err(error) => error,
            Ok(reply) => reply
                .into_inner()
                .message()
                .await
                .expect_err("damaged replica must refuse before sending data"),
        }
    })
    .await
    .expect("corruption witness deadline");
    assert_eq!(error.code(), Code::DataLoss, "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_large_replica_integrity_fences_action_publication() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|slot| root.store(&format!("owner-{slot}")).unwrap());
    let owners = dirs.each_ref().map(|dir| owner(&root, dir, 0));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut command = root.router(&authority, 0, &[ports]);
    command.env("FORGE_CLUSTER_SPOOL_DIR", &spool);
    let router = root
        .start(command, START)
        .expect("start strict large authority");

    let output = dependency();
    let blob_name = format!("blobs/{}/{}", output.hash, output.size_bytes);
    let action = digest(b"large cluster action");
    let absent = digest(b"never published large cluster action");
    let original = action_result(&output);
    let channel = connect(router.ready.address).await;
    upload(channel.clone(), &blob_name).await;
    let mut actions = Actions::new(channel.clone());
    assert_eq!(
        actions
            .update_action_result(update(&action, &original))
            .await
            .unwrap()
            .into_inner(),
        original
    );
    assert_eq!(
        actions
            .get_action_result(get(&action))
            .await
            .unwrap()
            .into_inner(),
        original
    );

    // Damage the last member so a strict publication must look beyond two
    // verified copies. The other owners and the authority remain running.
    let [first, second, last] = owners;
    stop(last);
    corrupt_first_chunk(&dirs[2]);
    let last = owner(&root, &dirs[2], ports[2]);
    assert_damaged(&last, &blob_name).await;
    let indexed = ByteStreamClient::new(channel)
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: format!("uploads/large-action/{blob_name}"),
        }))
        .await
        .expect("all three owners still report the indexed upload")
        .into_inner();
    assert_eq!((indexed.complete, indexed.committed_size), (true, SIZE));

    let replacement = api::ActionResult {
        exit_code: 29,
        ..original.clone()
    };
    for key in [&action, &absent] {
        let error = actions
            .update_action_result(update(key, &replacement))
            .await
            .expect_err("strict action publication must verify all replicas");
        assert_eq!(error.code(), Code::DataLoss, "{error}");
    }
    assert_eq!(
        actions
            .get_action_result(get(&action))
            .await
            .unwrap()
            .into_inner(),
        original
    );
    let error = actions
        .get_action_result(get(&absent))
        .await
        .expect_err("failed publication must leave no new action");
    assert_eq!(error.code(), Code::NotFound, "{error}");

    drop(actions);
    stop(router);
    [first, second, last].into_iter().for_each(stop);
}
