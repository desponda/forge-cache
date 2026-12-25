//! Check per-item outcomes across concurrent writes to one bounded owner.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[path = "grouped_owner_pressure/duplicate.rs"]
mod duplicate;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{path::Path, sync::Arc, time::Duration};
use support::{Service, TestRoot};
use tokio::{sync::Barrier, task::JoinSet, time::timeout};
use tonic::{Code, Request, transport::Channel};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
    batch_update_blobs_request::Request as Update,
    content_addressable_storage_client::ContentAddressableStorageClient as CasClient,
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const UNIT: usize = 1024;
const CAPACITY: usize = 3 * UNIT;
const SEED: &[u8] = &[1; UNIT];
const LEFT: &[u8] = &[2; UNIT];
const RIGHT: &[u8] = &[3; UNIT];
const QUOTA: &[u8] = &[4; CAPACITY];
const UNPUBLISHED: &[u8] = &[5; UNIT];
const WRONG: &[u8] = &[6; UNIT];

#[derive(Clone, Copy)]
struct Item {
    declared: &'static [u8],
    body: &'static [u8],
    expected: Code,
}

impl Item {
    const fn exact(bytes: &'static [u8], expected: Code) -> Self {
        Self {
            declared: bytes,
            body: bytes,
            expected,
        }
    }

    const fn wrong(declared: &'static [u8]) -> Self {
        Self {
            declared,
            body: WRONG,
            expected: Code::InvalidArgument,
        }
    }

    fn input(self) -> Update {
        assert_eq!(self.declared.len(), self.body.len());
        Update {
            digest: Some(digest(self.declared)),
            data: self.body.to_vec(),
            ..Default::default()
        }
    }
}

const DUPLICATE: Item = Item::exact(SEED, Code::Ok);
const NEW_LEFT: Item = Item::exact(LEFT, Code::Ok);
const NEW_RIGHT: Item = Item::exact(RIGHT, Code::Ok);
const REFUSED: Item = Item::exact(QUOTA, Code::ResourceExhausted);
const BAD_LEFT: Item = Item::wrong(LEFT);
const BAD_MISSING: Item = Item::wrong(UNPUBLISHED);
// Each result is independent of arrival order. The seed leaves exactly
// enough space for both fresh keys and too little for the disjoint QUOTA key.
// The mixed batch also checks positions where valid and invalid inputs share
// a declared digest, and where the same success is returned twice.
const WAVE: [&[Item]; 7] = [
    &[NEW_LEFT],
    &[NEW_RIGHT],
    &[DUPLICATE],
    &[BAD_LEFT],
    &[BAD_MISSING],
    &[REFUSED],
    &[
        BAD_LEFT,
        REFUSED,
        DUPLICATE,
        NEW_LEFT,
        BAD_MISSING,
        NEW_RIGHT,
        NEW_LEFT,
    ],
];

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

fn start(root: &TestRoot, dir: &Path, strict: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command.env("FORGE_MAX_BYTES", CAPACITY.to_string());
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START)
        .expect("start bounded standard owner")
}

fn stop(mut service: Service) {
    let exit = service.terminate(RPC).expect("stop and reap owner");
    assert!(exit.status.success(), "{exit:?}");
}

async fn client(service: &Service) -> CasClient<Channel> {
    let address = service.ready.address;
    timeout(RPC, CasClient::connect(format!("http://{address}")))
        .await
        .expect("owner connection deadline")
        .expect("connect to owner")
}

async fn update(mut client: CasClient<Channel>, items: &[Item]) {
    let request = request(BatchUpdateBlobsRequest {
        requests: items.iter().copied().map(Item::input).collect(),
        digest_function: 1,
        ..Default::default()
    });
    let response = client
        .batch_update_blobs(request)
        .await
        .expect("per-item batch response");
    let replies = response.into_inner().responses;
    assert_eq!(replies.len(), items.len());
    for (position, (reply, item)) in replies.into_iter().zip(items).enumerate() {
        assert_eq!(
            reply.digest,
            Some(digest(item.declared)),
            "position {position}"
        );
        assert_eq!(
            reply.status.as_ref().map_or(0, |status| status.code),
            item.expected as i32,
            "position {position}: {reply:?}",
        );
    }
}

async fn verify(client: &mut CasClient<Channel>, published: bool) {
    let expected = [
        (UNPUBLISHED, false),
        (LEFT, published),
        (QUOTA, false),
        (RIGHT, published),
        (SEED, true),
        (WRONG, false),
    ];
    let response = client
        .batch_read_blobs(request(BatchReadBlobsRequest {
            digests: expected.iter().map(|(bytes, _)| digest(bytes)).collect(),
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .expect("read exact acknowledged inventory");
    let replies = response.into_inner().responses;
    assert_eq!(replies.len(), expected.len());
    for (reply, (bytes, present)) in replies.into_iter().zip(expected) {
        let code = if present { Code::Ok } else { Code::NotFound };
        assert_eq!(reply.digest, Some(digest(bytes)));
        assert_eq!(
            reply.status.as_ref().map_or(0, |status| status.code),
            code as i32
        );
        assert_eq!(reply.compressor, 0);
        assert_eq!(reply.data.as_ref(), if present { bytes } else { &[] });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_owner_replies_match_durable_contents_under_quota() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let owner = start(&root, &dir, false);
    let mut witness = client(&owner).await;
    update(witness.clone(), &[DUPLICATE]).await;
    verify(&mut witness, false).await;

    let gate = Arc::new(Barrier::new(WAVE.len() + 1));
    let mut callers = JoinSet::new();
    for items in WAVE {
        let channel = client(&owner).await;
        let gate = gate.clone();
        callers.spawn(async move {
            gate.wait().await;
            update(channel, items).await;
        });
    }
    timeout(RPC, async {
        gate.wait().await;
        while let Some(result) = callers.join_next().await {
            result.expect("concurrent owner RPC");
        }
    })
    .await
    .expect("all original RPCs must finish");
    verify(&mut witness, true).await;
    drop(witness);
    stop(owner);

    let reopened = start(&root, &dir, true);
    verify(&mut client(&reopened).await, true).await;
    stop(reopened);

    let store = Store::open_existing(&dir, CAPACITY as u64, 1024, 4096).unwrap();
    let inventory = store.inventory_summary().unwrap();
    assert_eq!((inventory.objects, inventory.chunks), (3, 3));
    assert_eq!(store.audit(None).unwrap().end, CAPACITY as u64);
}
