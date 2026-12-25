//! Preserve independent batch receipts across a shared catalog abort.

use super::*;
use api::{
    BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, batch_update_blobs_request::Request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use tokio::sync::Barrier;

type Client = ContentAddressableStorageClient<Channel>;

// All three keys move in the first equal-weight append. The ranks of LEFT
// and RIGHT are 0xc0f4bd9c3e3f1203 and 0xb5135aeada528144, above the retained
// cutoff 0x7fd2c2974b93e396. MOVING is the shared key from the parent fixture.
const LEFT: &[u8] = b"missing-current-1";
const RIGHT: &[u8] = b"concurrent-move-b";
const REJECTED: &[u8] = b"client-intended";

#[derive(Clone, Copy)]
enum Item {
    Valid(&'static [u8]),
    Invalid {
        key: &'static [u8],
        wrong_bytes: &'static [u8],
    },
}

impl Item {
    fn digest(self) -> api::Digest {
        match self {
            Self::Valid(bytes) | Self::Invalid { key: bytes, .. } => api_digest(bytes),
        }
    }

    fn request(self) -> Request {
        let data = match self {
            Self::Valid(bytes) => bytes,
            Self::Invalid { key, wrong_bytes } => {
                assert_ne!(key, wrong_bytes);
                assert_eq!(key.len(), wrong_bytes.len());
                wrong_bytes
            }
        };
        Request {
            digest: Some(self.digest()),
            data: data.to_vec(),
            ..Default::default()
        }
    }
}

const BATCHES: [[Item; 4]; 2] = [
    [
        Item::Valid(LEFT),
        Item::Invalid {
            key: REJECTED,
            wrong_bytes: b"client-rejected",
        },
        Item::Valid(MOVING),
        Item::Valid(LEFT),
    ],
    [
        Item::Invalid {
            key: MOVING,
            wrong_bytes: b"after-prepare-X",
        },
        Item::Valid(MOVING),
        Item::Valid(RIGHT),
        Item::Valid(MOVING),
    ],
];

async fn submit(client: &mut Client, items: &[Item]) -> Result<BatchUpdateBlobsResponse, Status> {
    timeout(
        START,
        client.batch_update_blobs(BatchUpdateBlobsRequest {
            requests: items.iter().map(|item| item.request()).collect(),
            digest_function: 1,
            ..Default::default()
        }),
    )
    .await
    .expect("bounded batch upload")
    .map(Response::into_inner)
}

// Validate every response position and check initial acknowledgements before
// a retry can make a previously lost object readable.
async fn check_reply(
    items: &[Item],
    result: Result<BatchUpdateBlobsResponse, Status>,
    opposite: SocketAddrV4,
    can_retry: bool,
) -> bool {
    let reply = match result {
        Ok(reply) => reply,
        Err(error) if can_retry && error.code() == Code::Unavailable => return true,
        Err(error) => panic!("batch upload failed: {error}"),
    };
    assert_eq!(reply.responses.len(), items.len());
    let mut retry = false;
    for (position, (&item, reply)) in items.iter().zip(reply.responses).enumerate() {
        assert_eq!(reply.digest, Some(item.digest()), "position {position}");
        let status = reply.status.as_ref().map_or(0, |status| status.code);
        match item {
            Item::Invalid { .. } => {
                assert_eq!(status, Code::InvalidArgument as i32, "position {position}");
            }
            Item::Valid(bytes) if status == Code::Ok as i32 => {
                assert_blob(opposite, bytes, Code::Ok).await;
            }
            Item::Valid(_) if can_retry && status == Code::Unavailable as i32 => retry = true,
            Item::Valid(_) => panic!("position {position} was not acknowledged: {reply:?}"),
        }
    }
    retry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_moving_batches_preserve_positions_and_abort_once() {
    let mut fixture = Fixture::start().await;
    let [a, b] = fixture
        .routers
        .each_ref()
        .map(|router| router.ready.address);
    let (mut first, mut second) = timeout(START, async {
        tokio::join!(
            Client::connect(format!("http://{a}")),
            Client::connect(format!("http://{b}"))
        )
    })
    .await
    .map(|(first, second)| (first.unwrap(), second.unwrap()))
    .expect("connect both writers");
    let prepared = fixture.prepare();
    assert_eq!(prepared["aborts"], 0);
    assert_eq!(prepared["objects"], 1);
    fixture.stop_target(1);

    // Start both requests on ready connections with no ordering assumption
    // about which router reaches the conditional abort first.
    let gate = Barrier::new(2);
    let (one, two) = tokio::join!(
        async {
            gate.wait().await;
            submit(&mut first, &BATCHES[0]).await
        },
        async {
            gate.wait().await;
            submit(&mut second, &BATCHES[1]).await
        }
    );
    let retry_first = check_reply(&BATCHES[0], one, b, true).await;
    let retry_second = check_reply(&BATCHES[1], two, a, true).await;

    let abort = fixture.status();
    assert_eq!(abort["state"], "active");
    assert_eq!(abort["aborts"], 1);
    assert!(abort["revision"].as_i64().unwrap() > prepared["revision"].as_i64().unwrap());
    if retry_first {
        assert!(!check_reply(&BATCHES[0], submit(&mut first, &BATCHES[0]).await, b, false).await);
    }
    if retry_second {
        assert!(
            !check_reply(
                &BATCHES[1],
                submit(&mut second, &BATCHES[1]).await,
                a,
                false
            )
            .await
        );
    }

    let mut expected = prepared;
    expected["revision"] = abort["revision"].clone();
    expected["state"] = Value::from("active");
    expected["aborts"] = Value::from(1);
    expected["objects"] = Value::from(4);
    for field in ["destination", "weight", "worker_revision"] {
        expected[field] = Value::Null;
    }
    assert_eq!(fixture.status(), expected);
    let owners = fixture.groups[0].map(|port| SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
    for address in [a, b].into_iter().chain(owners) {
        for bytes in [LEFT, MOVING, RIGHT] {
            assert_blob(address, bytes, Code::Ok).await;
        }
        assert_blob(address, REJECTED, Code::NotFound).await;
    }
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), expected);
    fixture.shutdown().await;
}
