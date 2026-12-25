//! Run with cargo test --locked --offline --test readwidth in native/service.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use prost::bytes::Bytes;
use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet, spawn_blocking},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, Digest, GetCapabilitiesRequest,
    ServerCapabilities,
    batch_read_blobs_response::Response as Item,
    capabilities_server::{Capabilities, CapabilitiesServer},
    content_addressable_storage_client::ContentAddressableStorageClient,
    content_addressable_storage_server::{
        ContentAddressableStorage, ContentAddressableStorageServer,
    },
};
use wire::google::rpc;

const PIN: &str = "x-forge-static-replica-v1";
const START: Duration = Duration::from_secs(10);
const ARRIVAL: Duration = Duration::from_secs(3);
const RPC: Duration = Duration::from_secs(8);
const CLEANUP: Duration = Duration::from_secs(3);
const MEMBERS: usize = 3;
const GROUPS: usize = 2;

struct Entry {
    digest: Digest,
    group: usize,
    data: Option<Bytes>,
    hit: usize,
    wrong_first: bool,
}

impl Entry {
    fn new(group: usize, label: u8, hit: usize, wrong_first: bool) -> Self {
        for nonce in 0..=u8::MAX {
            let bytes = [label, nonce];
            let hash = Sha256::digest(bytes);
            // For the initial two-shard placement, the low bit selects a group.
            if usize::from(hash[0] & 1) == group {
                return Self {
                    digest: Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: bytes.len() as i64,
                    },
                    group,
                    data: (hit < MEMBERS).then(|| Bytes::copy_from_slice(&bytes)),
                    hit,
                    wrong_first,
                };
            }
        }
        panic!("fixture digest search exhausted");
    }
}

// Input interleaves the groups and repeats first hits, fallback hits, and misses.
const INPUT: [usize; 14] = [4, 0, 5, 1, 3, 0, 4, 2, 6, 5, 1, 3, 2, 6];

struct Corpus([Entry; 7]);

impl Corpus {
    fn new() -> Self {
        let first = Entry::new(0, b'a', 0, false);
        let wrong_size = Entry {
            digest: Digest {
                size_bytes: first.digest.size_bytes + 1,
                ..first.digest.clone()
            },
            group: 0,
            data: None,
            hit: MEMBERS,
            wrong_first: false,
        };
        let invalid = Entry {
            digest: Digest {
                hash: "invalid digest".into(),
                size_bytes: 2,
            },
            group: GROUPS,
            data: None,
            hit: MEMBERS,
            wrong_first: false,
        };
        Self([
            first,
            Entry::new(0, b'b', 1, false),
            Entry::new(0, b'c', MEMBERS, false),
            wrong_size,
            Entry::new(1, b'd', 0, false),
            Entry::new(1, b'e', 1, true),
            invalid,
        ])
    }

    fn input(&self) -> Vec<Digest> {
        INPUT.map(|id| self.0[id].digest.clone()).into()
    }

    fn release(&self, call: Call, collapse: bool) {
        let (group, member) = (call.group, call.member);
        let mut included = [false; 7];
        let mut expected: Vec<_> = INPUT
            .into_iter()
            .filter(|&id| {
                let entry = &self.0[id];
                entry.group == group
                    && entry.hit >= member
                    && (!collapse || !std::mem::replace(&mut included[id], true))
            })
            .map(|id| &self.0[id].digest)
            .collect();
        let mut received = call.digests.iter().collect::<Vec<_>>();
        if collapse {
            // The response ordering contract belongs to the caller's list.
            // The optimizer may choose a different upstream order.
            let by_digest =
                |a: &&Digest, b: &&Digest| (&a.hash, a.size_bytes).cmp(&(&b.hash, b.size_bytes));
            expected.sort_unstable_by(by_digest);
            received.sort_unstable_by(by_digest);
        }
        assert_eq!(received, expected, "upstream group {group} member {member}");
        let replies = call
            .digests
            .into_iter()
            .map(|digest| {
                let entry = self.0.iter().find(|entry| entry.digest == digest).unwrap();
                let (status, data) = if member == entry.hit {
                    (None, entry.data.clone().unwrap())
                } else if member == 0 && entry.wrong_first {
                    // Correct size with different bytes in an otherwise OK reply.
                    (None, Bytes::from_static(&[0xff, 0xff]))
                } else {
                    (
                        Some(rpc::Status {
                            code: Code::NotFound as i32,
                            ..Default::default()
                        }),
                        Bytes::new(),
                    )
                };
                Item {
                    digest: Some(digest),
                    status,
                    data,
                    compressor: 0,
                }
            })
            .collect();
        call.reply
            .send(replies)
            .expect("release held replica reply");
    }

    fn check_output(&self, replies: Vec<Item>) {
        assert_eq!(replies.len(), INPUT.len());
        for (reply, id) in replies.into_iter().zip(INPUT) {
            let entry = &self.0[id];
            assert_eq!(reply.digest.as_ref(), Some(&entry.digest));
            assert_eq!(reply.compressor, 0);
            let expected = match &entry.data {
                Some(_) => Code::Ok,
                None if entry.group == GROUPS => Code::InvalidArgument,
                None => Code::NotFound,
            };
            let actual = reply.status.map_or(Code::Ok, |s| Code::from_i32(s.code));
            assert_eq!(actual, expected, "item {id}");
            assert_eq!(
                reply.data.as_ref(),
                entry.data.as_deref().unwrap_or_default()
            );
        }
    }
}

struct Call {
    group: usize,
    member: usize,
    digests: Vec<Digest>,
    reply: oneshot::Sender<Vec<Item>>,
}

#[derive(Clone)]
struct Peer {
    group: usize,
    member: usize,
    identity: MetadataValue<Ascii>,
    parallel: bool,
    replied: Arc<[[AtomicBool; MEMBERS]; GROUPS]>,
    unexpected: Arc<AtomicBool>,
    calls: mpsc::Sender<Call>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(PIN, self.identity.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Peer {
    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::failed_precondition("wrong fixture owner pin"));
        }
        let request = request.into_inner();
        if !request.instance_name.is_empty() || request.digest_function != 1 {
            return Err(Status::invalid_argument("wrong fixture read scope"));
        }
        let prior_member =
            self.member == 0 || self.replied[self.group][self.member - 1].load(Ordering::Acquire);
        let prior_group = self.parallel
            || self.group == 0
            || self.replied[self.group - 1][MEMBERS - 1].load(Ordering::Acquire);
        if !prior_member || !prior_group || (self.group, self.member) == (1, 2) {
            self.unexpected.store(true, Ordering::Release);
            return Err(Status::failed_precondition(
                "speculative fixture replica read",
            ));
        }
        let (reply, gate) = oneshot::channel();
        self.calls
            .try_send(Call {
                group: self.group,
                member: self.member,
                digests: request.digests,
                reply,
            })
            .map_err(|_| Status::internal("fixture call ledger full"))?;
        let responses = timeout(RPC, gate)
            .await
            .map_err(|_| Status::internal("fixture reply gate timed out"))?
            .map_err(|_| Status::cancelled("fixture reply gate closed"))?;
        if self.replied[self.group][self.member].swap(true, Ordering::AcqRel) {
            self.unexpected.store(true, Ordering::Release);
            return Err(Status::failed_precondition(
                "duplicate fixture replica read",
            ));
        }
        Ok(Response::new(BatchReadBlobsResponse { responses }))
    }
}

struct Fixture {
    router: Service,
    peers: JoinSet<()>,
    client: ContentAddressableStorageClient<Channel>,
    calls: mpsc::Receiver<Call>,
    unexpected: Arc<AtomicBool>,
}

impl Fixture {
    async fn start(parallel: bool) -> Self {
        let (calls, receiver) = mpsc::channel(GROUPS * MEMBERS);
        let replied = Arc::default();
        let unexpected = Arc::new(AtomicBool::new(false));
        let mut peers = JoinSet::new();
        let mut ports = [[0; MEMBERS]; GROUPS];
        for (group, ports) in ports.iter_mut().enumerate() {
            for (member, port) in ports.iter_mut().enumerate() {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
                *port = listener.local_addr().unwrap().port();
                let peer = Peer {
                    group,
                    member,
                    identity: format!("{:064x}", group * MEMBERS + member + 1)
                        .parse()
                        .unwrap(),
                    parallel,
                    replied: Arc::clone(&replied),
                    unexpected: Arc::clone(&unexpected),
                    calls: calls.clone(),
                };
                peers.spawn(async move {
                    Server::builder()
                        .add_service(CapabilitiesServer::new(peer.clone()))
                        .add_service(ContentAddressableStorageServer::new(peer))
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .expect("serve fixture peer");
                });
            }
        }
        drop(calls);
        let router = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let actions = root.store("actions").unwrap();
            let mut command = root.router(&actions, 0, &ports);
            if parallel {
                command.env("FORGE_CLUSTER_PARALLEL", "1");
            }
            root.start(command, START).expect("start fixture router")
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(CLEANUP)
            .connect()
            .await
            .unwrap();
        Self {
            router,
            peers,
            client: ContentAddressableStorageClient::new(channel).max_decoding_message_size(8192),
            calls: receiver,
            unexpected,
        }
    }

    fn read(&self, corpus: &Corpus) -> JoinHandle<Result<Vec<Item>, Status>> {
        let mut client = self.client.clone();
        let mut request = Request::new(BatchReadBlobsRequest {
            digests: corpus.input(),
            digest_function: 1,
            ..Default::default()
        });
        request.set_timeout(RPC);
        tokio::spawn(async move {
            timeout(RPC, client.batch_read_blobs(request))
                .await
                .expect("fixture read timed out")
                .map(|result| result.into_inner().responses)
        })
    }

    async fn next(&mut self) -> Call {
        timeout(ARRIVAL, self.calls.recv())
            .await
            .expect("next replica did not dispatch while existing calls were held")
            .expect("fixture peer ledger closed")
    }

    async fn release(&mut self, corpus: &Corpus, group: usize, member: usize, collapse: bool) {
        let call = self.next().await;
        assert_eq!((call.group, call.member), (group, member));
        corpus.release(call, collapse);
    }

    async fn finish(mut self) {
        assert!(matches!(
            self.calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        drop(self.client);
        let exit = spawn_blocking(move || self.router.terminate(CLEANUP))
            .await
            .unwrap()
            .expect("stop fixture router");
        assert!(exit.status.success(), "{exit:?}");
        timeout(CLEANUP, self.peers.shutdown()).await.unwrap();
        assert!(
            !self.unexpected.load(Ordering::Acquire),
            "a replica received a speculative or duplicate read"
        );
    }
}

#[tokio::test]
async fn default_reads_each_group_serially_with_original_duplicate_requests() {
    let corpus = Corpus::new();
    let mut fixture = Fixture::start(false).await;
    let read = fixture.read(&corpus);
    for (group, member) in [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1)] {
        fixture.release(&corpus, group, member, false).await;
    }
    corpus.check_output(read.await.unwrap().unwrap());
    fixture.finish().await;
}

#[tokio::test]
async fn opt_in_overlaps_groups_once_and_retries_only_unverified_items() {
    let corpus = Corpus::new();
    let mut fixture = Fixture::start(true).await;
    let read = fixture.read(&corpus);
    // Neither first replica replies until both distinct groups have arrived.
    // On the baseline the second arrival times out before any replica reply.
    let mut heads = [fixture.next().await, fixture.next().await];
    heads.sort_unstable_by_key(|call| call.group);
    let [first, second] = heads;
    assert_eq!((first.group, first.member), (0, 0));
    assert_eq!((second.group, second.member), (1, 0));

    // Complete the later group first while the earlier group remains held.
    corpus.release(second, true);
    fixture.release(&corpus, 1, 1, true).await;
    assert!(!read.is_finished(), "router omitted the held group");
    corpus.release(first, true);
    fixture.release(&corpus, 0, 1, true).await;
    fixture.release(&corpus, 0, 2, true).await;
    corpus.check_output(read.await.unwrap().unwrap());
    fixture.finish().await;
}
