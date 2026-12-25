//! A connected repair source withholds its first DATA frame while another group recovers.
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

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{Instant, sleep, timeout, timeout_at},
};
use tokio_stream::{Stream, StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    transport::Server,
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const PER_GROUP: usize = 8;
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const PROGRESS: Duration = Duration::from_secs(2);
const HELD_FRAME_FIRST: u8 = 1;
const ANOTHER_FRAME_FIRST: u8 = 2;
type Item = ([u8; 32], u64);
type ReadStream = Pin<Box<dyn Stream<Item = Result<ReadResponse, Status>> + Send>>;

struct Blob {
    item: Item,
    data: [u8; 4],
    resource: String,
}

fn ledger() -> [Vec<Blob>; 2] {
    let mut groups = [Vec::new(), Vec::new()];
    for id in 0u32..512 {
        let data = id.to_le_bytes();
        let hash = Sha256::digest(data);
        let key: [u8; 32] = hash.into();
        let group = usize::from(key[0] & 1);
        // Route by the first byte's parity. Put all slow keys before the
        // healthy keys, with both groups in the same sixteen-row page.
        if group == usize::from(key[0] >= 64) && groups[group].len() < PER_GROUP {
            groups[group].push(Blob {
                item: (key, data.len() as u64),
                data,
                resource: format!("blobs/{hash:x}/{}", data.len()),
            });
        }
    }
    for group in &mut groups {
        assert_eq!(group.len(), PER_GROUP);
        group.sort_unstable_by_key(|blob| blob.item);
    }
    assert!(groups[0].last().unwrap().item < groups[1][0].item);
    groups
}

struct Held {
    since: Instant,
    live: oneshot::Receiver<()>,
}

impl Held {
    fn is_live(&mut self) -> bool {
        matches!(
            self.live.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        )
    }
}

#[derive(Clone)]
struct Gate {
    held: mpsc::Sender<Held>,
    release: watch::Receiver<bool>,
}

#[derive(Clone)]
struct Source {
    store: Arc<Store>,
    identity: MetadataValue<Ascii>,
    rows: Arc<Vec<Blob>>,
    first_frame: Arc<AtomicU8>,
    gate: Option<Gate>,
}

#[tonic::async_trait]
impl Capabilities for Source {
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
impl ByteStream for Source {
    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<ReadStream>, Status> {
        let mut pins = request.metadata().get_all(PIN).iter();
        if pins.next() != Some(&self.identity) || pins.next().is_some() {
            return Err(Status::failed_precondition("invalid source pin"));
        }
        let read = request.into_inner();
        if read.read_offset != 0 || read.read_limit != 0 {
            return Err(Status::invalid_argument("expected a whole repair read"));
        }
        let row = self
            .rows
            .iter()
            .find(|row| row.resource == read.resource_name)
            .ok_or_else(|| Status::not_found("fixture digest absent"))?;
        let (key, size) = row.item;
        let source = self.clone();
        let stream = tokio_stream::once((key, size)).then(move |(key, size)| {
            let source = source.clone();
            async move {
                let gate = source
                    .gate
                    .filter(|gate| key == source.rows[0].item.0 && !*gate.release.borrow());
                let first = if gate.is_some() {
                    HELD_FRAME_FIRST
                } else {
                    ANOTHER_FRAME_FIRST
                };
                let _ = source.first_frame.compare_exchange(
                    0,
                    first,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                if let Some(mut gate) = gate {
                    let (live, watch_live) = oneshot::channel();
                    gate.held
                        .try_send(Held {
                            since: Instant::now(),
                            live: watch_live,
                        })
                        .map_err(|_| Status::internal("fixture stall ledger full or closed"))?;
                    gate.release
                        .wait_for(|released| *released)
                        .await
                        .map_err(|_| Status::cancelled("fixture gate dropped"))?;
                    drop(live);
                }
                let data = tokio::task::spawn_blocking(move || source.store.get(key, size))
                    .await
                    .map_err(|_| Status::internal("fixture source task failed"))?
                    .map_err(|_| Status::data_loss("fixture source integrity failure"))?
                    .ok_or_else(|| Status::not_found("fixture source row missing"))?;
                Ok(ReadResponse { data: data.into() })
            }
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

async fn start_source(
    path: &Path,
    rows: Arc<Vec<Blob>>,
    first_frame: Arc<AtomicU8>,
    gate: Option<Gate>,
    scripted: &mut JoinSet<()>,
) -> u16 {
    let mut store = open(path);
    let identity = sha2::digest::Output::<Sha256>::from(store.ensure_member_id().unwrap());
    let source = Source {
        store: Arc::new(store),
        identity: format!("{identity:x}").parse().unwrap(),
        rows,
        first_frame,
        gate,
    };
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    scripted.spawn(async move {
        Server::builder()
            .max_concurrent_streams(8)
            .add_service(CapabilitiesServer::new(source.clone()))
            .add_service(ByteStreamServer::new(source))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("serve fixture source");
    });
    port
}

fn open(path: &Path) -> Store {
    Store::open(path, 16 << 20, 1024, 4096).unwrap()
}

fn start(root: &TestRoot, command: std::process::Command) -> Service {
    tokio::task::block_in_place(|| root.start(command, START)).expect("start fixture child")
}

fn stop(child: &mut Service) {
    let exit = tokio::task::block_in_place(|| child.terminate(STOP)).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

async fn next_hold(events: &mut mpsc::Receiver<Held>) -> Held {
    timeout(START, async {
        loop {
            let mut event = events.recv().await.expect("fixture source exited");
            if event.is_live() {
                return event;
            }
        }
    })
    .await
    .expect("first ordered digest never reached its source")
}

async fn completions(address: SocketAddrV4) -> [usize; 2] {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream
        .take(64 << 10)
        .read_to_string(&mut response)
        .await
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    std::array::from_fn(|group| {
        let prefix = format!("forge_mirror_repair_completions_total{{group=\"{group}\"}} ");
        response
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .expect("repair completion counter")
            .parse()
            .unwrap()
    })
}

async fn wait_for_completions(address: SocketAddrV4, expected: [usize; 2]) {
    loop {
        let observed = completions(address).await;
        assert!(
            observed
                .iter()
                .zip(expected)
                .all(|(&n, target)| n <= target)
        );
        if observed == expected {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connected_source_stall_does_not_pin_another_groups_durable_repairs() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let ledger = ledger().map(Arc::new);
    let dirs: [[PathBuf; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|member| root.store(&format!("owner-{group}-{member}")).unwrap())
    });
    for (group, dirs) in dirs.iter().enumerate() {
        for path in &dirs[..2] {
            let mut store = open(path);
            for row in ledger[group].iter() {
                store.put(row.item.0, &row.data).unwrap();
            }
        }
    }

    let (release, gate) = watch::channel(false);
    let (send, mut events) = mpsc::channel(4);
    let gate = Gate {
        held: send,
        release: gate,
    };
    let first_frame = Arc::new(AtomicU8::new(0));
    let mut ports = [[0; 3]; 2];
    let mut scripted = JoinSet::new();
    let mut owners = Vec::with_capacity(4);
    for (group, dirs) in dirs.iter().enumerate() {
        let gate = (group == 0).then(|| gate.clone());
        ports[group][0] = start_source(
            &dirs[0],
            ledger[group].clone(),
            first_frame.clone(),
            gate,
            &mut scripted,
        )
        .await;
        for (member, path) in dirs.iter().enumerate().skip(1) {
            let owner = start(&root, root.owner(path, 0));
            ports[group][member] = owner.ready.address.port();
            owners.push(owner);
        }
    }

    let start_authority = |port| {
        let mut command = root.router(&actions, port, &ports);
        command.env("FORGE_INVENTORY_PORT", "0");
        start(&root, command)
    };
    let mut router = start_authority(0);
    let port = router.ready.address.port();
    stop(&mut router);
    let debt: Vec<_> = ledger
        .iter()
        .flat_map(|group| group.iter().map(|b| b.item))
        .collect();
    let slow = &debt[..PER_GROUP];
    {
        let mut store = open(&actions);
        store.queue_repairs(&debt).unwrap();
        assert_eq!(store.pending_repairs(None).unwrap(), debt);
        assert!(
            store
                .pending_repairs(Some(debt.last().unwrap().0))
                .unwrap()
                .is_empty()
        );
    }

    let mut router = start_authority(port);
    let mut held = next_hold(&mut events).await;
    assert_eq!(
        first_frame.load(Ordering::Relaxed),
        HELD_FRAME_FIRST,
        "another repair streamed before the first ordered digest stalled"
    );
    timeout_at(
        held.since + PROGRESS,
        wait_for_completions(router.ready.inventory.unwrap(), [0, PER_GROUP]),
    )
    .await
    .expect("healthy group did not durably retire its page rows within 2s of the held frame");
    assert!(
        held.is_live(),
        "slow repair stopped waiting before healthy progress"
    );
    let exit = tokio::task::block_in_place(|| router.crash(STOP)).unwrap();
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    assert_eq!(open(&actions).pending_repairs(None).unwrap(), slow);

    let mut router = start_authority(port);
    let mut held = next_hold(&mut events).await;
    assert!(held.is_live());
    release.send(true).unwrap();
    timeout(
        START,
        wait_for_completions(router.ready.inventory.unwrap(), [PER_GROUP, 0]),
    )
    .await
    .expect("slow debt did not retire after releasing the first frame");
    stop(&mut router);
    assert!(open(&actions).pending_repairs(None).unwrap().is_empty());

    for mut owner in owners {
        stop(&mut owner);
    }
    timeout(STOP, scripted.shutdown()).await.unwrap();
    for (paths, blobs) in dirs.iter().zip(&ledger) {
        for path in paths {
            let store = open(path);
            for row in blobs.iter() {
                let (key, size) = row.item;
                assert_eq!(
                    store.get(key, size).unwrap().as_deref(),
                    Some(row.data.as_slice())
                );
            }
        }
    }
}
