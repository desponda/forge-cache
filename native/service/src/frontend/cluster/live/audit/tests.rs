use super::*;
use crate::{
    Cache, api,
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        cluster::{Authority, Placement, connect, rotation},
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::{iter, wrappers::TcpListenerStream};
use tonic::{Code, Request, Response, codegen::BoxStream, transport::Server};

const LEFT: &[u8] = b"beta";
const RIGHT: &[u8] = b"south";
const COLLIDING_OUTPUTS: [&[u8]; 2] = [b"live audit output 43", b"live audit output 169"];
const SMALL_OUTPUTS: [&[&[u8]]; 2] = [
    &[LEFT, COLLIDING_OUTPUTS[0], COLLIDING_OUTPUTS[1]],
    &[RIGHT],
];
const LARGE_SIZE: usize = OBJECT_LIMIT + 1;
static LARGE_FRAME: [u8; FRAME] = [0x5a; FRAME];
type Visits = Arc<Mutex<Vec<(usize, String)>>>;
type Rpc<T> = std::result::Result<T, Status>;

type Key = [u8; 32];

fn key(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn action() -> api::ActionResult {
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "out.o".to_owned(),
            digest: Some(digest(LEFT)),
            ..Default::default()
        }],
        // Repeat the file dependency under stdout. Both slots still need
        // verification, but each exact dependency travels only once per row.
        stdout_digest: Some(digest(LEFT)),
        stderr_digest: Some(digest(RIGHT)),
        ..Default::default()
    }
}

fn large_action(key: Key, size: usize) -> Vec<u8> {
    let digest = api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    };
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large.out".to_owned(),
            digest: Some(digest.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(digest),
        ..Default::default()
    }
    .encode_to_vec()
}

fn frame_lengths() -> impl Iterator<Item = usize> {
    (0..LARGE_SIZE)
        .step_by(FRAME)
        .map(|offset| FRAME.min(LARGE_SIZE - offset))
}

fn large_key() -> Key {
    let mut hash = Sha256::new();
    for n in frame_lengths() {
        hash.update(&LARGE_FRAME[..n]);
    }
    hash.finalize().into()
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    Missing,
    Corrupt,
    BadPin,
}

#[derive(Clone)]
struct Peer {
    slot: usize,
    authority: Arc<RwLock<Backend>>,
    visits: Visits,
    fault: Fault,
    large: Option<Key>,
}

fn pin(slot: usize, large: bool) -> hyper::header::HeaderValue {
    let id = member_header(&[slot as u8 + 1; 32]);
    if large { large_member_pin(&id) } else { id }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(&self, request: Request<ReadRequest>) -> Rpc<Response<BoxStream<ReadResponse>>> {
        assert!(
            self.authority.try_write().is_ok(),
            "action read lock survived the owner RPC"
        );
        let pin = pin(self.slot, self.large.is_some());
        assert_eq!(
            request
                .metadata()
                .get(REPLICA)
                .map(|value| value.as_encoded_bytes()),
            Some(pin.as_bytes())
        );
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        if let Some(key) = self.large {
            assert_eq!(
                request.resource_name,
                stream::blob_name(key, LARGE_SIZE as u64)
            );
            let mut visits = self.visits.lock().unwrap();
            assert!(visits.len() < 3);
            visits.push((self.slot, request.resource_name));
            let bad = self.slot % 3 == 2;
            if bad && matches!(self.fault, Fault::Missing) {
                return Err(Status::not_found("fixture missing large copy"));
            }
            if bad && matches!(self.fault, Fault::BadPin) {
                return Err(Status::unavailable("fixture owner identity changed"));
            }
            let corrupt = bad && matches!(self.fault, Fault::Corrupt);
            let frames = frame_lengths().enumerate().map(move |(i, len)| {
                let data = if corrupt && i + 1 == LARGE_SIZE.div_ceil(FRAME) {
                    Bytes::from_static(b"\x00")
                } else {
                    Bytes::from_static(&LARGE_FRAME[..len])
                };
                Ok(ReadResponse { data })
            });
            return Ok(Response::new(Box::pin(iter(frames))));
        }
        let bytes = SMALL_OUTPUTS[self.slot / 3]
            .iter()
            .copied()
            .find(|bytes| {
                request.resource_name == stream::blob_name(key(bytes), bytes.len() as u64)
            })
            .unwrap_or_else(|| {
                panic!(
                    "unexpected resource on owner {}: {}",
                    self.slot, request.resource_name
                )
            });
        let mut visits = self.visits.lock().unwrap();
        assert!(visits.len() < 12);
        visits.push((self.slot, request.resource_name));
        if self.slot == 5 && matches!(self.fault, Fault::Missing) {
            return Err(Status::not_found("fixture missing copy"));
        }
        let data = if self.slot == 5 && matches!(self.fault, Fault::Corrupt) {
            Bytes::from(vec![0; bytes.len()])
        } else {
            Bytes::from_static(bytes)
        };
        Ok(Response::new(Box::pin(iter([Ok(ReadResponse { data })]))))
    }
}

struct Fixture {
    _servers: JoinSet<()>,
    visits: Visits,
    target: Cluster,
    _dir: Dir,
}

impl Fixture {
    async fn new(fault: Fault) -> Self {
        Self::with_profile(fault, None).await
    }

    async fn with_profile(fault: Fault, large: Option<Key>) -> Self {
        let dir = Dir::new();
        let store = Store::open(&dir.0, 16 << 20, 128, 256).unwrap();
        let authority = Cache::new(store);
        let visits = Visits::default();
        let mut servers = JoinSet::new();
        let mut ports = [[0; 3]; 2];
        for (slot, port) in ports.iter_mut().flatten().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                slot,
                visits: visits.clone(),
                authority: authority.store.clone(),
                fault,
                large,
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let mut shards = connect(ports.into()).unwrap();
        for (slot, peer) in shards.iter_mut().flatten().enumerate() {
            peer.replica = Some(pin(slot, large.is_some()));
        }
        let placement = Placement::initial(2).unwrap();
        assert_eq!(placement.route(&key(LEFT)), 0);
        assert_eq!(placement.route(&key(RIGHT)), 1);
        let spool = large.map(|_| {
            let path = dir.0.join("scratch");
            std::fs::create_dir(&path).unwrap();
            SpoolLease::open(&path, 1, LARGE_SIZE as u64).unwrap()
        });
        Self {
            _dir: dir,
            _servers: servers,
            visits,
            target: Cluster {
                staging: None,
                ledger_generation: None,
                shards: Arc::new(shards),
                actions: Authority::Local(authority),
                debt: None,
                tolerate_one: large.is_none(),
                early_fallback: false,
                local_verify: false,
                spool,
                ram: None,
                proofs: Arc::default(),
                waves: None,
                rotation: Arc::new(rotation::Rotation::new(2)),
                placement: Arc::new(placement),
                metrics: None,
            },
        }
    }

    fn put(&self, size: u64, bytes: &[u8]) {
        self.target
            .local_actions()
            .unwrap()
            .store
            .write()
            .unwrap()
            .put_action([7; 32], size, bytes)
            .unwrap();
    }

    async fn verify(&self) -> Result<u64> {
        let limit = if self.target.spool.is_some() { 20 } else { 4 };
        timeout(Duration::from_secs(limit), verify(&self.target))
            .await
            .expect("audit fixture deadline")
    }
}

#[tokio::test]
async fn walks_full_action_keys_over_page_boundary_and_checks_all_assigned_peers() {
    let fixture = Fixture::new(Fault::None).await;
    // Same digest on both sides of the cursor. A digest-only cursor loses
    // rows here, as does restarting the walk from the minimum key.
    for size in 0..35 {
        fixture.put(size, &[]);
    }
    fixture.put(32, &action().encode_to_vec());
    assert_eq!(fixture.verify().await.unwrap(), 35);
    let mut slots: Vec<_> = fixture
        .visits
        .lock()
        .unwrap()
        .iter()
        .map(|(slot, _)| *slot)
        .collect();
    slots.sort_unstable();
    assert_eq!(slots, [0, 1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn no_missing_or_corrupt_replica_is_tolerated() {
    for (fault, expected) in [
        (Fault::Missing, Code::NotFound),
        (Fault::Corrupt, Code::DataLoss),
    ] {
        let fixture = Fixture::new(fault).await;
        let value = action().encode_to_vec();
        fixture.put(1, &value);
        let error = fixture.verify().await.unwrap_err();
        assert_eq!(error.downcast_ref::<Status>().unwrap().code(), expected);
        let backend = &fixture.target.local_actions().unwrap().store;
        let backend = backend.read().unwrap();
        assert_eq!(
            backend.get_action([7; 32], 1).unwrap().as_deref(),
            Some(value.as_slice())
        );
        assert!(backend.pending_repairs(None).unwrap().is_empty());
    }
}

#[tokio::test]
async fn busy_storage_saturated_transfers_and_invalid_actions_abort() {
    let fixture = Fixture::new(Fault::None).await;
    fixture.put(1, &action().encode_to_vec());
    let store = &fixture.target.local_actions().unwrap().store;
    let busy = {
        let _guard = store.write().unwrap();
        read(store, |_| Ok(())).unwrap_err()
    };
    assert_eq!(busy.code(), Code::ResourceExhausted);
    let permits = fixture
        .target
        .transport()
        .transfers
        .clone()
        .try_acquire_many_owned(3)
        .unwrap();
    let saturated = fixture.verify().await.unwrap_err();
    assert_eq!(
        saturated.downcast_ref::<Status>().unwrap().code(),
        Code::ResourceExhausted
    );
    drop(permits);
    fixture.put(1, &[0xff]);
    let malformed = fixture.verify().await.unwrap_err();
    assert_eq!(
        malformed.downcast_ref::<Status>().unwrap().code(),
        Code::DataLoss
    );
    assert!(fixture.visits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn repeated_outputs_use_one_triple_check_per_attempt() {
    let fixture = Fixture::new(Fault::None).await;
    let outputs = action().encode_to_vec();
    for size in [1, 2] {
        fixture.put(size, &outputs);
    }
    for _ in 0..2 {
        assert_eq!(fixture.verify().await.unwrap(), 2);
        let mut visits = fixture.visits.lock().unwrap();
        assert_eq!(visits.len(), 6);
        visits.clear();
    }
}

#[tokio::test]
async fn colliding_outputs_use_one_full_triple_per_digest_and_size_per_walk() {
    let [left, right] = COLLIDING_OUTPUTS;
    let [first, second] = COLLIDING_OUTPUTS.map(key);
    assert_ne!(first, second);
    assert_ne!(left.len(), right.len());
    for digest in [first, second] {
        assert_eq!(u16::from_le_bytes([digest[0], digest[1]]) & 0x0fff, 964);
    }

    let fixture = Fixture::new(Fault::None).await;
    assert_eq!(fixture.target.shard(&first), 0);
    assert_eq!(fixture.target.shard(&second), 0);
    let outputs = api::ActionResult {
        stdout_digest: Some(digest(left)),
        stderr_digest: Some(digest(right)),
        ..Default::default()
    }
    .encode_to_vec();
    for size in [1, 2] {
        fixture.put(size, &outputs);
    }

    let mut expected: Vec<_> = (0..3)
        .flat_map(|slot| {
            [
                (slot, stream::blob_name(first, left.len() as u64)),
                (slot, stream::blob_name(second, right.len() as u64)),
            ]
        })
        .collect();
    expected.sort_unstable();
    for _ in 0..2 {
        assert_eq!(fixture.verify().await.unwrap(), 2);
        let mut actual = std::mem::take(&mut *fixture.visits.lock().unwrap());
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn large_committed_actions_share_one_full_triple_check_without_spool() {
    let key = large_key();
    let fixture = Fixture::with_profile(Fault::None, Some(key)).await;
    let bytes = large_action(key, LARGE_SIZE);
    fixture.put(1, &bytes);
    fixture.put(2, &bytes);
    // Verification accepts a large stream even when no scratch slot is free.
    let spool = fixture.target.spool.as_ref().unwrap();
    let _occupied = spool.create(1).unwrap();
    assert!(spool.create(1).is_err());
    assert_eq!(fixture.verify().await.unwrap(), 2);
    let first = fixture.target.shard(&key) * 3;
    let slots: Vec<_> = fixture
        .visits
        .lock()
        .unwrap()
        .iter()
        .map(|(slot, _)| *slot)
        .collect();
    assert_eq!(slots, [first, first + 1, first + 2]);
    let store = fixture
        .target
        .local_actions()
        .unwrap()
        .store
        .read()
        .unwrap();
    assert_eq!(
        store.get_action([7; 32], 1).unwrap().as_deref(),
        Some(bytes.as_slice())
    );
}

#[tokio::test]
async fn large_audit_rejects_missing_wrong_pin_and_damaged_final_frame() {
    let key = large_key();
    for (fault, expected) in [
        (Fault::Missing, Code::NotFound),
        (Fault::BadPin, Code::Unavailable),
        (Fault::Corrupt, Code::DataLoss),
    ] {
        let fixture = Fixture::with_profile(fault, Some(key)).await;
        fixture.put(1, &large_action(key, LARGE_SIZE));
        let error = fixture.verify().await.unwrap_err();
        assert_eq!(error.downcast_ref::<Status>().unwrap().code(), expected);
        assert_eq!(fixture.visits.lock().unwrap().len(), 3);
    }
}

#[tokio::test]
async fn profile_and_action_limits_refuse_before_owner_work() {
    let key = [1; 32];
    let standard = Fixture::new(Fault::None).await;
    standard.put(1, &large_action(key, LARGE_SIZE));
    let error = standard.verify().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::DataLoss
    );
    assert!(standard.visits.lock().unwrap().is_empty());

    let mut large = Fixture::with_profile(Fault::None, Some(key)).await;
    large.put(1, &large_action(key, (64 << 20) + 1));
    let error = large.verify().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::DataLoss
    );
    large.put(1, &large_action(key, LARGE_SIZE));
    let group = large.target.shard(&key);
    Arc::get_mut(&mut large.target.shards).unwrap()[group][0].replica = Some(pin(group * 3, false));
    let error = large.verify().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::FailedPrecondition
    );
    large.target.tolerate_one = true;
    let error = large.verify().await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().message(),
        "large live action audit requires strict streaming verification"
    );
    assert!(large.visits.lock().unwrap().is_empty());
}

#[test]
fn large_audit_and_action_construction_share_the_dependency_budget() {
    let leaf = [1; 32];
    // The general audit fixture repeats its small large-file digest as a
    // log. Here the full-sized file is deliberately a file reference only.
    let mut result = api::ActionResult::decode(large_action(leaf, 128 << 20).as_slice()).unwrap();
    result.stdout_digest = None;
    let mut sidecar = result.output_files[0].clone();
    sidecar.path = "sidecar".into();
    let digest = sidecar.digest.as_mut().unwrap();
    digest.hash = "02".repeat(32);
    digest.size_bytes = 64 << 20;
    result.output_files.push(sidecar);
    let standard = Profile::Standard {
        local_verify: false,
    };
    let edges = crate::actions::Closure::with_profile(&result, OutputProfile::Large)
        .unwrap()
        .payloads()
        .collect::<HashSet<_>>();
    assert_eq!(
        edges,
        HashSet::from([(leaf, 128 << 20), ([2; 32], 64 << 20)])
    );
    let bytes = result.encode_to_vec();
    assert_eq!(
        Profile::Large
            .dependencies(&bytes)
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>(),
        edges,
    );
    assert!(standard.dependencies(&bytes).is_err());

    result.output_files[1].digest.as_mut().unwrap().size_bytes += 1;
    assert!(
        Profile::Large
            .dependencies(&result.encode_to_vec())
            .is_err()
    );
    assert!(crate::actions::Closure::with_profile(&result, OutputProfile::Large).is_err());

    result.output_files.pop();
    result.stdout_digest = result.output_files[0].digest.clone();
    assert!(
        Profile::Large
            .dependencies(&result.encode_to_vec())
            .is_err()
    );
    assert!(crate::actions::Closure::with_profile(&result, OutputProfile::Large).is_err());
}
