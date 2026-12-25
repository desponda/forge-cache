use super::*;
use crate::{
    Cache, api,
    cas_dir::Dir,
    frontend::cluster::{Authority, Placement, connect, rotation},
    incoming::{REPLICA, member_header},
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

#[derive(Clone, Copy)]
enum Fault {
    None,
    Missing,
    Corrupt,
}

#[derive(Clone)]
struct Peer {
    slot: usize,
    authority: Arc<RwLock<Backend>>,
    visits: Visits,
    fault: Fault,
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(&self, request: Request<ReadRequest>) -> Rpc<Response<BoxStream<ReadResponse>>> {
        assert!(
            self.authority.try_write().is_ok(),
            "action read lock survived the owner RPC"
        );
        let pin = member_header(&[self.slot as u8 + 1; 32]);
        assert_eq!(
            request
                .metadata()
                .get(REPLICA)
                .map(|value| value.as_encoded_bytes()),
            Some(pin.as_bytes())
        );
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let bytes = if self.slot < 3 { LEFT } else { RIGHT };
        assert_eq!(
            request.resource_name,
            stream::blob_name(key(bytes), bytes.len() as u64)
        );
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
            peer.replica = Some(member_header(&[slot as u8 + 1; 32]));
        }
        let placement = Placement::initial(2).unwrap();
        assert_eq!(placement.route(&key(LEFT)), 0);
        assert_eq!(placement.route(&key(RIGHT)), 1);
        Self {
            _dir: dir,
            _servers: servers,
            visits,
            target: Cluster {
                staging: None,
                shards: Arc::new(shards),
                actions: Authority::Local(authority),
                debt: None,
                tolerate_one: true,
                early_fallback: false,
                local_verify: false,
                spool: None,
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
        timeout(Duration::from_secs(4), verify(&self.target))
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
