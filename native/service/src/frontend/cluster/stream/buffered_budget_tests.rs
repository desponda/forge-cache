use super::*;
use crate::{
    Backend, Cache, Store,
    bytestream::Budget,
    cas_dir::Dir,
    frontend::{
        cluster::{Placement, connect_owner, rotation::Rotation},
        spool_lease::SpoolLease,
    },
    incoming::{AdmissionLayer, large_member_pin, member_header, preserve_request_errors},
    wire::google::bytestream::byte_stream_server::ByteStreamServer,
};
use std::{
    net::Ipv4Addr,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, transport::Server};

#[tokio::test]
async fn expired_large_two_ack_buffered_upload_never_dispatches_or_records_debt() {
    let actions_dir = Dir::new();
    let scratch = Dir::new();
    let owner_dirs: [Dir; 3] = std::array::from_fn(|_| Dir::new());
    let mut store = Store::open_large_authority(&actions_dir.0, 4096, 32, 32, false).unwrap();
    let receipt = (1, [0x76; 32]);
    store.accept_placement(receipt.0, receipt.1).unwrap();
    let authority = Cache::new(store);
    let mut servers = JoinSet::new();
    let mut peers: Vec<Frontend> = Vec::new();
    let mut owners = Vec::new();
    for (member, dir) in owner_dirs.iter().enumerate() {
        let mut owner = Cache::new(Store::open_large(&dir.0, 4096, 32, 32, false).unwrap());
        owner.staging = Some(Budget::open_with_floor(&dir.0, 0).unwrap());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
        let mut peer = match peers.first() {
            Some(first) => Frontend {
                owner: channel,
                ..first.clone()
            },
            None => Frontend::new(channel, false),
        };
        let identity = member_header(&[member as u8 + 1; 32]);
        peer.replica = Some(large_member_pin(&identity));
        peers.push(peer);
        let calls = Arc::new(AtomicUsize::new(0));
        owners.push((owner.clone(), calls.clone()));
        servers.spawn(async move {
            Server::builder()
                .layer(AdmissionLayer::new(Some(identity)).for_large_owner())
                .layer(tower::util::MapRequestLayer::new(
                    move |request: hyper::Request<tonic::body::Body>| {
                        if request.uri().path() == "/google.bytestream.ByteStream/Write" {
                            calls.fetch_add(1, Relaxed);
                        }
                        preserve_request_errors(request)
                    },
                ))
                .add_service(ByteStreamServer::new(owner))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    let cluster = Cluster {
        staging: None,
        ledger_generation: Some(receipt.0),
        shards: Arc::new(vec![peers.try_into().ok().unwrap()]),
        actions: Authority::Local(authority.clone()),
        debt: None,
        tolerate_one: true,
        early_fallback: false,
        local_verify: false,
        spool: Some(SpoolLease::open(&scratch.0, 2, 256 << 20).unwrap()),
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(Rotation::new(1)),
        placement: Arc::new(Placement::initial(1).unwrap()),
        metrics: None,
    };
    let bytes = b"verified buffered upload with an expired ingress budget";
    let key = Sha256::digest(bytes).into();
    let size = bytes.len() as u64;
    let name = format!("uploads/budget/{}", blob_name(key, size));
    let upload = || async {
        VerifiedUpload::Buffered(Arc::new(Upload {
            bytes: bytes.to_vec(),
            _transfer: cluster.stream_permit().await.unwrap(),
        }))
    };

    let expired = Instant::now() - Duration::from_secs(1);
    let error = timeout(
        Duration::from_secs(8),
        cluster.write_verified_until(key, &name, upload().await, Some(expired)),
    )
    .await
    .expect("expired upload must return")
    .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    for (owner, calls) in &owners {
        assert_eq!(calls.load(Relaxed), 0);
        let backend = owner.store.read().unwrap();
        let Backend::Standard(store) = &*backend else {
            panic!("dedicated owner store")
        };
        assert_eq!(store.get(key, size).unwrap(), None);
    }
    {
        let backend = authority.store.read().unwrap();
        let Backend::Standard(store) = &*backend else {
            panic!("local authority store")
        };
        assert_eq!(store.placement_receipt().unwrap(), Some(receipt));
        assert_eq!(store.get(key, size).unwrap(), None);
        assert!(store.pending_repairs(None).unwrap().is_empty());
    }

    // The same fixture must be able to dispatch and commit with a fresh
    // budget. Exact call counts also detect a late expired request.
    let until = Instant::now() + Duration::from_secs(8);
    let reply = timeout(
        Duration::from_secs(8),
        cluster.write_verified_until(key, &name, upload().await, Some(until)),
    )
    .await
    .expect("fresh upload deadline")
    .unwrap();
    assert_eq!(reply.into_inner().committed_size, size as i64);
    for (owner, calls) in &owners {
        assert_eq!(calls.load(Relaxed), 1);
        let backend = owner.store.read().unwrap();
        let Backend::Standard(store) = &*backend else {
            panic!("dedicated owner store")
        };
        assert_eq!(
            store.get(key, size).unwrap().as_deref(),
            Some(bytes.as_slice())
        );
    }
    servers.shutdown().await;
}
