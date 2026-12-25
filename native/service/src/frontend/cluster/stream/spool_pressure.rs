use super::{FRAME, Frontend, replay_fetch, replay_response};
use crate::{
    cas_dir::Dir,
    frontend::{cluster::connect_owner, spool_lease::SpoolLease},
    incoming::{REPLICA, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use tokio_stream::{StreamExt, iter, wrappers::TcpListenerStream};
use tonic::{Code, Request, Response, Status, codegen::BoxStream, transport::Server};

const WAIT: Duration = Duration::from_secs(8);
const PIN: [u8; 32] = [0x42; 32];

#[derive(Default)]
struct Visits {
    available: AtomicBool,
    reads: AtomicUsize,
}

struct Owner {
    visits: Arc<Visits>,
    data: Bytes,
    resource: String,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        self.visits.reads.fetch_add(1, SeqCst);
        if !self.visits.available.load(SeqCst) {
            return Err(Status::failed_precondition(
                "owner called under spool pressure",
            ));
        }
        assert_eq!(
            request
                .metadata()
                .get(REPLICA)
                .map(|value| value.as_encoded_bytes()),
            Some(member_header(&PIN).as_bytes())
        );
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        assert_eq!(request.resource_name, self.resource);
        let frames = [self.data.slice(..FRAME), self.data.slice(FRAME..)]
            .map(|data| Ok(ReadResponse { data }));
        Ok(Response::new(Box::pin(iter(frames))))
    }
}

#[tokio::test]
async fn spool_pressure_refuses_before_owner_io_and_recovers() {
    let dir = Dir::new();
    let data = Bytes::from_iter((0..FRAME + 17).map(|offset| (offset % 251) as u8));
    let size = data.len() as u64;
    let digest = Sha256::digest(&data);
    let resource = format!("blobs/{digest:x}/{size}");
    let key = digest.into();
    let lease = SpoolLease::open(&dir.0, 2, 2 * size).unwrap();

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let visits = Arc::new(Visits::default());
    let owner = Owner {
        visits: visits.clone(),
        data: data.clone(),
        resource,
    };
    let mut server = JoinSet::new();
    server.spawn(async move {
        Server::builder()
            .add_service(ByteStreamServer::new(owner))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let mut peer = Frontend::new(connect_owner(port).unwrap(), false);
    peer.replica = Some(member_header(&PIN));
    let initial_transfers = peer.transfers.available_permits();
    let transfer = || Arc::new(peer.transfers.clone().try_acquire_owned().unwrap());

    // The unconsumed response owns its sealed file. The incomplete upload
    // reserves its entire declared length even though only a prefix arrived.
    let until = Instant::now() + WAIT;
    let sealed = lease
        .create(size)
        .unwrap()
        .append(0, &data)
        .unwrap()
        .seal(key)
        .unwrap();
    let held_response = replay_response::stream(sealed, 0..size, transfer(), until);
    let upload = lease.create(size).unwrap().append(0, &data[..3]).unwrap();
    let upload_transfer = transfer();

    // Wait less than the owner deadline so an owner timeout cannot pass this
    // assertion. The peer also rejects any premature call explicitly.
    let Err(refused) = timeout(
        WAIT / 2,
        replay_fetch::fetch(&peer, key, size, &lease, transfer(), until),
    )
    .await
    .expect("spool pressure did not refuse promptly") else {
        panic!("fetch accepted without scratch capacity");
    };
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert!(replay_fetch::is_local_failure(&refused));
    assert_eq!(visits.reads.load(SeqCst), 0);

    drop(held_response);
    visits.available.store(true, SeqCst);
    let until = Instant::now() + WAIT;
    let permit = transfer();
    let spool = replay_fetch::fetch(&peer, key, size, &lease, permit.clone(), until)
        .await
        .unwrap();
    assert_eq!(visits.reads.load(SeqCst), 1);

    let mut response = replay_response::stream(spool, 0..size, permit, until);
    for expected in data.chunks(FRAME) {
        let frame = timeout_at(until, response.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.data.as_ref(), expected);
    }
    assert!(timeout_at(until, response.next()).await.unwrap().is_none());

    // The first slot is reusable while the upload still holds the second.
    let recovered = lease.create(size).unwrap();
    assert!(lease.create(1).is_err());
    drop((upload, upload_transfer));
    let _second = lease.create(size).unwrap();
    assert!(lease.create(1).is_err());
    drop(recovered);
    assert_eq!(peer.transfers.available_permits(), initial_transfers);
}
