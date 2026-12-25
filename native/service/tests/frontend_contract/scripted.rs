use super::*;
use hyper::body::Bytes;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Code, Response, Streaming, codegen::BoxStream, transport::Server};
use wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadResponse, WriteResponse,
    byte_stream_server::{ByteStream, ByteStreamServer},
};

const RELEASE: Duration = Duration::from_millis(1_500);
type Frames = mpsc::Sender<Result<ReadResponse, Status>>;

enum Event {
    Read(Frames),
    Write(oneshot::Sender<()>),
}

#[derive(Clone)]
struct Peer {
    cancellation: bool,
    counts: Arc<[AtomicUsize; 2]>,
    events: mpsc::Sender<Event>,
}

fn frame(bytes: &[u8]) -> ReadResponse {
    ReadResponse {
        data: Bytes::copy_from_slice(bytes),
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let index = self.counts[0].fetch_add(1, Ordering::SeqCst);
        let small = Blob::new(b"stored");
        let absent = Blob::new(b"absent");
        let (send, receive) = mpsc::channel(2);
        if self.cancellation {
            assert!(index < 8, "extra owner Read");
            let (blob, data) = if index < 4 {
                (&small, &small.bytes[..1])
            } else {
                (&absent, &[][..])
            };
            assert_eq!(request.into_inner(), blob.read(0, 0));
            if !data.is_empty() {
                send.try_send(Ok(frame(data))).unwrap();
            }
            self.events.try_send(Event::Read(send)).unwrap();
        } else {
            assert!(index < 2, "extra owner Read");
            assert_eq!(request.into_inner(), small.read(0, 0));
            send.try_send(Ok(frame(&small.bytes[..2]))).unwrap();
            if index == 1 {
                self.events.try_send(Event::Read(send)).unwrap();
            }
        }
        Ok(Response::new(Box::pin(ReceiverStream::new(receive))))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        assert!(!self.cancellation, "unexpected owner Write");
        let index = self.counts[1].fetch_add(1, Ordering::SeqCst);
        assert!(index < 2, "extra owner Write");
        let mut stream = request.into_inner();
        let small = Blob::new(b"stored");
        let data = timeout(RPC, async {
            let item = stream.message().await.unwrap().unwrap();
            assert_eq!(
                item.resource_name,
                small.upload(if index == 0 { "bad-ack" } else { "held-ack" })
            );
            assert_eq!(item.write_offset, 0);
            assert!(item.finish_write);
            assert!(stream.message().await.unwrap().is_none());
            item.data
        })
        .await
        .expect("owner upload completion deadline");
        assert_eq!(data, small.bytes);
        let committed_size = if index == 0 {
            1
        } else {
            let (tx, rx) = oneshot::channel();
            self.events.try_send(Event::Write(tx)).unwrap();
            timeout(RPC, rx)
                .await
                .expect("release owner acknowledgement")
                .unwrap();
            small.digest.size_bytes
        };
        Ok(Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("scripted owner"))
    }
}

struct Driver<T>(JoinHandle<T>);

impl<T> Drop for Driver<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn peer(
    cancellation: bool,
) -> (
    SocketAddrV4,
    mpsc::Receiver<Event>,
    Arc<[AtomicUsize; 2]>,
    Driver<Result<(), tonic::transport::Error>>,
) {
    let (listener, address) = listen().await;
    let (send, events) = mpsc::channel(8);
    let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let peer = Peer {
        cancellation,
        counts: Arc::clone(&counts),
        events: send,
    };
    let server = Server::builder()
        .add_service(ByteStreamServer::new(peer))
        .serve_with_incoming(TcpListenerStream::new(listener));
    (address, events, counts, Driver(tokio::spawn(server)))
}

async fn event(events: &mut mpsc::Receiver<Event>) -> Event {
    timeout(RPC, events.recv())
        .await
        .expect("scripted owner dispatch deadline")
        .unwrap()
}

async fn open_read(client: &Channel, blob: &Blob) -> Result<Streaming<ReadResponse>, Status> {
    rpc(Stream::new(client.clone()).read(request(blob.read(0, 0)))).await
}

fn count(counts: &[AtomicUsize; 2]) -> [usize; 2] {
    counts.each_ref().map(|count| count.load(Ordering::SeqCst))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relayed_streams_validate_eof_status_and_owner_acknowledgement() {
    let root = TestRoot::new().unwrap();
    let work = root.store("stateless").unwrap();
    let (address, mut events, counts, _peer) = peer(false).await;
    let front = frontend(&root, &work, address.port());
    let client = connect(front.ready.address).await;
    let small = Blob::new(b"stored");
    let mut short = open_read(&client, &small).await.unwrap();
    timeout(RPC, async {
        assert_eq!(
            short.message().await.unwrap().unwrap().data,
            small.bytes[..2]
        );
        assert_eq!(short.message().await.unwrap_err().code(), Code::DataLoss);
    })
    .await
    .expect("short owner read deadline");

    let mut failed = open_read(&client, &small).await.unwrap();
    timeout(RPC, async {
        assert_eq!(
            failed.message().await.unwrap().unwrap().data,
            small.bytes[..2]
        );
        let Event::Read(hold) = event(&mut events).await else {
            panic!("expected held read")
        };
        hold.try_send(Err(Status::aborted("owner stopped")))
            .unwrap();
        let error = failed.message().await.unwrap_err();
        assert_eq!(error.code(), Code::Aborted);
        assert_eq!(error.message(), "owner stopped");
    })
    .await
    .expect("terminal owner status deadline");

    assert_eq!(
        upload(&client, &small, "bad-ack", false)
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    let mut pending = Box::pin(upload(&client, &small, "held-ack", false));
    let Event::Write(ack) = (tokio::select! {
        result = &mut pending => panic!("frontend completed before owner acknowledgement: {result:?}"),
        event = event(&mut events) => event,
    }) else {
        panic!("expected held owner acknowledgement")
    };
    assert!(
        timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err()
    );
    ack.send(()).unwrap();
    pending.await.unwrap();
    assert_eq!(count(&counts), [2, 2]);
    drop((short, failed, client));
    stop(front);
    empty_work(&work);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_stream_cancellations_release_owner_reads_and_replace_all_slots() {
    let root = TestRoot::new().unwrap();
    let work = root.store("stateless").unwrap();
    let (address, mut events, counts, _peer) = peer(true).await;
    let front = frontend(&root, &work, address.port());
    let client = connect(front.ready.address).await;
    let small = Blob::new(b"stored");
    let mut held = Vec::with_capacity(4);
    let mut owner = Vec::with_capacity(4);
    timeout(RPC, async {
        let mut reads = JoinSet::new();
        for _ in 0..4 {
            let client = client.clone();
            reads.spawn(async move {
                let blob = Blob::new(b"stored");
                let mut stream = open_read(&client, &blob).await.unwrap();
                assert_eq!(
                    stream.message().await.unwrap().unwrap().data,
                    blob.bytes[..1]
                );
                stream
            });
        }
        while let Some(read) = reads.join_next().await {
            held.push(read.unwrap());
            let Event::Read(send) = event(&mut events).await else {
                panic!("expected held read")
            };
            owner.push(send);
        }
    })
    .await
    .expect("four first-frame progress witnesses");
    let status = timeout(RPC, async {
        open_read(&client, &small).await?.message().await
    })
    .await
    .expect("fifth read refusal deadline")
    .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(count(&counts), [4, 0]);
    assert!(owner.iter().all(|stream| !stream.is_closed()));
    drop(held);
    timeout(RELEASE, async {
        for send in owner {
            send.closed().await;
        }
    })
    .await
    .expect("four cancelled frontend reads must close owner streams");
    let absent = Blob::new(b"absent");
    let mut reads = JoinSet::new();
    for _ in 0..4 {
        let client = client.clone();
        let request = absent.read(0, 0);
        reads.spawn(async move { read_exact(&client, request, b"absent").await.unwrap() });
    }
    let mut replacements = Vec::with_capacity(4);
    timeout(RELEASE, async {
        for _ in 0..4 {
            let Event::Read(send) = event(&mut events).await else {
                panic!("expected replacement read")
            };
            replacements.push(send);
        }
    })
    .await
    .expect("all four slots must be reclaimed together");
    for send in replacements {
        send.try_send(Ok(frame(&absent.bytes))).unwrap();
    }
    while let Some(result) = reads.join_next().await {
        result.unwrap();
    }
    assert_eq!(count(&counts), [8, 0]);
    drop(client);
    stop(front);
    empty_work(&work);
}

use api::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};

#[derive(Clone)]
struct BatchPeer {
    calls: Arc<AtomicUsize>,
    holds: mpsc::Sender<oneshot::Sender<()>>,
}

#[tonic::async_trait]
impl ContentAddressableStorage for BatchPeer {
    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        use api::batch_read_blobs_response::Response as Item;
        let small = Blob::new(b"stored");
        let absent = Blob::new(b"absent");
        assert_eq!(
            request.into_inner().digests.as_slice(),
            std::slice::from_ref(&small.digest)
        );
        let item = Item {
            digest: Some(small.digest),
            data: Bytes::from(small.bytes),
            status: Some(wire::google::rpc::Status::default()),
            ..Default::default()
        };
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        let responses = match index {
            0 => vec![Item {
                data: Bytes::from(absent.bytes),
                ..item
            }],
            1 => vec![Item {
                digest: Some(absent.digest),
                ..item
            }],
            2 => vec![item.clone(), item],
            3 => vec![Item {
                compressor: 1,
                ..item
            }],
            4 | 6 => vec![item],
            5 => {
                let (tx, rx) = oneshot::channel();
                self.holds.try_send(tx).unwrap();
                timeout(RPC, rx)
                    .await
                    .expect("delayed batch miss deadline")
                    .unwrap();
                let mut status = item.status.unwrap();
                status.code = Code::NotFound as i32;
                vec![Item {
                    data: Bytes::new(),
                    status: Some(status),
                    ..item
                }]
            }
            _ => panic!("unexpected owner BatchReadBlobs dispatch {index}"),
        };
        Ok(Response::new(api::BatchReadBlobsResponse { responses }))
    }

    async fn find_missing_blobs(
        &self,
        _: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        Err(Status::unimplemented("scripted owner"))
    }

    async fn batch_update_blobs(
        &self,
        _: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        Err(Status::unimplemented("scripted owner"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn singleton_batch_validates_owner_replies_and_separates_post_dispatch_reads() {
    let root = TestRoot::new().unwrap();
    let work = root.store("stateless").unwrap();
    let (listener, address) = listen().await;
    let (holds, mut held) = mpsc::channel(1);
    let calls = Arc::new(AtomicUsize::new(0));
    let peer = BatchPeer {
        calls: Arc::clone(&calls),
        holds,
    };
    let _driver = Driver(tokio::spawn(
        Server::builder()
            .add_service(ContentAddressableStorageServer::new(peer))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    ));
    let front = frontend(&root, &work, address.port());
    let client = connect(front.ready.address).await;
    let small = Blob::new(b"stored");
    let read = || async {
        rpc(
            Cas::new(client.clone()).batch_read_blobs(request(api::BatchReadBlobsRequest {
                digests: vec![small.digest.clone()],
                ..Default::default()
            })),
        )
        .await
    };
    let check = |reply: api::BatchReadBlobsResponse, code: Code, bytes: &[u8]| {
        assert_eq!(reply.responses.len(), 1);
        let item = &reply.responses[0];
        assert_eq!(item.digest.as_ref(), Some(&small.digest));
        assert_eq!(item.status.as_ref().map_or(0, |s| s.code), code as i32);
        assert_eq!(item.data.as_ref(), bytes);
    };

    for _ in 0..4 {
        assert_eq!(read().await.unwrap_err().code(), Code::DataLoss);
    }
    check(read().await.unwrap(), Code::Ok, &small.bytes);
    let mut pending = Box::pin(read());
    let release = tokio::select! {
        early = &mut pending => panic!("batch miss finished before owner reply: {early:?}"),
        release = timeout(RPC, held.recv()) => release.expect("dispatch deadline").unwrap(),
    };
    check(read().await.unwrap(), Code::Ok, &small.bytes);
    release.send(()).unwrap();
    check(pending.await.unwrap(), Code::NotFound, &[]);
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    drop(client);
    stop(front);
    empty_work(&work);
}
