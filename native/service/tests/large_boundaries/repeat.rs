//! The owner must keep the two upload reservations even without scratch files.

#[path = "repeat_cancel.rs"]
mod repeat_cancel;

use super::*;
use hyper_util::rt::TokioIo;
use std::sync::{Arc, Mutex};
use tonic::{Status, transport::Endpoint};

#[path = "../frontend_contract/frames.rs"]
mod flow_frames;

type Writes = JoinSet<(usize, Result<i64, Status>)>;
const PREFIX_FRAMES: usize = 6;
const QUOTA: u64 = 32 << 20;
const BYTE: u8 = 7;

async fn hold(
    writes: &mut Writes,
    address: SocketAddr,
    name: String,
    frame_count: usize,
) -> mpsc::Sender<WriteRequest> {
    let socket = timeout(START, TcpStream::connect(address))
        .await
        .expect("connect to repeat owner before the deadline")
        .unwrap();
    let (socket, mut trace) = flow_frames::Observed::new(socket, true);
    let socket = Arc::new(Mutex::new(Some(socket)));
    let channel = timeout(
        START,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_with_connector(tower::service_fn(move |_| {
                let connection = socket.lock().unwrap().take();
                async move {
                    connection.map(TokioIo::new).ok_or_else(|| {
                        io::Error::other("repeat probe attempted another connection")
                    })
                }
            })),
    )
    .await
    .expect("repeat owner handshake deadline")
    .unwrap();
    let gate = stage_upload(writes, Client::new(channel), name, LARGE, frame_count);
    let initial = timeout(
        START,
        trace
            .received
            .wait_for(|flow| flow.initial_window.is_some()),
    )
    .await
    .expect("owner HTTP/2 SETTINGS deadline")
    .unwrap()
    .initial_window
    .unwrap() as usize;

    // One RPC on this connection. Sending more than the advertised window
    // plus twice one protobuf frame's payload requires the owner to have
    // consumed DATA after the resource message. Merely buffering the first
    // gRPC message (and one overlapping HTTP/2 frame) cannot grant that credit.
    let witness = initial + 2 * FRAME;
    assert!(
        frame_count * FRAME > witness,
        "repeat prefix too small to witness owner intake"
    );
    let flow = timeout(
        START,
        trace
            .sent
            .wait_for(|flow| !flow.open || flow.streams[0].data > witness),
    )
    .await
    .expect("owner did not replenish credit for the held duplicate")
    .unwrap();
    assert!(flow.open && flow.streams[0].data > witness && !flow.streams[0].end);
    gate
}

async fn result(writes: &mut Writes) -> Result<i64, Status> {
    let (size, reply) = timeout(RPC, writes.join_next())
        .await
        .expect("waiting for upload result")
        .expect("upload task")
        .expect("upload task joined");
    assert_eq!(size, LARGE);
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_repeat_holds_slots_without_anonymous_scratch() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("large-repeat").unwrap().canonicalize().unwrap();
    let segment = dir.join("payload.v1.seg");
    let length = || segment.metadata().unwrap().len();
    let resource = blob(LARGE, BYTE);
    let name = |attempt: &str| format!("uploads/{attempt}/{resource}");
    let full_frame_count = LARGE.div_ceil(FRAME);

    let (service, pid) = owner(&root, &dir, false, QUOTA);
    let addr = service.ready.address.into();
    let mut seed = JoinSet::new();
    let eof = stage_upload(
        &mut seed,
        connect(addr).await,
        name("seed"),
        LARGE,
        full_frame_count,
    );
    // Positive control for the /proc observer and the original miss path.
    wait_scratch(pid, &dir, &[LARGE as u64]).await;
    assert_eq!(length(), 0);
    drop(eof);
    assert_eq!(result(&mut seed).await.unwrap(), LARGE as i64);
    let committed_end = length();
    assert!(committed_end > 0);
    stop(service);

    let (service, pid) = owner(&root, &dir, true, QUOTA);
    let addr = service.ready.address.into();
    let mut client = connect(addr).await;
    query(&mut client, &name("probe"), Some(LARGE)).await;
    assert_eq!(length(), committed_end);

    let mut partial = JoinSet::new();
    let mut finished = JoinSet::new();
    let partial_eof = hold(&mut partial, addr, name("partial"), PREFIX_FRAMES).await;
    let finished_eof = hold(&mut finished, addr, name("finished"), full_frame_count).await;
    let third = tokio_stream::iter(frames(name("third"), LARGE, BYTE).take(1))
        .chain(tokio_stream::pending());
    let denied = timeout(START, client.write(request(third)))
        .await
        .expect("third upload must be refused with its body open")
        .unwrap_err();
    assert_eq!(denied.code(), Code::ResourceExhausted);
    assert_eq!(denied.message(), "upload staging busy");
    assert!(partial.try_join_next().is_none());
    assert!(finished.try_join_next().is_none());
    let staged = scratch(pid, &dir).unwrap();
    assert!(
        staged.is_empty(),
        "duplicate holds opened anonymous scratch: {staged:?}"
    );
    assert_eq!(length(), committed_end);

    // Clean transport EOF before finish fails the partial upload and gives
    // back just its reservation. The finished request still withholds EOF.
    drop(partial_eof);
    assert_eq!(
        result(&mut partial).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let bad = frames(name("bad"), LARGE, BYTE).map(|mut frame| {
        if frame.finish_write {
            *frame.data.last_mut().unwrap() ^= 1;
        }
        frame
    });
    let rejected = timeout(RPC, client.write(request(tokio_stream::iter(bad))))
        .await
        .expect("bad duplicate must finish with a status")
        .unwrap_err();
    assert_eq!(rejected.code(), Code::InvalidArgument);
    assert_eq!(length(), committed_end);
    assert!(
        finished.try_join_next().is_none(),
        "owner replied without clean request EOF"
    );
    assert!(scratch(pid, &dir).unwrap().is_empty());

    // A trailing message after finish_write makes the otherwise exact
    // duplicate invalid. A finish flag alone must never earn an ACK.
    timeout(
        START,
        finished_eof.send(WriteRequest {
            write_offset: LARGE as i64,
            ..Default::default()
        }),
    )
    .await
    .expect("deliver a trailing message after finish_write")
    .expect("owner accepted finish_write without checking EOF");
    drop(finished_eof);
    assert_eq!(
        result(&mut finished).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    upload(&mut client, name("retry"), LARGE, BYTE).await;
    assert_eq!(length(), committed_end);
    assert!(scratch(pid, &dir).unwrap().is_empty());
    drop(client);
    stop(service);

    let (service, _) = owner(&root, &dir, true, QUOTA);
    let mut client = connect(service.ready.address.into()).await;
    query(&mut client, &name("retry"), Some(LARGE)).await;
    verify(&mut client, &resource, LARGE, BYTE).await;
    assert_eq!(length(), committed_end);
    drop(client);
    stop(service);
}
