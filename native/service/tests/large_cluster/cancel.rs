//! Cancel one verified scratch replay while another stays flow controlled.
use super::*;
use h2::{Reason, RecvStream, SendStream, client::SendRequest};
use prost::{Message, bytes::Bytes};
use std::{future::poll_fn, task::Poll};
use tokio::{net::TcpStream, time::timeout_at};
use tonic::codegen::http as wire_http;

const SCRATCH_BUSY: &str = "read scratch capacity unavailable";
const READ: &str = "/google.bytestream.ByteStream/Read";

async fn park_read(
    sender: &SendRequest<Bytes>,
    address: SocketAddrV4,
    blob: &str,
) -> (SendStream<Bytes>, RecvStream) {
    let read = ReadRequest {
        resource_name: blob.to_owned(),
        ..Default::default()
    };
    let mut body = Vec::with_capacity(5 + read.encoded_len());
    body.push(0);
    body.extend_from_slice(&(read.encoded_len() as u32).to_be_bytes());
    read.encode(&mut body).unwrap();
    let call = wire_http::Request::post(format!("http://{address}{READ}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
        .unwrap();
    let (headers, mut stream) = sender
        .clone()
        .ready()
        .await
        .unwrap()
        .send_request(call, false)
        .unwrap();
    stream.send_data(body.into(), true).unwrap();
    let reply = headers.await.expect("parked read headers");
    assert_eq!(reply.status(), wire_http::StatusCode::OK);
    assert!(
        !reply.headers().contains_key("grpc-status"),
        "the router must open a verified response: {:?}",
        reply.headers()
    );
    (stream, reply.into_body())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual large routed-read transport test on isolated Linux scratch"]
async fn cancelled_zero_window_large_read_releases_one_scratch_slot() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let owners: [Service; 3] = std::array::from_fn(|i| {
        let dir = root.store(&format!("owner-{i}")).unwrap();
        owner(&root, &dir, 0, 64 << 20, false)
    });
    let peers = owners.each_ref().map(|owner| owner.ready.address.port());
    let cluster = router(&root, &authority, &scratch, 0, peers, false);
    let address = cluster.ready.address;
    let mut healthy = Streams::new(connect(address).await);
    let digest = large_digest(DEFAULT_SIZE);
    let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    let upload = format!("uploads/park-and-cancel/{blob}");
    let reply = timeout(
        RPC,
        healthy.write(request(upload_frames(upload, DEFAULT_SIZE), None)),
    )
    .await
    .expect("strict seed deadline")
    .expect("strict seed acknowledgement")
    .into_inner();
    assert_eq!(reply.committed_size, digest.size_bytes);

    let socket = timeout(START, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let (sender, connection) = timeout(
        START,
        h2::client::Builder::new()
            .initial_window_size(0)
            .handshake(socket),
    )
    .await
    .unwrap()
    .unwrap();
    let mut drivers = tokio::task::JoinSet::new();
    drivers.spawn(connection);
    // Complete the entire experiment before either parked read's 25-second
    // replay watchdog can free its slot independently of the reset.
    let handoff = tokio::time::Instant::now() + Duration::from_secs(20);
    timeout_at(handoff, async {
        let (mut first, first_body) = park_read(&sender, address, &blob).await;
        let (mut second, mut second_body) = park_read(&sender, address, &blob).await;
        let tail = ReadRequest {
            resource_name: blob,
            read_offset: (DEFAULT_SIZE - 17) as i64,
            read_limit: 17,
        };
        let refused = healthy
            .read(request(tail.clone(), None))
            .await
            .expect_err("two parked replays should own both scratch slots");
        assert_eq!(
            (refused.code(), refused.message()),
            (Code::ResourceExhausted, SCRATCH_BUSY)
        );
        first.send_reset(Reason::CANCEL);
        drop(first_body);

        // The reset and the next request travel on different connections.
        // Allow their server-side handlers to race, but retry only the exact
        // local pressure refusal and bound both the attempts and the time.
        let mut recovered = None;
        for _ in 0..64 {
            match healthy.read(request(tail.clone(), None)).await {
                Ok(reply) => {
                    recovered = Some(reply.into_inner());
                    break;
                }
                Err(error)
                    if (error.code(), error.message())
                        == (Code::ResourceExhausted, SCRATCH_BUSY) =>
                {
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("read failed after resetting its sibling: {error}"),
            }
        }
        let mut body = recovered.expect("cancel did not release scratch capacity");
        verify_frames(&mut body, DEFAULT_SIZE - 17, DEFAULT_SIZE).await;
        poll_fn(|cx| {
            assert!(
                second_body.poll_data(cx).is_pending(),
                "the untouched zero-window response must remain parked"
            );
            Poll::Ready(())
        })
        .await;
        second.send_reset(Reason::CANCEL);
    })
    .await
    .expect("cancellation and verified recovery before replay expiration");
    drivers.shutdown().await;
    stop(cluster);
    owners.into_iter().for_each(stop);
}
