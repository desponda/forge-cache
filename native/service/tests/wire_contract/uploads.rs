use super::*;
use http2_frames::{Observed, Trace};
use hyper_util::rt::TokioIo;
use std::{
    io,
    sync::{Arc, Mutex},
};
use tokio::net::TcpStream;

async fn observed_client(address: SocketAddr) -> (WireClient, Trace) {
    let socket = timeout(RPC, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let (socket, trace) = Observed::new(socket, true);
    let socket = Arc::new(Mutex::new(Some(socket)));
    let connector = tower::service_fn(move |_| {
        let socket = socket.lock().unwrap().take();
        async move {
            socket
                .map(TokioIo::new)
                .ok_or_else(|| io::Error::other("upload wave attempted another connection"))
        }
    });
    let channel = timeout(
        RPC,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_with_connector(connector),
    )
    .await
    .expect("upload wave connection deadline")
    .unwrap();
    (
        WireClient {
            grpc: Grpc::new(channel),
            address,
        },
        trace,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_large_uploads_leave_same_connection_credit_for_four_active_writes() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("wave-owner").unwrap();
    let (owner, mut probe) = start(&root, &dir, false).await;
    let small = Blob::new([0, 1, 255]);
    let big = Blob::new(vec![13; BATCH_BYTES / 2]);
    batch_write(&mut probe, &[&small, &big]).await;

    let (client, mut trace) = observed_client(probe.address).await;
    timeout(RPC, trace.received.wait_for(|flow| flow.ack))
        .await
        .unwrap()
        .unwrap();
    let mut writers = JoinSet::new();
    let mut active = Vec::with_capacity(4);

    for id in 0..4 {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(write_frame(
            &small.upload(&format!("active-{id}")),
            0,
            false,
            &small.data[..1],
        ))
        .unwrap();
        active.push(tx);
        let mut writer = client.clone();
        writers.spawn(async move {
            let reply = timeout(
                RPC,
                writer.write_request(timed_request(ReceiverStream::new(rx), RPC)),
            )
            .await
            .expect("active upload deadline")
            .unwrap();
            (id, WriteState::decode(reply.as_slice()).unwrap().size)
        });
    }
    timeout(
        RPC,
        trace.sent.wait_for(|flow| {
            flow.streams[..4]
                .iter()
                .all(|stream| stream.headers == 1 && stream.data > 0 && !stream.end)
        }),
    )
    .await
    .expect("four initial request fragments on one connection")
    .unwrap();
    wait_for_transfer_pressure(&mut probe).await;

    let queued = Instant::now();
    for id in 4..8 {
        let mut writer = client.clone();
        let body = write_frame(&big.upload(&format!("queued-{id}")), 0, true, &big.data);
        writers.spawn(async move {
            let reply = write(&mut writer, vec![body]).await.unwrap();
            (id, WriteState::decode(reply.as_slice()).unwrap().size)
        });
    }
    timeout(
        Duration::from_secs(1),
        trace.sent.wait_for(|flow| {
            flow.streams[4..8]
                .iter()
                .all(|stream| stream.headers == 1 && stream.data > 0 && !stream.end)
        }),
    )
    .await
    .expect("four queued uploads must start without finishing")
    .unwrap();
    sleep_until(queued + Duration::from_millis(200)).await;
    let state = trace.sent.borrow().clone();
    assert!(state.open);
    assert!(
        state.streams[..8]
            .iter()
            .all(|stream| stream.headers == 1 && !stream.end && stream.reset.is_none())
    );
    assert!(
        trace.received.borrow().streams[..8]
            .iter()
            .all(|stream| stream.headers == 0)
    );

    for writer in active {
        writer
            .try_send(write_frame("", 1, true, &small.data[1..]))
            .unwrap();
    }
    let mut results = Vec::with_capacity(8);
    while let Some(item) = writers.join_next().await {
        results.push(item.unwrap());
    }
    results.sort_unstable();
    assert_eq!(
        results,
        (0..8)
            .map(|id| (
                id,
                if id < 4 {
                    small.digest.size
                } else {
                    big.digest.size
                }
            ))
            .collect::<Vec<_>>()
    );
    assert!(
        trace.sent.borrow().streams[..8]
            .iter()
            .all(|stream| stream.end)
    );
    assert!(
        trace.sent.borrow().streams[8..]
            .iter()
            .all(|stream| stream.headers == 0)
    );
    read_payload(&mut probe, &small.resource(), 0, 0, &small.data)
        .await
        .unwrap();
    read_payload(&mut probe, &big.resource(), 0, 0, &big.data)
        .await
        .unwrap();
    drop((probe, client));
    stop(owner);
}
