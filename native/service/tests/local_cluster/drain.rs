use super::{RPC, STOP, Service, api, request};
use crate::wire::google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient};
use hyper_util::rt::TokioIo;
use std::{io, sync::Mutex};
use tokio::{net::TcpStream, sync::mpsc, time::timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Endpoint;

#[path = "../../examples/forge-verify/operator/shutdown/h2_observer.rs"]
mod h2_observer;

const FRAME: usize = 64 << 10;
const PREFIX_FRAMES: usize = 8;

pub(super) fn payload() -> Vec<u8> {
    (0_u32..((PREFIX_FRAMES * FRAME + 35) as u32))
        .map(|i| (i ^ (i >> 8) ^ (i >> 16)) as u8)
        .collect()
}

pub(super) async fn finish_upload(mut service: Service, digest: &api::Digest, bytes: &[u8]) {
    let router = service.ready.address;
    let socket = timeout(RPC, TcpStream::connect(router))
        .await
        .unwrap()
        .unwrap();
    let (socket, mut trace) = h2_observer::Observed::new(socket);
    let socket = Mutex::new(Some(socket));
    let connector = tower::service_fn(move |_| {
        let socket = socket.lock().unwrap().take();
        async move {
            socket
                .map(TokioIo::new)
                .ok_or_else(|| io::Error::other("held upload must stay on its first connection"))
        }
    });
    let channel = timeout(
        RPC,
        Endpoint::from_shared(format!("http://{router}"))
            .unwrap()
            .connect_with_connector(connector),
    )
    .await
    .unwrap()
    .unwrap();

    let mut client = ByteStreamClient::new(channel);
    let (tx, rx) = mpsc::channel(PREFIX_FRAMES + 1);
    let (prefix, tail) = bytes.as_chunks::<FRAME>();
    assert_eq!((prefix.len(), tail.len()), (PREFIX_FRAMES, 35));
    for (index, data) in prefix.iter().enumerate() {
        tx.try_send(WriteRequest {
            resource_name: if index == 0 {
                format!(
                    "uploads/launcher-drain/blobs/{}/{}",
                    digest.hash, digest.size_bytes
                )
            } else {
                String::new()
            },
            write_offset: (index * FRAME) as i64,
            data: data.to_vec(),
            finish_write: false,
        })
        .unwrap();
    }

    let write = timeout(RPC, client.write(request(ReceiverStream::new(rx))));
    tokio::pin!(write);

    // This connection has only one RPC. Returned stream credit proves the
    // router polled its request body before we signal the launcher.
    let admitted = timeout(
        RPC,
        trace.wait_for(|state| {
            state.upload_credit > 0 || state.goaway.is_some() || state.upload_reset
        }),
    );
    let state = tokio::select! {
        state = admitted => *state.expect("upload credit deadline").expect("upload connection closed"),
        reply = &mut write => panic!("upload completed before its final frame: {reply:?}"),
    };
    assert!(
        state.upload_credit > 0 && state.goaway.is_none() && !state.upload_reset,
        "{state:?}"
    );

    service.signal_terminate(RPC).expect("signal the launcher");
    let draining = timeout(
        RPC,
        trace.wait_for(|state| state.goaway.is_some() || state.upload_reset),
    );
    let state = tokio::select! {
        state = draining => *state.expect("router GOAWAY deadline").expect("upload connection closed"),
        reply = &mut write => panic!("upload completed before router GOAWAY: {reply:?}"),
    };
    assert!(
        matches!(state.goaway, Some((1.., 0))) && !state.upload_reset && !state.upload_headers,
        "{state:?}"
    );

    tx.try_send(WriteRequest {
        write_offset: (prefix.len() * FRAME) as i64,
        data: tail.to_vec(),
        finish_write: true,
        ..Default::default()
    })
    .unwrap();
    drop(tx);
    let reply = write
        .await
        .expect("draining upload deadline")
        .expect("draining upload must succeed");
    assert_eq!(reply.into_inner().committed_size, digest.size_bytes);

    // Keep driving HTTP/2 while the supervisor drains and reaps the roles.
    let exit = tokio::task::spawn_blocking(move || service.wait(STOP))
        .await
        .unwrap()
        .expect("clean exit after the acknowledged upload");
    assert!(exit.status.success(), "{exit:?}");
}
