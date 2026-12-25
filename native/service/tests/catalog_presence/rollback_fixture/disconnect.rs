//! A pinned pending owner resets an established connection before replying.

use super::*;
use std::future::poll_fn;

const REQUEST_LIMIT: usize = 4096;

async fn accept_pinned_write_and_reset(listener: &TcpListener, enrolled: [u8; 32]) {
    let (socket, peer) = listener
        .accept()
        .await
        .expect("accept pending owner connection");
    assert!(peer.ip().is_loopback());
    // Linux closes this socket with TCP RST. Do not send a gRPC status,
    // an HTTP/2 stream reset, or a graceful shutdown frame.
    socket
        .set_zero_linger()
        .expect("configure abortive socket close");
    let mut connection = h2::server::handshake(socket)
        .await
        .expect("establish owner HTTP/2 connection");
    let (request, unanswered) = connection
        .accept()
        .await
        .expect("a request on the established connection")
        .expect("valid HTTP/2 request");
    assert_eq!(request.method(), http::Method::POST);
    assert_eq!(request.uri().path(), WRITE);
    let expected_pin: String = enrolled.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut pins = request.headers().get_all(REPLICA).iter();
    assert_eq!(
        pins.next().map(|pin| pin.as_bytes()),
        Some(expected_pin.as_bytes())
    );
    assert!(pins.next().is_none(), "duplicate replica pin");

    let mut body = request.into_body();
    let receive = async {
        let mut bytes = Vec::new();
        while let Some(frame) = body.data().await {
            let frame = frame.expect("receive owner request data");
            assert!(
                frame.len() <= REQUEST_LIMIT - bytes.len(),
                "oversized owner request"
            );
            bytes.extend_from_slice(&frame);
        }
        bytes
    };
    let bytes = tokio::select! {
        bytes = receive => bytes,
        closed = poll_fn(|cx| connection.poll_closed(cx)) => {
            panic!("owner connection closed before the complete write was received: {closed:?}");
        }
    };
    assert!(bytes.len() >= 5, "missing gRPC message header");
    assert_eq!(bytes[0], 0, "expected an uncompressed gRPC message");
    let declared = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    assert_eq!(
        declared,
        bytes.len() - 5,
        "expected exactly one complete message"
    );
    let upload = api::BatchUpdateBlobsRequest::decode(&bytes[5..]).expect("decode moving write");
    assert!(upload.instance_name.is_empty());
    assert_eq!(upload.digest_function, 1);
    let [item] = upload.requests.as_slice() else {
        panic!("expected one moving blob");
    };
    assert_eq!(item.digest.as_ref(), Some(&api_digest(MOVING)));
    assert_eq!(item.data.as_slice(), MOVING);
    assert_eq!(item.compressor, 0);
    // Drop the transport while the response is still unstarted.
    drop(connection);
    drop(unanswered);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn established_pending_owner_reset_aborts_and_publishes_on_the_active_triple() {
    let mut fixture = Fixture::start().await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    let slot = 1;
    let owner = fixture.owners[3 + slot].as_ref().unwrap();
    let address = owner.ready.address;
    let enrolled = pin(owner).await;
    assert_blob(reader, MOVING, Code::NotFound).await;

    let prepared = fixture.prepare();
    assert_eq!(prepared["acks"], 2);
    assert_eq!(prepared["objects"], 1);
    assert_eq!(prepared["aborts"], 0);
    fixture.stop_target(slot);
    let listener = TcpListener::bind(address)
        .await
        .expect("bind enrolled pending endpoint");
    let (received, written) = tokio::join!(
        timeout(CALL, accept_pinned_write_and_reset(&listener, enrolled)),
        write_blob(writer, MOVING),
    );
    received.expect("pending owner must see the complete pinned request");
    // Keeping the listening socket open through the RPC rules out a
    // subsequent TCP connection refusal as the source of the rollback.
    drop(listener);
    written.expect("confirmed rollback should let all active owners acknowledge");

    let after = fixture.status();
    assert!(after["revision"].as_i64().unwrap() > prepared["revision"].as_i64().unwrap());
    let mut expected = prepared;
    expected["revision"] = after["revision"].clone();
    expected["state"] = Value::from("active");
    expected["aborts"] = Value::from(1);
    expected["objects"] = Value::from(2);
    for field in ["destination", "weight", "worker_revision"] {
        expected[field] = Value::Null;
    }
    assert_eq!(after, expected);
    assert_blob(reader, MOVING, Code::Ok).await;
    for port in fixture.groups[0] {
        assert_blob(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
            MOVING,
            Code::Ok,
        )
        .await;
    }
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), after);
    fixture.shutdown().await;
}
