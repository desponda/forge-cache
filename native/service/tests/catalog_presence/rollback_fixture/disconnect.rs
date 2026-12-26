//! A pinned pending owner resets an established connection before replying.

use super::*;
use std::future::poll_fn;
use tokio::{net::TcpStream, sync::oneshot};
use tonic::codegen::Bytes;

const REQUEST_LIMIT: usize = 4096;
// Independent bucket rank 0xb5135aeada528144 exceeds the retained cutoff.
const SECOND: &[u8] = b"concurrent-move-b";

async fn open(listener: &TcpListener) -> h2::server::Connection<TcpStream, Bytes> {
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
    h2::server::handshake(socket)
        .await
        .expect("establish owner HTTP/2 connection")
}

async fn pinned_write(
    connection: &mut h2::server::Connection<TcpStream, Bytes>,
    enrolled: [u8; 32],
    payload: &[u8],
) -> h2::server::SendResponse<Bytes> {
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
    assert_eq!(item.digest.as_ref(), Some(&api_digest(payload)));
    assert_eq!(item.data.as_slice(), payload);
    assert_eq!(item.compressor, 0);
    unanswered
}

// Establish a round trip after the complete request, without ever starting
// a response. Otherwise the reset can race an outstanding HTTP/2 control
// write. A closed stream alone is insufficient evidence for an abort.
async fn before_reset(connection: &mut h2::server::Connection<TcpStream, Bytes>) {
    let mut ping = connection.ping_pong().expect("one reset per connection");
    tokio::select! {
        ack = ping.ping(h2::Ping::opaque()) => {
            ack.expect("router acknowledged the request-side barrier");
        }
        closed = poll_fn(|cx| connection.poll_closed(cx)) => {
            panic!("pending connection closed before the reset barrier: {closed:?}");
        }
    }
}

async fn accept_pinned_write_and_reset(listener: &TcpListener, enrolled: [u8; 32]) {
    let mut connection = open(listener).await;
    let unanswered = pinned_write(&mut connection, enrolled, MOVING).await;
    before_reset(&mut connection).await;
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
    let after = fixture.status();
    written.unwrap_or_else(|error| {
        panic!("active owners must acknowledge after reset: {error:?}, catalog: {after}");
    });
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

fn acknowledge(mut reply: h2::server::SendResponse<Bytes>, payload: &[u8]) {
    let response = api::BatchUpdateBlobsResponse {
        responses: vec![api::batch_update_blobs_response::Response {
            digest: Some(api_digest(payload)),
            status: None,
        }],
    };
    let mut frame = vec![0];
    frame.extend_from_slice(&(response.encoded_len() as u32).to_be_bytes());
    response.encode(&mut frame).unwrap();
    let headers = http::Response::builder()
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let mut stream = reply.send_response(headers, false).unwrap();
    stream.send_data(frame.into(), false).unwrap();
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
    stream.send_trailers(trailers).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_resets_on_one_router_share_the_exact_abort() {
    let mut fixture = Fixture::start().await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    for payload in [MOVING, SECOND] {
        assert_blob(reader, payload, Code::NotFound).await;
    }
    let prepared = fixture.prepare();
    assert_eq!(prepared["objects"], 1);
    assert_eq!(prepared["aborts"], 0);

    let mut targets = Vec::new();
    for slot in 0..2 {
        let owner = fixture.owners[3 + slot].as_ref().unwrap();
        let (address, enrolled) = (owner.ready.address, pin(owner).await);
        fixture.stop_target(slot);
        targets.push((TcpListener::bind(address).await.unwrap(), enrolled));
    }
    let [(first, first_pin), (second, second_pin)] = targets.try_into().unwrap();
    let (waiting, received) = oneshot::channel();
    let (release, reset) = oneshot::channel();

    // Each owner has its own TCP connection. The first owner admits SECOND
    // through to the second owner and then resets MOVING on its first hop.
    let first_owner = async {
        let mut connection = open(&first).await;
        acknowledge(
            pinned_write(&mut connection, first_pin, SECOND).await,
            SECOND,
        );
        let unanswered = pinned_write(&mut connection, first_pin, MOVING).await;
        before_reset(&mut connection).await;
        drop(connection);
        drop(unanswered);
    };
    let second_owner = async {
        let mut connection = open(&second).await;
        let unanswered = pinned_write(&mut connection, second_pin, SECOND).await;
        before_reset(&mut connection).await;
        waiting.send(()).unwrap();
        tokio::select! {
            signal = reset => signal.expect("release second destination reset"),
            closed = poll_fn(|cx| connection.poll_closed(cx)) => {
                panic!("second pending write closed before first succeeded: {closed:?}");
            }
        }
        drop(connection);
        drop(unanswered);
    };
    let leading_write = async {
        received
            .await
            .expect("second write held on the prepared placement");
        write_blob(writer, MOVING)
            .await
            .expect("first write must abort and succeed");
        let after = fixture.status();
        let mut expected = prepared.clone();
        assert!(after["revision"].as_i64().unwrap() > prepared["revision"].as_i64().unwrap());
        expected["revision"] = after["revision"].clone();
        expected["state"] = Value::from("active");
        expected["aborts"] = Value::from(1);
        expected["objects"] = Value::from(2);
        for key in ["destination", "weight", "worker_revision"] {
            expected[key] = Value::Null;
        }
        assert_eq!(after, expected);
        release.send(()).unwrap();
        expected
    };
    let (_, _, mut expected, result) = timeout(CALL, async {
        tokio::join!(
            first_owner,
            second_owner,
            leading_write,
            write_blob(writer, SECOND)
        )
    })
    .await
    .expect("both original uploads and ordered resets must finish");
    // Keep both listener sockets bound through both client results.
    drop((first, second));
    result.expect("second write must reuse the exact abort without a retry");
    expected["objects"] = Value::from(3);
    assert_eq!(expected["repairs"], 0);
    assert_eq!(fixture.status(), expected);
    for payload in [MOVING, SECOND] {
        assert_blob(reader, payload, Code::Ok).await;
    }
    fixture.assert_seed_on_opposite_router().await;

    for slot in 0..3 {
        let owner = fixture.owners[slot].as_mut().unwrap();
        let enrolled = pin(owner).await;
        stop(owner);
        let dir = fixture.root.path().join(format!("rollback-owner-{slot}"));
        *owner = fixture
            .root
            .start(fixture.root.owner(&dir, 0), START)
            .unwrap();
        assert_eq!(pin(owner).await, enrolled);
        for payload in [SEED, MOVING, SECOND] {
            assert_blob(owner.ready.address, payload, Code::Ok).await;
        }
    }
    fixture.shutdown().await;
}
