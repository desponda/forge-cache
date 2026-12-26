use super::*;
use crate::cas_dir::Dir;
use tokio::sync::oneshot;

fn growth() -> Request {
    Request {
        generation: 0x0807_0605_0403_0201,
        weight: 256,
        ports: [0x1234, 0x5678, 0x9abc],
    }
}

fn replacement_frame(opcode: u8) -> [u8; 72] {
    let mut frame = [0; 72];
    frame[16] = opcode;
    frame[18] = 3;
    frame[24] = 4;
    frame[32] = 5;
    frame[40..].fill(6);
    frame
}

#[test]
fn growth_request_keeps_its_existing_sixteen_bytes() {
    let valid = [
        1, 2, 3, 4, 5, 6, 7, 8, 0, 1, 0x34, 0x12, 0x78, 0x56, 0xbc, 0x9a,
    ];
    assert_eq!(growth().encode(), valid);
    assert_eq!(Request::decode(valid).unwrap(), growth());
    for (generation, weight) in [(0, 4), (1, 0), (1, 257)] {
        let invalid = Request {
            generation,
            weight,
            ..growth()
        };
        assert!(Request::decode(invalid.encode()).is_err());
    }
}

#[test]
fn both_reply_formats_keep_the_status_byte_and_bound_the_message() {
    for kind in [Kind::Growth, Kind::Replacement] {
        assert_eq!(reply_message(b"\0ready", kind).unwrap(), "ready");
        assert_eq!(
            reply_message(b"\x01refused", kind).unwrap_err().to_string(),
            "refused"
        );
        assert!(reply_message(&[], kind).is_err());
        assert!(reply_message(&[0], kind).is_err());
        assert!(reply_message(&[2, b'x'], kind).is_err());
        assert!(reply_message(&[0, 255], kind).is_err());
        let mut max = vec![b'1'; LIMIT as usize];
        max[0] = 0;
        assert_eq!(reply_message(&max, kind).unwrap().len(), LIMIT as usize - 1);
        max.push(b'2');
        assert!(reply_message(&max, kind).is_err());
    }
}

#[tokio::test]
async fn growth_and_resume_do_not_wait_for_a_write_half_close() {
    let (mut server, mut client) = UnixStream::pair().unwrap();
    let mut kind = Kind::Growth;
    client.write_all(&growth().encode()).await.unwrap();
    assert_eq!(
        receive(&mut server, &mut kind).await.unwrap(),
        Incoming::Grow(growth())
    );
    assert!(matches!(kind, Kind::Growth));

    let (mut server, mut client) = UnixStream::pair().unwrap();
    client.write_all(&replacement_frame(2)).await.unwrap();
    assert_eq!(
        receive(&mut server, &mut kind).await.unwrap(),
        Incoming::Replace(Change {
            operation: Operation::Resume,
            generation: 4,
            attempt: 5,
            owner: 3,
            candidate: [6; 32],
        })
    );
    assert!(matches!(kind, Kind::Replacement));
}

#[tokio::test]
async fn short_replacement_commands_require_write_eof_at_the_exact_frame_boundary() {
    for (opcode, operation) in [
        (1, Operation::Begin),
        (3, Operation::Abort),
        (4, Operation::Restore),
    ] {
        let frame = replacement_frame(opcode);
        for (input, exact) in [
            (frame.to_vec(), true),
            (frame[..71].to_vec(), false),
            ([frame.as_slice(), &[0]].concat(), false),
        ] {
            let (mut server, mut client) = UnixStream::pair().unwrap();
            client.write_all(&input).await.unwrap();
            client.shutdown().await.unwrap();
            let mut kind = Kind::Growth;
            let request = receive(&mut server, &mut kind).await;
            assert!(matches!(kind, Kind::Replacement));
            if exact {
                assert!(
                    matches!(request.unwrap(), Incoming::Replace(change) if change.operation == operation)
                );
                // The half close still leaves the operator able to read its reply.
                respond(&mut server, kind, Ok("state=done".into())).await;
                let mut reply = [0; 11];
                client.read_exact(&mut reply).await.unwrap();
                assert_eq!(&reply, b"\0state=done");
            } else {
                assert!(request.is_err());
            }
        }
    }
}

#[tokio::test]
async fn resume_refuses_buffered_trailing_input_and_early_disconnect() {
    for close in [false, true] {
        let (mut server, mut client) = UnixStream::pair().unwrap();
        let mut frame = replacement_frame(2).to_vec();
        if close {
            client.write_all(&frame).await.unwrap();
            client.shutdown().await.unwrap();
        } else {
            frame.push(0);
            client.write_all(&frame).await.unwrap();
        }
        let mut kind = Kind::Growth;
        let error = receive(&mut server, &mut kind).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            if close {
                "replacement resume client disconnected"
            } else {
                "extra bytes after replacement request"
            },
        );
    }
}

#[tokio::test]
async fn a_running_operation_refuses_eligible_clients_and_ignores_other_uids() {
    for authorized in [true, false] {
        let root = Dir::new();
        let mut socket = Socket::bind(&root.0).unwrap();
        let (address, uid) = repair_status::local_endpoint(&root.0, "grow").unwrap();
        if !authorized {
            socket.uid = uid ^ 1;
        }
        let mut stream = UnixStream::connect_addr(&address).await.unwrap();
        let (release, held) = oneshot::channel::<()>();
        let running = while_busy(&socket, Kind::Growth, async {
            held.await?;
            Ok(Ok("original operation finished".into()))
        });
        let probe = async {
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).await.unwrap();
            if authorized {
                assert_eq!(
                    bytes.as_slice(),
                    b"\x01live growth refused: a live growth operation is already running",
                );
            } else {
                assert!(bytes.is_empty());
            }
            release.send(()).unwrap();
        };
        let (result, ()) = timeout(HANDSHAKE, async { tokio::join!(running, probe) })
            .await
            .unwrap();
        assert_eq!(result.unwrap().unwrap(), "original operation finished");
    }
}
