//! Bind delegation to the authority's ACK policy and reject an offline
//! replacement that changes a pinned owner identity.
use super::*;
use forge_service::store::Store;
use std::{
    fs::File,
    io,
    net::{Ipv4Addr, TcpListener as PortReservation},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinSet,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status};

const WRONG_AUTHORITY: &str = "wrong storage member";
const WRONG_GENERATION: &str = "edge membership changed unexpectedly";
const FRAME_BYTES: usize = 64 * 1024;
const STREAM_DEADLINE: Duration = Duration::from_secs(28);

fn stable_candidates(first: u16, last: u16) -> impl Iterator<Item = u16> {
    (1024..first)
        .rev()
        .take(32)
        .chain((last.max(1023)..=u16::MAX).skip(1).take(32))
}

fn reserve_stable_endpoints() -> io::Result<[PortReservation; 4]> {
    // This fixture reuses the same three owner ports and authority port
    // across outages. Sibling tests bind port zero, and clients also use
    // the kernel's ephemeral pool. Stay outside that pool while offline.
    let range = fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")?;
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Linux ephemeral port range",
        )
    };
    let mut bounds = range.split_ascii_whitespace();
    let first = bounds
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(invalid)?;
    let last = bounds
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(invalid)?;
    if first == 0 || first > last || bounds.next().is_some() {
        return Err(invalid());
    }

    let mut reservations = Vec::with_capacity(4);
    for port in stable_candidates(first, last) {
        match PortReservation::bind((Ipv4Addr::LOCALHOST, port)) {
            Ok(listener) => reservations.push(listener),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
        if reservations.len() == 4 {
            break;
        }
    }
    reservations.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("could not reserve four loopback ports outside {first}..={last}"),
        )
    })
}

fn release(reservation: PortReservation) -> u16 {
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    port
}

// Only the held upload uses this HTTP/2 connection. A stream WINDOW_UPDATE
// proves the edge polled request DATA. Client-side body polling alone would
// only show that the sender encoded a frame.
async fn observe_upload_credit(
    edge_address: SocketAddrV4,
    relay: &mut JoinSet<io::Result<()>>,
) -> (SocketAddrV4, oneshot::Receiver<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr().unwrap().port());
    let (credited, observed) = oneshot::channel();
    relay.spawn(async move {
        let (client, _) = listener.accept().await?;
        let server = TcpStream::connect(edge_address).await?;
        let (mut client_input, mut client_output) = client.into_split();
        let (mut server_input, mut server_output) = server.into_split();
        let copy_request = tokio::io::copy(&mut client_input, &mut server_output);
        let copy_response = async {
            let mut credited = Some(credited);
            let mut frame = [0; 9];
            // The client does not negotiate a larger HTTP/2 frame size.
            let mut payload = [0; 16 * 1024];
            loop {
                server_input.read_exact(&mut frame).await?;
                let size = u32::from_be_bytes([0, frame[0], frame[1], frame[2]]) as usize;
                let body = payload
                    .get_mut(..size)
                    .ok_or_else(|| io::Error::other("unexpected HTTP/2 frame size"))?;
                server_input.read_exact(body).await?;
                client_output.write_all(&frame).await?;
                client_output.write_all(body).await?;
                let stream = u32::from_be_bytes(frame[5..9].try_into().unwrap()) & 0x7fff_ffff;
                if frame[3] == 0x08
                    && size == 4
                    && stream != 0
                    && let Some(credited) = credited.take()
                {
                    let _ = credited.send(());
                }
            }
        };
        tokio::select! {
            result = copy_request => result.map(|_| ()),
            result = copy_response => result,
        }
    });
    (address, observed)
}

fn authority(
    root: &TestRoot,
    path: &Path,
    port: u16,
    ports: [u16; 3],
    acknowledgements: u8,
) -> Service {
    let mut command = root.router(path, port, &[ports]);
    command.env("FORGE_MIRROR_ACKS", acknowledgements.to_string());
    let service = root.start(command, START).expect("start action authority");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn edge(path: &Path, port: u16, acknowledgements: u8) -> Command {
    let mut command = cli(path, "cluster-live-edge");
    command
        .arg("0")
        .arg(port.to_string())
        .env("FORGE_MIRROR_ACKS", acknowledgements.to_string());
    command
}

fn refuse_start(root: &TestRoot, command: Command) {
    let error = match root.start(command, START) {
        Ok(_) => panic!("live edge accepted a mismatched acknowledgement policy"),
        Err(error) => error,
    };
    let exit = error.exit.as_ref().unwrap_or_else(|| panic!("{error}"));
    assert_eq!(exit.status.code(), Some(1), "{error}");
    assert!(exit.stdout.is_empty(), "{error}");
    assert!(
        exit.stderr
            .contains("action authority differs from edge placement or port"),
        "{error}"
    );
    assert!(error.cleanup_error.is_none(), "{error}");
}

async fn batch(client: &Channel, blob: &Blob) -> Result<(), Status> {
    let reply = ContentAddressableStorageClient::new(client.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await?
        .into_inner();
    let [row]: [_; 1] = reply.responses.try_into().expect("one batch response");
    assert_eq!(row.digest.as_ref(), Some(&blob.digest));
    if let Some(status) = row.status
        && status.code != 0
    {
        return Err(Status::new(Code::from_i32(status.code), status.message));
    }
    Ok(())
}

async fn stream(client: &Channel, blob: &Blob) -> Result<i64, Status> {
    let frame = WriteRequest {
        resource_name: format!(
            "uploads/edge-policy/blobs/{}/{}",
            blob.digest.hash, blob.digest.size_bytes
        ),
        finish_write: true,
        data: blob.bytes.clone(),
        ..Default::default()
    };
    Ok(ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter([frame]))
        .await?
        .into_inner()
        .committed_size)
}

async fn put_action(
    client: &Channel,
    key: &Digest,
    value: &ActionResult,
) -> Result<ActionResult, Status> {
    ActionCacheClient::new(client.clone())
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(value.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .map(tonic::Response::into_inner)
}

async fn expect_pin_refusal<T: std::fmt::Debug>(
    operation: &str,
    call: impl AsyncFn() -> Result<T, Status>,
) {
    timeout(START, async {
        loop {
            let error = call()
                .await
                .expect_err("the authority accepted a stale edge pin");
            assert_eq!(error.code(), Code::Unavailable, "{operation}: {error}");
            if error.message() == WRONG_AUTHORITY {
                break;
            }
            // A temporary disconnection cannot satisfy the assertion.
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{operation} never returned an authority pin refusal"));
}

fn expect_generation_refusal(error: Status) {
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(error.message(), WRONG_GENERATION);
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("policy-actions").unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let [a, b, c, authority_port] =
        reserve_stable_endpoints().expect("reserve stable fixture ports");
    let mut owner_ports = [a, b, c].into_iter();
    let owners = dirs
        .each_ref()
        .map(|path| owner(&root, path, release(owner_ports.next().unwrap())));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let initial = Placement::initial(1).unwrap();
    let (
        seed,
        [
            [blocked_batch, blocked_stream],
            [after_replace, control],
            _,
            _,
        ],
        _,
    ) = corpus(&initial.append(WEIGHT).unwrap());
    let known = &seed[0];
    let streamed = &seed[1];

    let port = release(authority_port);
    let strict = authority(&root, &actions, port, ports, 3);
    let members = actions.join("members.v1");
    let original_members = fs::read(&members).unwrap();
    let old_edge = root
        .start(edge(&actions, port, 3), START)
        .expect("start a matching strict edge");
    let stale = channel(old_edge.ready.address);
    write(&stale, std::slice::from_ref(known)).await;
    let name = b"edge-policy action";
    let key = Digest {
        hash: format!("{:x}", Sha256::digest(name)),
        size_bytes: name.len() as i64,
    };
    let action = ActionResult {
        exit_code: 11,
        stdout_digest: Some(known.digest.clone()),
        ..Default::default()
    };
    assert_eq!(put_action(&stale, &key, &action).await.unwrap(), action);
    refuse_start(&root, edge(&actions, port, 2));
    stop(strict);

    let quorum = authority(&root, &actions, port, ports, 2);
    inspect(&actions, 1, &[ports], &initial).await;
    assert_eq!(fs::read(&members).unwrap(), original_members);
    refuse_start(&root, edge(&actions, port, 3));
    let quorum_edge = root
        .start(edge(&actions, port, 2), START)
        .expect("start a matching two-ack edge");
    let current = channel(quorum_edge.ready.address);
    write(&current, std::slice::from_ref(&control)).await;
    assert_eq!(
        stream(&current, streamed).await.unwrap(),
        streamed.digest.size_bytes
    );
    read(&stale, &[(known, true)]).await;

    expect_pin_refusal("batch upload", async || batch(&stale, &blocked_batch).await).await;
    expect_pin_refusal("ByteStream upload", async || {
        stream(&stale, &blocked_stream).await
    })
    .await;
    let changed = ActionResult {
        exit_code: 22,
        ..action.clone()
    };
    expect_pin_refusal("action update", async || {
        put_action(&stale, &key, &changed).await
    })
    .await;
    action_at(&current, &key, &action).await;
    let unchanged = [
        (known, true),
        (&control, true),
        (streamed, true),
        (&blocked_batch, false),
        (&blocked_stream, false),
    ];
    for member in &owners {
        read(&channel(member.ready.address), &unchanged).await;
    }
    drop(stale);
    stop(old_edge);

    let bytes = vec![0x84; 4 * FRAME_BYTES];
    let digest = Sha256::digest(&bytes);
    let raced = Blob {
        digest: Digest {
            hash: format!("{digest:x}"),
            size_bytes: bytes.len() as i64,
        },
        bytes,
        moves: false,
    };
    let mut relay = JoinSet::new();
    let (upload_address, received) =
        observe_upload_credit(quorum_edge.ready.address, &mut relay).await;
    let upload_channel = Endpoint::from_shared(format!("http://{upload_address}"))
        .unwrap()
        .connect_timeout(START)
        .timeout(STREAM_DEADLINE)
        .connect_lazy();
    let (frames, body) = mpsc::channel(4);
    let (prefix, suffix) = raced.bytes.split_at(3 * FRAME_BYTES);
    for (chunk, data) in prefix.as_chunks::<FRAME_BYTES>().0.iter().enumerate() {
        frames
            .try_send(WriteRequest {
                resource_name: if chunk == 0 {
                    format!(
                        "uploads/held-epoch/blobs/{}/{}",
                        raced.digest.hash, raced.digest.size_bytes
                    )
                } else {
                    String::new()
                },
                write_offset: (chunk * FRAME_BYTES) as i64,
                data: data.to_vec(),
                finish_write: false,
            })
            .unwrap();
    }
    let mut upload_client = ByteStreamClient::new(upload_channel);
    let mut pending = Box::pin(upload_client.write(ReceiverStream::new(body)));
    timeout(START, async {
        tokio::select! {
            observed = received => observed.expect("edge released stream receive credit"),
            reply = &mut pending => panic!("upload finished before the prefix witness: {reply:?}"),
        }
    })
    .await
    .expect("held upload prefix was consumed before offline replacement");
    stop(quorum);

    // Keep the selected delegate and ACK policy unchanged while replacing one
    // owner. The original authority has not received a committing frame.
    owners.into_iter().for_each(stop);
    let replacement = root.store("rebuilt-owner").unwrap();
    let mut command = cli(&actions, "rebuild");
    command
        .arg(ports[2].to_string())
        .arg(&dirs[0])
        .arg(&dirs[1])
        .arg(&replacement)
        .env("FORGE_MAX_BYTES", (16 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "1024")
        .env("FORGE_MAX_PARTS", "4096");
    let mut rebuild = Process::start(&mut command, &actions).expect("spawn offline rebuild");
    let report = timeout(MIGRATION, rebuild.wait())
        .await
        .expect("offline rebuild deadline")
        .expect("offline replacement succeeds with the live edge idle");
    assert_eq!(report, "generation=2 rebuilt=3\n");
    inspect(&actions, 2, &[ports], &initial).await;
    assert_ne!(fs::read(&members).unwrap(), original_members);
    let paths = [&dirs[0], &dirs[1], &replacement];
    let owners = std::array::from_fn::<_, 3, _>(|i| owner(&root, paths[i], ports[i]));
    let restored = authority(&root, &actions, port, ports, 2);
    // Reconnect the old delegate to the new listener before releasing EOF.
    // While Busy, a separate lookup uses that delegate without refreshing it.
    let busy = File::open(actions.join("placement.v1")).unwrap();
    busy.try_lock()
        .expect("held upload must leave placement unlocked");
    expect_pin_refusal("delegate reconnect after rebuild", async || {
        ContentAddressableStorageClient::new(current.clone())
            .batch_read_blobs(BatchReadBlobsRequest {
                digest_function: 1,
                digests: vec![known.digest.clone()],
                ..Default::default()
            })
            .await
    })
    .await;
    busy.unlock().expect("release the placement lock");
    frames
        .try_send(WriteRequest {
            resource_name: String::new(),
            write_offset: (3 * FRAME_BYTES) as i64,
            data: suffix.to_vec(),
            finish_write: true,
        })
        .expect("supply the final frame after authority restart");
    drop(frames);
    let error = timeout(START, pending)
        .await
        .expect("reply to the held upload after reopening")
        .expect_err("the replacement authority accepted the old in-flight upload");
    // A new request would be rejected by the edge's lookup. This request
    // passed lookup before rebuild and must reach upstream pin admission.
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(error.message(), WRONG_AUTHORITY);
    drop(upload_client);
    drop(relay);

    let fresh_edge = root
        .start(edge(&actions, port, 2), START)
        .expect("start a fresh edge on the rebuilt generation");
    let fresh = channel(fresh_edge.ready.address);
    read(&fresh, &unchanged).await;
    action_at(&fresh, &key, &action).await;

    let get = ContentAddressableStorageClient::new(current.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![known.digest.clone()],
            ..Default::default()
        })
        .await
        .expect_err("the old edge silently adopted the offline replacement");
    expect_generation_refusal(get);
    expect_generation_refusal(
        batch(&current, &after_replace)
            .await
            .expect_err("the old edge wrote after offline replacement"),
    );
    for member in &owners {
        read(
            &channel(member.ready.address),
            &[(&after_replace, false), (&raced, false), (streamed, true)],
        )
        .await;
    }
    assert_eq!(
        stream(&fresh, &after_replace)
            .await
            .expect("the fresh edge can stream a write on generation two"),
        after_replace.digest.size_bytes
    );
    for member in &owners {
        read(
            &channel(member.ready.address),
            &[(&after_replace, true), (&raced, false)],
        )
        .await;
    }
    let retired = Store::open_existing(&dirs[2], 16 << 20, 1024, 4096)
        .expect("reopen the retired owner's original store");
    for blob in [known, streamed, &control] {
        assert_eq!(
            retired
                .get(Sha256::digest(&blob.bytes).into(), blob.bytes.len() as u64)
                .unwrap()
                .as_deref(),
            Some(blob.bytes.as_slice())
        );
    }
    assert!(
        retired
            .get(digest.into(), raced.bytes.len() as u64)
            .unwrap()
            .is_none()
    );

    drop(fresh);
    drop(current);
    stop(fresh_edge);
    stop(quorum_edge);
    stop(restored);
    owners.into_iter().for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_fences_ack_policy_and_offline_member_replacement() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("live edge policy fixture deadline");
}

#[test]
fn stable_endpoint_candidates_avoid_the_configured_ephemeral_range() {
    assert_eq!(stable_candidates(32768, 60999).next(), Some(32767));
    assert_eq!(stable_candidates(1024, 32000).next(), Some(32001));
    assert_eq!(stable_candidates(32000, u16::MAX).count(), 32);
    assert_eq!(stable_candidates(1024, u16::MAX).count(), 0);
    for (first, last) in [(32768, 60999), (1024, 32000), (32000, u16::MAX)] {
        let candidates: Vec<_> = stable_candidates(first, last).collect();
        assert!(candidates.len() <= 64);
        assert!(
            candidates
                .iter()
                .all(|port| *port >= 1024 && !(first..=last).contains(port))
        );
    }
}
