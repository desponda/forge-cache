//! Independent public client checks for the large download window.
use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Instant, sleep_until},
};

const HANDOFF: &str = "FORGE_DISPOSABLE_HANDOFF";

async fn read_bytes(
    streams: &mut Streams,
    key: &api::Digest,
    start: usize,
    limit: usize,
) -> Result<(), Status> {
    let request = streams.request(ReadRequest {
        resource_name: blob_name(key),
        read_offset: start as i64,
        read_limit: limit as i64,
    });
    timeout(TRANSFER, async {
        let mut body = streams.wire.read(request).await?.into_inner();
        let end = if limit == 0 {
            key.size_bytes as usize
        } else {
            start + limit
        };
        let mut cursor = start;
        let mut hash = Sha256::new();
        while let Some(frame) = body.message().await? {
            assert!(!frame.data.is_empty() && frame.data.len() <= end - cursor);
            if start != 0 || limit != 0 {
                for (offset, &byte) in frame.data.iter().enumerate() {
                    assert_eq!(byte, slab((cursor + offset) / FRAME));
                }
            } else {
                hash.update(&frame.data);
            }
            cursor += frame.data.len();
        }
        assert_eq!(cursor, end);
        if start == 0 && limit == 0 {
            assert_eq!(format!("{:x}", hash.finalize()), key.hash);
        }
        Ok(())
    })
    .await
    .expect("bounded protected read")
}

async fn owner_reads(owner: &Service) -> u64 {
    let address = owner.ready.inventory.expect("owner metrics listener");
    timeout(RPC, async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut report = String::new();
        socket
            .take(32 << 10)
            .read_to_string(&mut report)
            .await
            .unwrap();
        assert!(report.starts_with("HTTP/1.1 200 "));
        let name = "forge_cache_bytestream_reads_total{role=\"origin\"} ";
        let mut values = report.lines().filter_map(|line| line.strip_prefix(name));
        let value = values.next().expect("origin counter").parse().unwrap();
        assert!(values.next().is_none());
        value
    })
    .await
    .expect("bounded owner metrics scrape")
}

async fn observed_download(
    owner: &Service,
    edge: &Service,
    payload: &api::Digest,
    key: &api::Digest,
    result: &api::ActionResult,
    handoff: bool,
) -> Instant {
    // Both proofs stream two known blobs: the output and stdout. Measure
    // the full download separately after both proof streams have finished.
    let before = owner_reads(owner).await;
    assert_eq!(&Client::new(edge).action(key).await.unwrap(), result);
    let after_hit = Instant::now();
    let proved = owner_reads(owner).await;
    assert_eq!(proved - before, 2);
    read_bytes(&mut Streams::new(edge, None), payload, 0, 0)
        .await
        .unwrap();
    let downloaded = owner_reads(owner).await - proved;
    assert_eq!(downloaded, u64::from(!handoff));
    println!(
        "large_handoff={handoff} owner_proof_streams={} download_origin_streams={downloaded} inferred_origin_payload_bytes={}",
        proved - before,
        downloaded * payload.size_bytes as u64
    );
    after_hit
}

async fn checked_action(
    phase: &str,
    result: &api::ActionResult,
    rpc: impl std::future::Future<Output = Result<api::ActionResult, Status>>,
) -> (Instant, Duration) {
    let started = Instant::now();
    let reply = rpc.await;
    let received = Instant::now();
    let elapsed = received.duration_since(started);
    let reply = reply.unwrap_or_else(|error| panic!("{phase} failed after {elapsed:?}: {error:?}"));
    assert_eq!(&reply, result, "{phase} returned a different action result");
    (received, elapsed)
}

async fn exercise(size: usize, live: bool) {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("window.layout");
    let state = root.path().join("window-state");
    let spools = ["window-spool", "plain-spool"]
        .map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let cas_dir = root.store("large-member").unwrap();
    let cas_pin = prepare_large(&cas_dir);
    let ac_dirs = ["records-a", "records-b"].map(|name| root.store(name).unwrap());
    let action_pins = ac_dirs.each_ref().map(|dir| prepare(dir));
    let [cas, a, b] = restart_ports::reserve().unwrap();
    let action_ports = [&a, &b].map(|socket| socket.local_addr().unwrap().port());
    let cas_port = restart_ports::release(cas);
    let mut owner_command = command();
    owner_command
        .arg(&cas_dir)
        .arg(cas_port.to_string())
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (129 << 20).to_string())
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    let owner = root.start(owner_command, START).unwrap();
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(format!("{cas_port}={cas_pin}"))
            .arg(member_list(action_ports, &action_pins)),
    );
    let actions = [a, b].into_iter().zip(&ac_dirs).map(|(socket, dir)| {
        let port = socket.local_addr().unwrap().port();
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
        authority(&root, &layout, restart_ports::release(socket), dir)
    });
    let actions: Vec<_> = actions.collect();
    if live {
        setup(&mut fleet_command("init", &layout, &state));
    }
    let [protected, plain] = spools.each_ref().map(|spool| {
        let mut cli = if live {
            live_edge(&layout, &state, Some(spool))
        } else {
            edge_command(&layout, Some(spool))
        };
        if spool == &spools[0] {
            cli.env(HANDOFF, "1");
        }
        root.start(cli, START).expect("start large edge")
    });

    let payload = payload_digest(size);
    let sidecar = Blob::new(b"small output protected with the large file");
    let key = digest(b"one-copy large download window");
    let result = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large.bin".into(),
            digest: Some(payload.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(digest(&sidecar.data)),
        ..Default::default()
    };
    let plain_client = Client::new(&plain);
    let protected_client = Client::new(&protected);
    let mut writer = Streams::new(&plain, None);
    assert_eq!(writer.upload(&payload).await.unwrap(), payload.size_bytes);
    plain_client.put(&[&sidecar]).await;
    // Both positive action RPCs verify the entire closure at the owner.
    // At 128 MiB use the transfer budget so the service's proof deadlines
    // apply before the test client cancels.
    let action_budget = if size == LARGE_LIMIT { TRANSFER } else { RPC };
    let (_, update_elapsed) = checked_action(
        "action update",
        &result,
        plain_client.update_with_timeout(&key, &result, action_budget),
    )
    .await;
    println!(
        "large_handoff_update_bytes={size} update_ms={} client_budget_ms={}",
        update_elapsed.as_millis(),
        action_budget.as_millis(),
    );
    if !live {
        let competing = payload_digest(size + 1);
        let competing_key = digest(b"competing large download window");
        let mut competing_result = result.clone();
        competing_result.output_files[0].digest = Some(competing.clone());
        assert_eq!(
            writer.upload(&competing).await.unwrap(),
            competing.size_bytes
        );
        assert_eq!(
            plain_client
                .update(&competing_key, &competing_result)
                .await
                .unwrap(),
            competing_result,
        );
        observed_download(&owner, &plain, &payload, &key, &result, false).await;
        let protected_at =
            observed_download(&owner, &protected, &payload, &key, &result, true).await;
        let before = owner_reads(&owner).await;
        miss(&protected_client, &competing_key).await;
        assert_eq!(
            owner_reads(&owner).await - before,
            2,
            "lease refusal still checks both dependencies",
        );
        sleep_until(protected_at + Duration::from_secs(5)).await;
        let before = owner_reads(&owner).await;
        read_bytes(&mut Streams::new(&protected, None), &payload, 0, 0)
            .await
            .expect("expired healthy download uses the verified owner path");
        assert_eq!(owner_reads(&owner).await - before, 1);
    }
    let (after_hit, proof_elapsed) = checked_action(
        "action lookup",
        &result,
        protected_client.action_with_timeout(&key, action_budget),
    )
    .await;
    lose(owner).await;

    let mut whole = Streams::new(&protected, None);
    let mut ranged = Streams::new(&protected, None);
    let sidecars = [&sidecar, &sidecar];
    let (full, range, ()) = tokio::join!(
        read_bytes(&mut whole, &payload, 0, 0),
        read_bytes(&mut ranged, &payload, size - FRAME - 17, FRAME + 17),
        protected_client.read(&sidecars, &[Code::Ok; 2]),
    );
    full.expect("exact full read after the sole owner was killed");
    range.expect("exact cross-window range after the sole owner was killed");

    plain_client.ready_for(&[&sidecar], &[&sidecar]).await;
    protected_client.ready_for(&[&sidecar], &[&sidecar]).await;
    miss(&protected_client, &key).await;
    assert_eq!(
        read_bytes(&mut Streams::new(&plain, None), &payload, 0, 1)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound,
    );

    sleep_until(after_hit + Duration::from_secs(5)).await;
    assert_eq!(
        read_bytes(&mut ranged, &payload, size - 1, 1)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound,
    );
    protected_client.read(&[&sidecar], &[Code::NotFound]).await;
    println!(
        "large_handoff_proof_bytes={size} proof_ms={} client_budget_ms={}",
        proof_elapsed.as_millis(),
        action_budget.as_millis(),
    );
    for service in [protected, plain].into_iter().chain(actions) {
        stop(service);
    }
    spools.iter().for_each(|spool| assert_empty(spool));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_large_handoff_keeps_exact_closure_after_owner_loss() {
    timeout(
        Duration::from_secs(90),
        exercise(STANDARD_LIMIT + 37, false),
    )
    .await
    .expect("bounded fixed large handoff fixture");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_large_handoff_at_128_mib_keeps_exact_closure_after_owner_loss() {
    timeout(Duration::from_secs(150), exercise(LARGE_LIMIT, true))
        .await
        .expect("bounded maximum-size large handoff fixture");
}
