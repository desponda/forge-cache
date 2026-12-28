//! A bounded CAS owner must turn an action with an evicted output into a miss.
use super::*;

const MAX_OBJECTS: usize = 2;

fn turnover_owner(root: &TestRoot, dir: &Path, port: u16, parts: u64) -> Service {
    let mut cmd = command();
    cmd.arg("disposable-owner")
        .arg(dir)
        .arg(port.to_string())
        .arg("1048576")
        .arg(MAX_OBJECTS.to_string())
        .arg(parts.to_string());
    let service = root.start(cmd, START).expect("strict turnover owner");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn refuses(cmd: &mut Command) {
    let output = process::output(cmd, START, 4096).expect("bounded setup refusal");
    assert_eq!(output.status.code(), Some(1), "{cmd:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    assert!(!output.stderr.is_empty(), "{cmd:?}: {output:?}");
}

async fn check_window(client: &Client, corpus: &[&Blob]) -> Vec<api::Digest> {
    let missing = client.find(corpus).await.expect("live owner presence");
    let statuses: Vec<_> = corpus
        .iter()
        .map(|blob| {
            if missing.contains(&digest(&blob.data)) {
                Code::NotFound
            } else {
                Code::Ok
            }
        })
        .collect();
    assert_eq!(
        statuses
            .iter()
            .filter(|&&code| code == Code::NotFound)
            .count(),
        missing.len(),
        "presence returned duplicate or foreign digests"
    );
    assert!(
        corpus.len() - missing.len() <= MAX_OBJECTS,
        "owner exceeded its two-object capacity"
    );
    assert_eq!(
        statuses[0],
        Code::NotFound,
        "old action dependency survived"
    );
    assert_eq!(statuses.last(), Some(&Code::Ok), "lost the newest upload");
    client.read(corpus, &statuses).await;
    // Compare sets across clients without requiring a FindMissing order.
    corpus
        .iter()
        .zip(statuses)
        .filter(|(_, status)| *status == Code::NotFound)
        .map(|(blob, _)| digest(&blob.data))
        .collect()
}

struct Window {
    root: TestRoot,
    map: PathBuf,
    cas_dir: PathBuf,
    ac_dir: PathBuf,
    cas_port: u16,
    action_port: u16,
    parts: u64,
    _spare_socket: TcpListener,
}

impl Window {
    fn edges(&self) -> [Service; 2] {
        [edge(&self.root, &self.map), edge(&self.root, &self.map)]
    }

    fn reopen(&self) -> [Service; 4] {
        let cas = turnover_owner(&self.root, &self.cas_dir, self.cas_port, self.parts);
        let records = authority(&self.root, &self.map, self.action_port, &self.ac_dir);
        let [left, right] = self.edges();
        [left, right, records, cas]
    }
}

fn window(parts: u64) -> (Window, [Service; 4]) {
    let root = TestRoot::new().unwrap();
    let [cas_dir, ordinary_dir, ac_dir, unused_ac] =
        ["cas", "ordinary", "actions", "unused-actions"].map(|name| root.store(name).unwrap());
    let map = root.path().join("turnover.layout");
    let pin = prepared_pin(setup(
        command()
            .args(["prepare-member", "--disposable"])
            .arg(&cas_dir),
    ));
    let ordinary_pin = prepare(&ordinary_dir);
    let action_pins = [&ac_dir, &unused_ac].map(|dir| prepare(dir));

    let [cas_socket, action_socket, spare_socket] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let cas_port = restart_ports::release(cas_socket);
    let action_port = port(&action_socket);
    let actions = member_list([action_port, port(&spare_socket)], &action_pins);
    let layout_command = |pin: &str| {
        let mut cmd = command();
        cmd.arg("disposable-turnover-layout")
            .arg(&map)
            .arg(format!("{cas_port}={pin}"))
            .arg(&actions);
        cmd
    };

    // A reachable ordinary owner presenting its actual configured pin
    // still cannot fill a turnover CAS slot.
    let ordinary = owner(&root, &ordinary_dir, cas_port);
    refuses(&mut layout_command(&ordinary_pin));
    assert!(!map.try_exists().unwrap());
    stop(ordinary);

    let cas = turnover_owner(&root, &cas_dir, cas_port, parts);
    setup(&mut layout_command(&pin));
    let capacity = setup(
        command()
            .arg("disposable-edge-capacity")
            .arg(&map)
            .arg("--require-writable"),
    );
    let report: serde_json::Value = serde_json::from_str(&capacity).unwrap();
    assert_eq!(report["schema"], "forge-disposable-capacity-v1");
    assert_eq!(report["complete"], true);
    assert_eq!(report["observed_owners"], 1);
    assert_eq!(report["owners"][0]["status"], "ok");
    assert_eq!(report["totals"]["indexed_chunk_bytes"], "0");
    let live_root = root.path().join("live");
    // Turnover can join an explicitly rolling fleet. It must still refuse
    // ordinary local and fixed-fleet roots before creating either one.
    for options in [&[][..], &["--fleet", "2"]] {
        refuses(fleet_command("init", &map, &live_root).args(options));
        assert!(!live_root.try_exists().unwrap());
    }

    setup(
        command()
            .arg("disposable-bind")
            .arg(&map)
            .arg(action_port.to_string())
            .arg(&ac_dir),
    );
    assert_eq!(restart_ports::release(action_socket), action_port);
    let records = authority(&root, &map, action_port, &ac_dir);
    let fixture = Window {
        root,
        map,
        cas_dir,
        ac_dir,
        cas_port,
        action_port,
        parts,
        _spare_socket: spare_socket,
    };
    let [left, right] = fixture.edges();
    (fixture, [left, right, records, cas])
}

async fn exercise() {
    let (fixture, [left, right, records, cas]) = window(8);
    let original_map = std::fs::read(&fixture.map).unwrap();
    let [a, b] = [&left, &right].map(Client::new);

    let corpus: Vec<_> = (0..7)
        .map(|i| Blob::new(format!("distinct owner payload {i}").as_bytes()))
        .collect();
    let corpus: Vec<_> = corpus.iter().collect();
    let first = corpus[0];
    let key = digest(&on_slot(0, |n| format!("turnover action {n}").into_bytes()));
    let result = action_result(&[first], None);
    a.put(&[first]).await;
    assert_eq!(a.update(&key, &result).await.unwrap(), result);
    assert_eq!(b.action(&key).await.unwrap(), result);

    // Churn beyond capacity without touching the old output. The test
    // permits either of the older retained objects to be the other hit.
    for (i, blob) in corpus[1..].iter().enumerate() {
        [&b, &a][i % 2].put(&[blob]).await;
    }
    let expected_missing = check_window(&a, &corpus).await;
    assert_eq!(check_window(&b, &corpus).await, expected_missing);
    miss(&a, &key).await;
    miss(&b, &key).await;
    drop((a, b));
    for service in [left, right, records, cas] {
        stop(service);
    }

    let [left, right, records, cas] = fixture.reopen();
    let [a, b] = [&left, &right].map(Client::new);
    for client in [&a, &b] {
        assert_eq!(check_window(client, &corpus).await, expected_missing);
        miss(client, &key).await;
    }

    // Re-upload only the lost CAS object. Recovery of the exact action
    // distinguishes a stale dependency from deletion of the action row.
    a.put(&[first]).await;
    assert_eq!(a.action(&key).await.unwrap(), result);
    assert_eq!(b.action(&key).await.unwrap(), result);
    drop((a, b));
    for service in [left, right, records, cas] {
        stop(service);
    }
    assert_eq!(std::fs::read(&fixture.map).unwrap(), original_map);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_cas_window_preserves_exact_hits_and_rechecks_actions() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("disposable CAS window fixture deadline");
}

const BAZEL_BYTES: usize = 384 << 10;

async fn upload(client: &Client, label: &str, blob: &Blob) {
    let bytes = client.upload(blob).await.unwrap_or_else(|status| {
        panic!(
            "ByteStream.Write {label} failed with {:?}: {}",
            status.code(),
            status.message()
        );
    });
    assert_eq!(bytes, BAZEL_BYTES as i64, "{label} committed size");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_cas_window_replays_bazel_byte_pressure() {
    timeout(Duration::from_secs(120), async {
        // Match cas-turnover.sh's limits and exact constant-byte artifacts.
        let (fixture, [left, right, records, cas]) = window(16);
        let [a, b, c] = (*b"ABC").map(|byte| Blob::new(&vec![byte; BAZEL_BYTES]));
        let keys = ["A", "B", "C"].map(|label| {
            digest(&on_slot(0, |n| {
                format!("Bazel pressure {label} action {n}").into_bytes()
            }))
        });
        let results = [&a, &b, &c].map(|blob| action_result(&[blob], None));
        let [writer, reader] = [&left, &right].map(Client::new);

        // The successful Bazel prefix uploaded and then hit A and B.
        // Both are hot when C first arrives.
        for (i, (label, blob)) in [("A", &a), ("B", &b)].into_iter().enumerate() {
            upload(&writer, label, blob).await;
            assert_eq!(
                writer.update(&keys[i], &results[i]).await.unwrap(),
                results[i]
            );
            assert_eq!(reader.action(&keys[i]).await.unwrap(), results[i]);
            reader.stream(blob, 0, 0, Code::Ok).await;
        }
        reader.missing(&[&a, &b, &c], &[&c]).await;
        let segment = fixture
            .cas_dir
            .join(forge_service::store::STORE_SEGMENT_FILE);
        assert_eq!(
            std::fs::metadata(&segment).unwrap().len(),
            2 * BAZEL_BYTES as u64,
            "A and B must leave only 256 KiB of append room"
        );

        // Exactly one upload. A failed third write must expose its tonic
        // status without a second admission turn clearing the failure.
        upload(&writer, "C", &c).await;
        assert_eq!(
            writer.update(&keys[2], &results[2]).await.unwrap(),
            results[2]
        );
        for edge in [&writer, &reader] {
            edge.missing(&[&a, &b, &c], &[&a]).await;
            edge.stream(&a, 0, 0, Code::NotFound).await;
            edge.stream(&b, 0, 0, Code::Ok).await;
            edge.stream(&c, 0, 0, Code::Ok).await;
            miss(edge, &keys[0]).await;
            assert_eq!(edge.action(&keys[1]).await.unwrap(), results[1]);
            assert_eq!(edge.action(&keys[2]).await.unwrap(), results[2]);
        }
        drop((writer, reader));
        for service in [left, right, records, cas] {
            stop(service);
        }

        let [left, right, records, cas] = fixture.reopen();
        let [writer, reader] = [&left, &right].map(Client::new);
        for edge in [&writer, &reader] {
            edge.missing(&[&a, &b, &c], &[&a]).await;
            edge.read(&[&a, &b, &c], &[Code::NotFound, Code::Ok, Code::Ok])
                .await;
            miss(edge, &keys[0]).await;
            assert_eq!(edge.action(&keys[2]).await.unwrap(), results[2]);
        }

        // Re-upload A once without touching its action row. B has the
        // lower digest of the two reopened residents, so it leaves first
        // when their equally warm entries get a second chance.
        upload(&writer, "A after reopen", &a).await;
        for edge in [&writer, &reader] {
            edge.missing(&[&a, &b, &c], &[&b]).await;
            edge.read(&[&a, &b, &c], &[Code::Ok, Code::NotFound, Code::Ok])
                .await;
            assert_eq!(edge.action(&keys[0]).await.unwrap(), results[0]);
            miss(edge, &keys[1]).await;
            assert_eq!(edge.action(&keys[2]).await.unwrap(), results[2]);
        }
        drop((writer, reader));
        for service in [left, right, records, cas] {
            stop(service);
        }
    })
    .await
    .expect("Bazel-size CAS window fixture deadline");
}

const DISTINCT_VICTIM_BYTES: u64 = 8191;

fn pinned<T>(body: T, pin: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    request.set_timeout(RPC);
    request.metadata_mut().insert(
        "x-forge-static-replica-v1",
        format!("disposable-v1-{pin}").parse().unwrap(),
    );
    request
}

async fn upload_pinned(
    stream: &mut large_streams::Streams,
    pin: &str,
    bytes: &[u8],
) -> Result<i64, tonic::Status> {
    use wire::google::bytestream::WriteRequest;

    let name = large_streams::blob_name(&digest(bytes));
    let frame = WriteRequest {
        resource_name: format!("uploads/distinct-victim/{name}"),
        write_offset: 0,
        finish_write: true,
        data: bytes.to_vec(),
    };
    let response = stream
        .wire
        .write(pinned(tokio_stream::iter([frame]), pin))
        .await?;
    Ok(response.into_inner().committed_size)
}

async fn read_pinned(stream: &mut large_streams::Streams, pin: &str, bytes: &[u8], expected: Code) {
    use wire::google::bytestream::ReadRequest;

    let request = ReadRequest {
        resource_name: large_streams::blob_name(&digest(bytes)),
        ..Default::default()
    };
    let response = stream.wire.read(pinned(request, pin)).await;
    if expected != Code::Ok {
        assert_eq!(response.unwrap_err().code(), expected);
        return;
    }
    let mut frames = response.unwrap().into_inner();
    let mut offset = 0;
    while let Some(frame) = frames.message().await.unwrap() {
        assert!(frame.data.len() <= bytes.len() - offset);
        let end = offset + frame.data.len();
        assert_eq!(frame.data, bytes[offset..end]);
        offset = end;
    }
    assert_eq!(offset, bytes.len());
}

#[tokio::test]
async fn disposable_turnover_rpc_reaches_distinct_victim_and_reopens() {
    timeout(Duration::from_secs(60), async {
        let root = TestRoot::new().unwrap();
        let dir = root.store("distinct-victim").unwrap();
        let pin = rolling_turnover::prepare_cas(&dir);
        let [socket] = restart_ports::reserve().unwrap();
        let port = restart_ports::release(socket);
        let start = || {
            let mut cmd = command();
            cmd.arg("disposable-owner").arg(&dir).args([
                port.to_string(),
                DISTINCT_VICTIM_BYTES.to_string(),
                "16".to_owned(),
                "16".to_owned(),
            ]);
            let owner = root
                .start(cmd, START)
                .expect("open prepared turnover owner");
            assert_eq!(owner.ready.address.port(), port);
            owner
        };
        let segment = dir.join(forge_service::store::STORE_SEGMENT_FILE);
        let small = [0x91; 245];
        let old = [0x42; 4096];
        let incoming = [0x43; 4096];

        let owner = start();
        let mut stream = large_streams::Streams::new(&owner, None);
        for bytes in [small.as_slice(), old.as_slice()] {
            assert_eq!(
                upload_pinned(&mut stream, &pin, bytes).await.unwrap(),
                bytes.len() as i64
            );
        }
        assert_eq!(std::fs::metadata(&segment).unwrap().len(), 4341);

        // Read only the large resident. The small cold candidate in
        // queue order cannot free enough space. Rotating the warm large
        // resident must not let the small key spend the second offer.
        read_pinned(&mut stream, &pin, &old, Code::Ok).await;
        assert_eq!(
            upload_pinned(&mut stream, &pin, &incoming)
                .await
                .unwrap_or_else(|error| panic!(
                    "refill RPC failed with {:?}: {}",
                    error.code(),
                    error.message()
                )),
            4096
        );
        assert_eq!(std::fs::metadata(&segment).unwrap().len(), 4341);

        for (bytes, expected) in [
            (small.as_slice(), Code::Ok),
            (old.as_slice(), Code::NotFound),
            (incoming.as_slice(), Code::Ok),
        ] {
            read_pinned(&mut stream, &pin, bytes, expected).await;
        }
        // Let the client runtime close its HTTP/2 connection while the
        // server drains and the fixture waits for its graceful exit.
        drop(stream);
        tokio::task::spawn_blocking(move || stop(owner))
            .await
            .expect("join original owner shutdown");

        let reopened = start();
        let mut stream = large_streams::Streams::new(&reopened, None);
        for (bytes, expected) in [
            (small.as_slice(), Code::Ok),
            (old.as_slice(), Code::NotFound),
            (incoming.as_slice(), Code::Ok),
        ] {
            read_pinned(&mut stream, &pin, bytes, expected).await;
        }
        assert_eq!(std::fs::metadata(&segment).unwrap().len(), 4341);
        drop(stream);
        tokio::task::spawn_blocking(move || stop(reopened))
            .await
            .expect("join reopened owner shutdown");
    })
    .await
    .expect("distinct retention victim RPC deadline");
}
