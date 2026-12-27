//! Public large ByteStream and action proofs through a fixed one-copy edge.
use super::*;
use sha2::{Digest, Sha256};
use tonic::{Request, Status, transport::Channel};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const FRAME: usize = 64 << 10;
const STANDARD_LIMIT: usize = 16 << 20;
const LARGE_LIMIT: usize = 128 << 20;
const TRANSFER: Duration = Duration::from_secs(35);
const PIN_HEADER: &str = "x-forge-static-replica-v1";

fn refuse(cli: &mut Command) {
    let result = process::output(cli, START, 4096).expect("bounded startup refusal");
    assert_eq!(result.status.code(), Some(1), "{cli:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cli:?}: {result:?}");
}

fn large_owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut cli = root.owner(dir, port);
    cli.env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (LARGE_LIMIT + (1 << 20)).to_string())
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let member = root
        .start(cli, START)
        .expect("strict dedicated large owner");
    assert_eq!(member.ready.address.port(), port);
    member
}

fn edge_command(layout: &Path, spool: Option<&Path>) -> Command {
    let mut cli = command();
    cli.arg("disposable-edge").arg(layout).arg("0");
    if let Some(spool) = spool {
        cli.arg("--spool").arg(spool);
    }
    cli
}

fn assert_empty(spool: &Path) {
    assert!(
        std::fs::read_dir(spool).unwrap().next().is_none(),
        "unexpected spool entry in {spool:?}"
    );
}

fn blob_name(key: &api::Digest) -> String {
    format!("blobs/{}/{}", key.hash, key.size_bytes)
}

fn upload_name(key: &api::Digest) -> String {
    format!("uploads/disposable-large/{}", blob_name(key))
}

fn slab(index: usize) -> u8 {
    (index % 251) as u8
}

fn payload_digest(size: usize) -> api::Digest {
    let mut hash = Sha256::new();
    let mut frame = vec![0; FRAME];
    for (index, offset) in (0..size).step_by(FRAME).enumerate() {
        frame.fill(slab(index));
        hash.update(&frame[..(size - offset).min(FRAME)]);
    }
    api::Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: size as i64,
    }
}

struct Streams {
    wire: ByteStreamClient<Channel>,
    pin: Option<String>,
}

impl Streams {
    fn new(service: &Service, owner_pin: Option<&str>) -> Self {
        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://{}", service.ready.address))
                .unwrap()
                .connect_timeout(START)
                .connect_lazy();
        Self {
            wire: ByteStreamClient::new(channel),
            pin: owner_pin.map(|pin| format!("large-v1.{pin}")),
        }
    }

    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request.set_timeout(TRANSFER);
        if let Some(pin) = &self.pin {
            request
                .metadata_mut()
                .insert(PIN_HEADER, pin.parse().unwrap());
        }
        request
    }

    async fn upload(&mut self, key: &api::Digest) -> Result<i64, Status> {
        let size = usize::try_from(key.size_bytes).unwrap();
        let name = upload_name(key);
        let frames = (0..size).step_by(FRAME).map(move |offset| {
            let len = (size - offset).min(FRAME);
            WriteRequest {
                resource_name: if offset == 0 {
                    name.clone()
                } else {
                    String::new()
                },
                write_offset: offset as i64,
                data: vec![slab(offset / FRAME); len],
                finish_write: offset + len == size,
            }
        });
        let request = self.request(tokio_stream::iter(frames));
        Ok(timeout(TRANSFER, self.wire.write(request))
            .await
            .expect("large upload deadline")?
            .into_inner()
            .committed_size)
    }

    async fn status(&mut self, key: &api::Digest, expected: Code) {
        let request = self.request(QueryWriteStatusRequest {
            resource_name: upload_name(key),
        });
        let response = timeout(TRANSFER, self.wire.query_write_status(request))
            .await
            .expect("status deadline");
        if expected == Code::Ok {
            let status = response.expect("verified write status").into_inner();
            assert!(status.complete);
            assert_eq!(status.committed_size, key.size_bytes);
        } else {
            assert_eq!(response.unwrap_err().code(), expected);
        }
    }

    async fn range(&mut self, key: &api::Digest, expected: Code) {
        // Cross a slab boundary near EOF, including the boundary at
        // exactly 16 MiB in the default fixture.
        let end = usize::try_from(key.size_bytes).unwrap();
        let start = end - FRAME - 19;
        let request = self.request(ReadRequest {
            resource_name: blob_name(key),
            read_offset: start as i64,
            read_limit: (end - start) as i64,
        });
        timeout(TRANSFER, async {
            let read = self.wire.read(request).await;
            if expected != Code::Ok {
                assert_eq!(
                    read.unwrap_err().code(),
                    expected,
                    "expected opening refusal"
                );
                return;
            }
            let mut body = read.expect("open verified range").into_inner();
            let mut at = start;
            while let Some(frame) = body.message().await.expect("clean range completion") {
                assert!(!frame.data.is_empty() && frame.data.len() <= end - at);
                for &byte in &frame.data {
                    assert_eq!(byte, slab(at / FRAME), "wrong range byte at {at}");
                    at += 1;
                }
            }
            assert_eq!(at, end);
        })
        .await
        .expect("range deadline");
    }
}

async fn exercise_large_transfer(size: usize) {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let bad_layout = root.path().join("wrong-pin.layout");
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let cas_dirs = ["large-a", "large-b"].map(|name| root.store(name).unwrap());
    let ac_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let cas_pins = cas_dirs.each_ref().map(|dir| {
        let output = setup(command().args(["prepare-member", "--large"]).arg(dir));
        output
            .strip_suffix('\n')
            .expect("prepared large pin")
            .to_owned()
    });
    let ac_pins = ac_dirs.each_ref().map(|dir| prepare(dir));

    let [left, right, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let cas_ports = [&left, &right].map(|listener| listener.local_addr().unwrap().port());
    let ac_ports = [&ac_a, &ac_b].map(|listener| listener.local_addr().unwrap().port());
    let mut owners = [
        Some(large_owner(
            &root,
            &cas_dirs[0],
            restart_ports::release(left),
        )),
        Some(large_owner(
            &root,
            &cas_dirs[1],
            restart_ports::release(right),
        )),
    ];
    let reversed = [cas_pins[1].clone(), cas_pins[0].clone()];
    refuse(
        command()
            .arg("disposable-large-layout")
            .arg(&bad_layout)
            .arg(member_list(cas_ports, &reversed))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    assert!(!bad_layout.exists(), "wrong-pin layout was published");
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(member_list(cas_ports, &cas_pins))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    for (port, dir) in ac_ports.into_iter().zip(&ac_dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let records = [
        authority(&root, &layout, restart_ports::release(ac_a), &ac_dirs[0]),
        authority(&root, &layout, restart_ports::release(ac_b), &ac_dirs[1]),
    ];

    let standard_dir = root.store("standard-authority").unwrap();
    refuse(
        command()
            .arg("disposable-init")
            .arg(&standard_dir)
            .args(cas_ports.map(|port| port.to_string())),
    );
    assert_empty(&standard_dir);
    refuse(&mut edge_command(&layout, None));

    let edge = root
        .start(edge_command(&layout, Some(&spool)), START)
        .unwrap();
    refuse(&mut edge_command(&layout, Some(&spool)));
    let client = Client::new(&edge);
    let mut streams = Streams::new(&edge, None);
    let key = payload_digest(size);
    let slot = usize::from(u8::from_str_radix(&key.hash[..2], 16).unwrap() & 1);
    let healthy = 1 - slot;
    let control = Blob::new(&on_slot(healthy as u16, |n| {
        format!("survivor {n}").into_bytes()
    }));
    let action_key = digest(b"action depending on one large blob");
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large-output".into(),
            digest: Some(key.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    streams.status(&key, Code::NotFound).await;
    streams.range(&key, Code::NotFound).await;
    assert_eq!(
        client
            .update(&action_key, &action)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    miss(&client, &action_key).await;
    assert_eq!(streams.upload(&key).await.unwrap(), size as i64);
    streams.status(&key, Code::Ok).await;
    streams.range(&key, Code::Ok).await;
    assert_eq!(client.update(&action_key, &action).await.unwrap(), action);
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    client.put(&[&control]).await;
    assert_empty(&spool);

    // Prove exactly one pinned copy directly, avoiding any edge cache or
    // inferred mapping from the public upload response alone.
    let mut assigned = Streams::new(owners[slot].as_ref().unwrap(), Some(&cas_pins[slot]));
    assigned.range(&key, Code::Ok).await;
    let mut other = Streams::new(owners[healthy].as_ref().unwrap(), Some(&cas_pins[healthy]));
    other.status(&key, Code::NotFound).await;
    drop((assigned, other, client, streams));
    stop(edge);
    lose(owners[slot].take().unwrap()).await;

    // Fresh edge connections make the outage a genuine opening disconnect.
    let edge = root
        .start(edge_command(&layout, Some(&spool)), START)
        .unwrap();
    let client = Client::new(&edge);
    let mut streams = Streams::new(&edge, None);
    streams.status(&key, Code::NotFound).await;
    streams.range(&key, Code::NotFound).await;
    miss(&client, &action_key).await;
    let failure = streams
        .upload(&key)
        .await
        .expect_err("offline shard must not acknowledge");
    assert_eq!(failure.code(), Code::Unavailable, "{failure:?}");
    client.stream(&control, 0, 0, Code::Ok).await;
    let fresh = Blob::new(&on_slot(healthy as u16, |n| {
        format!("healthy write during outage {n}").into_bytes()
    }));
    client.put(&[&fresh]).await;
    client.stream(&fresh, 0, 0, Code::Ok).await;
    Streams::new(owners[healthy].as_ref().unwrap(), Some(&cas_pins[healthy]))
        .status(&key, Code::NotFound)
        .await;
    assert_empty(&spool);
    drop((client, streams));
    stop(edge);

    for service in records {
        stop(service);
    }
    let records: [Service; 2] =
        std::array::from_fn(|slot| authority(&root, &layout, ac_ports[slot], &ac_dirs[slot]));
    let reopened = large_owner(&root, &cas_dirs[slot], cas_ports[slot]);
    let edge = root
        .start(edge_command(&layout, Some(&spool)), START)
        .unwrap();
    let mut streams = Streams::new(&edge, None);
    streams.status(&key, Code::Ok).await;
    streams.range(&key, Code::Ok).await;
    assert_eq!(
        Client::new(&edge).action(&action_key).await.unwrap(),
        action
    );
    assert_empty(&spool);
    drop(streams);
    stop(edge);
    stop(reopened);
    stop(owners[healthy].take().unwrap());
    for service in records {
        stop(service);
    }
    assert_empty(&spool);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_large_transfer_preserves_one_copy_and_recovers() {
    timeout(
        Duration::from_secs(150),
        exercise_large_transfer(STANDARD_LIMIT + 1),
    )
    .await
    .expect("bounded large disposable fixture");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "full 128 MiB transfer and recovery rehearsal"]
async fn disposable_large_transfer_at_128_mib() {
    timeout(
        Duration::from_secs(210),
        exercise_large_transfer(LARGE_LIMIT),
    )
    .await
    .expect("bounded maximum-size disposable fixture");
}
