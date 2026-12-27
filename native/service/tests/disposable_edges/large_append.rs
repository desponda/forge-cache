//! Real large owners, one local append and two live edges on the same root.
use super::{large_fixture::*, *};
use placement_oracle::Placement;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::fs;
use tonic::{Request, transport::Channel};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const BOUNDARY: usize = 16 << 20;
const FRAME: usize = 64 << 10;
const TRANSFER: Duration = Duration::from_secs(35);

struct Payload {
    key: api::Digest,
    size: usize,
    tag: usize,
}

impl Payload {
    fn moving(size: usize, tag: usize, placement: &Placement) -> Self {
        let mut hash = Sha256::new();
        let mut slab = vec![0; FRAME];
        for offset in (0..size).step_by(FRAME) {
            slab.fill(Self::byte(tag, offset));
            hash.update(&slab[..FRAME.min(size - offset)]);
        }
        let key: [u8; 32] = hash.finalize().into();
        assert_eq!(placement.route(&key), 1, "fixture must move off slot zero");
        Self {
            key: api::Digest {
                hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                size_bytes: size as i64,
            },
            size,
            tag,
        }
    }

    fn byte(tag: usize, offset: usize) -> u8 {
        ((tag + offset / FRAME) % 251) as u8
    }

    fn name(&self) -> String {
        format!("blobs/{}/{}", self.key.hash, self.size)
    }

    fn upload_name(&self) -> String {
        format!("uploads/large-append/{}", self.name())
    }

    fn action(&self) -> api::ActionResult {
        api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "artifact.bin".into(),
                digest: Some(self.key.clone()),
                ..Default::default()
            }],
            ..Default::default()
        }
    }
}

struct Stream {
    client: ByteStreamClient<Channel>,
    pin: Option<String>,
}

impl Stream {
    fn new(service: &Service, pin: Option<&str>) -> Self {
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{}", service.ready.address))
                .unwrap()
                .connect_timeout(START);
        Self {
            client: ByteStreamClient::new(endpoint.connect_lazy()),
            pin: pin.map(|value| format!("large-v1.{value}")),
        }
    }

    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request.set_timeout(TRANSFER);
        if let Some(pin) = &self.pin {
            request
                .metadata_mut()
                .insert("x-forge-static-replica-v1", pin.parse().unwrap());
        }
        request
    }

    async fn upload(&mut self, payload: &Payload) {
        let (size, tag) = (payload.size, payload.tag);
        let name = payload.upload_name();
        let frames = (0..size).step_by(FRAME).map(move |offset| {
            let len = (size - offset).min(FRAME);
            WriteRequest {
                resource_name: if offset == 0 {
                    name.clone()
                } else {
                    String::new()
                },
                write_offset: offset as i64,
                data: vec![Payload::byte(tag, offset); len],
                finish_write: offset + len == size,
            }
        });
        let request = self.request(tokio_stream::iter(frames));
        let reply = timeout(TRANSFER, self.client.write(request))
            .await
            .expect("large upload deadline")
            .expect("large upload acknowledged")
            .into_inner();
        assert_eq!(reply.committed_size, payload.key.size_bytes);
    }

    async fn status(&mut self, payload: &Payload, expected: Code) {
        let request = self.request(QueryWriteStatusRequest {
            resource_name: payload.upload_name(),
        });
        let result = timeout(TRANSFER, self.client.query_write_status(request))
            .await
            .expect("query status deadline");
        if expected == Code::Ok {
            let reply = result.expect("exact completed object").into_inner();
            assert!(reply.complete);
            assert_eq!(reply.committed_size, payload.key.size_bytes);
        } else {
            assert_eq!(result.unwrap_err().code(), expected);
        }
    }

    async fn read(&mut self, payload: &Payload, start: usize, limit: usize) {
        let request = self.request(ReadRequest {
            resource_name: payload.name(),
            read_offset: start as i64,
            read_limit: limit as i64,
        });
        let end = if limit == 0 {
            payload.size
        } else {
            start + limit
        };
        timeout(TRANSFER, async {
            let mut reply = self.client.read(request).await.unwrap().into_inner();
            let mut offset = start;
            while let Some(frame) = reply.message().await.expect("clean read completion") {
                assert!(!frame.data.is_empty() && frame.data.len() <= end - offset);
                let mut remaining: &[u8] = &frame.data;
                while !remaining.is_empty() {
                    let len = remaining.len().min(FRAME - offset % FRAME);
                    assert!(
                        remaining[..len]
                            .iter()
                            .all(|&byte| byte == Payload::byte(payload.tag, offset)),
                        "wrong payload bytes at {offset}"
                    );
                    remaining = &remaining[len..];
                    offset += len;
                }
            }
            assert_eq!(offset, end);
        })
        .await
        .expect("large read deadline");
    }

    async fn boundary_range(&mut self, payload: &Payload) {
        self.read(payload, BOUNDARY - 19, 64).await;
    }
}

fn start_edge(root: &TestRoot, map: &Path, state: &Path, spool: &Path) -> Service {
    root.start(
        {
            let mut child = fleet_command("edge", map, state);
            child.args(["0", "--spool"]).arg(spool);
            child
        },
        START,
    )
    .expect("large live edge with its own spool")
}

fn inventory_owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut child = command();
    child
        .arg(dir)
        .arg(port.to_string())
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_MAX_BYTES", (129 << 20).to_string());
    let service = root
        .start(child, START)
        .expect("strict inventory-enabled large owner");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn report(cmd: &mut Command) -> Value {
    let output = setup(cmd);
    let line = output.strip_suffix('\n').expect("LF-terminated report");
    assert!(!line.contains('\n'), "{output:?}");
    serde_json::from_str(line).expect("one placement report")
}

async fn exercise_large_append() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("large.layout");
    let state = root.path().join("live");
    let [base_dir, added_dir, ac_a, ac_b] =
        ["base", "added", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let spools =
        ["spool-a", "spool-b"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let base_pin = prepare_large(&base_dir);
    let added_pin = prepare_large(&added_dir);
    let action_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let [base_socket, added_socket, ac_left, ac_right] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let action_ports = [&ac_left, &ac_right].map(port);
    let base_port = restart_ports::release(base_socket);
    let base = inventory_owner(&root, &base_dir, base_port);
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(format!("{base_port}={base_pin}"))
            .arg(member_list(action_ports, &action_pins)),
    );
    let map_bytes = fs::read(&map).unwrap();

    // Regression entry point: the fixed-only service refuses here, even
    // though setup has already validated a real large owner and its pin.
    setup(&mut fleet_command("init", &map, &state));
    let initial = report(&mut fleet_command("status", &map, &state));
    assert_eq!(initial["phase"], "base");
    assert_eq!(initial["original_owners"], 1);
    assert_eq!(initial["base_sha256"], digest(&map_bytes).hash);
    assert!(initial["stage_sha256"].is_null());

    for (port, dir) in action_ports.into_iter().zip([&ac_a, &ac_b]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let actions = [
        authority(&root, &map, restart_ports::release(ac_left), &ac_a),
        authority(&root, &map, restart_ports::release(ac_right), &ac_b),
    ];
    let edges = spools
        .each_ref()
        .map(|spool| start_edge(&root, &map, &state, spool));
    let [mut left, mut right] = edges.each_ref().map(|edge| Stream::new(edge, None));
    let [ac_left, ac_right] = edges.each_ref().map(Client::new);
    let mut source = Stream::new(&base, Some(&base_pin));

    let placement = Placement::initial(1).unwrap().append(1).unwrap();
    let old = Payload::moving(BOUNDARY + 67, 6, &placement);
    let new = Payload::moving(BOUNDARY + 113, 1, &placement);
    let old_action_key = digest(b"large pre-append action");
    let old_action = old.action();
    left.upload(&old).await;
    source.status(&old, Code::Ok).await;
    assert_eq!(
        ac_left.update(&old_action_key, &old_action).await.unwrap(),
        old_action
    );
    assert_eq!(ac_right.action(&old_action_key).await.unwrap(), old_action);

    let added_port = restart_ports::release(added_socket);
    let added = inventory_owner(&root, &added_dir, added_port);
    let mut target = Stream::new(&added, Some(&added_pin));
    let prepared =
        report(fleet_command("prepare", &map, &state).arg(format!("{added_port}={added_pin}")));
    assert_eq!(prepared["phase"], "prepared");
    assert_eq!(prepared["base_sha256"], initial["base_sha256"]);
    assert_eq!(prepared["original_owners"], 1);
    assert_eq!(prepared["target_owners"], 2);
    assert_eq!(prepared["total_buckets"], 65_536);
    assert_eq!(prepared["moved_buckets"], 32_768);
    let stage = prepared["stage_sha256"]
        .as_str()
        .expect("exact stage digest");
    assert_eq!(stage.len(), 64);
    assert!(
        stage
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );

    // Prepared old-primary route. Activation later reverses the two
    // destinations for this key while preserving read and status proof.
    right.boundary_range(&old).await;
    right.status(&old, Code::Ok).await;
    assert_eq!(ac_right.action(&old_action_key).await.unwrap(), old_action);
    target.status(&old, Code::NotFound).await;
    let active = report(fleet_command("activate", &map, &state).arg(stage));
    let mut expected = prepared;
    expected["phase"] = Value::from("active");
    assert_eq!(active, expected);
    assert_eq!(report(&mut fleet_command("status", &map, &state)), active);

    left.boundary_range(&old).await;
    right.status(&old, Code::Ok).await;
    assert_eq!(ac_left.action(&old_action_key).await.unwrap(), old_action);
    assert_eq!(ac_right.action(&old_action_key).await.unwrap(), old_action);
    target.status(&old, Code::NotFound).await;

    right.upload(&new).await;
    left.boundary_range(&new).await;
    left.status(&new, Code::Ok).await;
    target.status(&new, Code::Ok).await;
    source.status(&new, Code::NotFound).await;
    let new_action_key = digest(b"large post-append action");
    let new_action = new.action();
    assert_eq!(
        ac_right.update(&new_action_key, &new_action).await.unwrap(),
        new_action
    );

    // Cold reopen the entire fixture with the same directories, ports
    // and bindings. Keep object transfers serial and validate EOF.
    drop((left, right, source, target, ac_left, ac_right));
    for service in edges.into_iter().chain(actions).chain([base, added]) {
        stop(service);
    }
    for spool in &spools {
        assert_empty(spool);
    }
    let base = inventory_owner(&root, &base_dir, base_port);
    let added = inventory_owner(&root, &added_dir, added_port);
    let actions = [
        authority(&root, &map, action_ports[0], &ac_a),
        authority(&root, &map, action_ports[1], &ac_b),
    ];
    assert_eq!(report(&mut fleet_command("status", &map, &state)), active);
    let edges = spools
        .each_ref()
        .map(|spool| start_edge(&root, &map, &state, spool));
    Stream::new(&edges[0], None).read(&old, 0, 0).await;
    Stream::new(&edges[1], None).read(&new, 0, 0).await;
    assert_eq!(
        Client::new(&edges[1])
            .action(&old_action_key)
            .await
            .unwrap(),
        old_action
    );
    assert_eq!(
        Client::new(&edges[0])
            .action(&new_action_key)
            .await
            .unwrap(),
        new_action
    );
    Stream::new(&base, Some(&base_pin))
        .status(&new, Code::NotFound)
        .await;
    Stream::new(&added, Some(&added_pin))
        .status(&old, Code::NotFound)
        .await;
    assert_eq!(fs::read(&map).unwrap(), map_bytes);
    for service in edges.into_iter().chain(actions).chain([base, added]) {
        stop(service);
    }
    for spool in &spools {
        assert_empty(spool);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_large_append_preserves_moved_outputs() {
    timeout(Duration::from_secs(150), exercise_large_append())
        .await
        .expect("bounded large append fixture");
}
