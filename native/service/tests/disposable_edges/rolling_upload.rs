//! A prepared replacement must reject a stalled upload at its first frame.
use super::*;
use forge_service::store::{STORE_SEGMENT_FILE, Store};
use serde_json::Value;
use std::fs;
use tokio::{sync::oneshot, task::JoinSet};
use tokio_stream::StreamExt;
use tonic::{Request, transport::Endpoint};
use wire::google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient};

fn report(command: &mut Command, path: &Path, phase: &str, generation: u64) -> Value {
    let output = setup(command);
    let value: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(output, format!("{value}\n"));
    assert_eq!(value["phase"], phase);
    assert_eq!(value["generation"].as_u64(), Some(generation));
    fs::write(path, output).unwrap();
    value
}

fn blob(slot: u16, label: &str) -> Blob {
    Blob::new(&on_slot(slot, |nonce| {
        format!("rolling first-frame test {label} {nonce}").into_bytes()
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_replacement_refuses_stalled_uploads_at_the_first_frame() {
    timeout(Duration::from_secs(75), exercise())
        .await
        .expect("rolling upload fixture deadline");
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_pins,
        cas_ports,
        cas: [survivor, lost],
        actions,
        ..
    } = start_shards();
    let mut members = ["upload-a", "upload-b"].map(|name| {
        let state = root.path().join(name);
        let id = setup(fleet_command("init", &layout, &state).args(["--rolling", "2"]));
        (id.trim_end().to_owned(), state)
    });
    members.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    assert!(members[0].0 < members[1].0);
    let ids = members.each_ref().map(|(id, _)| id.as_str()).join(",");
    let control = |i: usize, verb| fleet_command(verb, &layout, &members[i].1);
    let bound = [0, 1].map(|i| setup(control(i, "bind").arg(&ids)));
    assert_eq!(bound[0], bound[1]);
    let fleet = bound[0].trim_end();
    let genesis_files = [0, 1].map(|i| root.path().join(format!("upload-genesis-{i}")));
    let genesis = [0, 1].map(|i| report(&mut control(i, "status"), &genesis_files[i], "active", 0));
    let head = genesis[0]["head_sha256"].as_str().unwrap();
    assert_eq!(genesis[1]["head_sha256"], head);
    let edges = [0, 1].map(|i| {
        let mut command = control(i, "edge");
        command.args(["0", "--fleet", fleet]);
        root.start(command, START).expect("rolling edge ready")
    });
    let client = Client::new(&edges[0]);
    let kept = blob(0, "kept");
    let healthy_write = blob(0, "new healthy upload");
    client.put(&[&kept]).await;

    let [candidate_socket] = restart_ports::reserve().unwrap();
    let candidate_dir = root.store("upload-candidate").unwrap();
    let pin = prepare(&candidate_dir);
    let port = restart_ports::release(candidate_socket);
    assert!(!cas_ports.contains(&port));
    let replacement = owner(&root, &candidate_dir, port);
    lose(lost).await;
    let target = format!("{port}={pin}");
    let prepared_files = [0, 1].map(|i| root.path().join(format!("upload-prepared-{i}")));
    let prepared = [0, 1].map(|i| {
        let mut replace = control(i, "replace");
        replace
            .args([head, "1", &cas_pins[1], &target])
            .args(&genesis_files);
        if i == 1 {
            replace.arg(&prepared_files[0]);
        }
        report(&mut replace, &prepared_files[i], "prepared", 1)
    });
    assert_eq!(prepared[0]["head_sha256"], prepared[1]["head_sha256"]);
    assert_ne!(prepared[0]["head_sha256"], head);

    let channel = Endpoint::from_shared(format!("http://{}", edges[0].ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .connect_lazy();
    let blocked = [0, 1, 2, 3].map(|i| blob(1, &format!("stalled {i}")));
    let mut sent = Vec::new();
    let mut writes = JoinSet::new();
    // Match the normal transfer capacity. Every client leaves its request body
    // open after a valid first DATA message carrying less than the full blob.
    for (i, item) in blocked.iter().enumerate() {
        let mut client = ByteStreamClient::new(channel.clone());
        let id = digest(&item.data);
        let frame = WriteRequest {
            resource_name: format!("uploads/rolling-{i}/blobs/{}/{}", id.hash, id.size_bytes),
            write_offset: 0,
            finish_write: false,
            data: item.data[..1].to_vec(),
        };
        let (send, seen) = oneshot::channel();
        sent.push(seen);
        writes.spawn(async move {
            let mut send = Some(send);
            let frames = tokio_stream::once(frame)
                .map(move |frame| {
                    send.take().unwrap().send(()).unwrap();
                    frame
                })
                .chain(tokio_stream::pending());
            client.write(Request::new(frames)).await
        });
    }

    timeout(RPC, async {
        for frame in sent {
            frame.await.expect("the transport polled the first frame");
        }
        let healthy = async {
            client.stream(&kept, 0, 0, Code::Ok).await;
            assert_eq!(
                client.upload(&healthy_write).await.unwrap(),
                healthy_write.data.len() as i64,
            );
        };
        let refused = async {
            while let Some(write) = writes.join_next().await {
                let error = write.unwrap().unwrap_err();
                assert_eq!(error.code(), Code::Unavailable, "{error}");
                assert_eq!(error.message(), "replacement CAS slot pending adoption");
            }
        };
        tokio::join!(healthy, refused);
    })
    .await
    .expect("prepared-slot first frames must fail without upload completion");

    let refs = blocked.each_ref();
    Client::new(&replacement)
        .read(&refs, &[Code::NotFound; 4])
        .await;
    Client::new(&survivor)
        .read(&[&kept, &healthy_write], &[Code::Ok; 2])
        .await;
    stop(replacement);
    assert_eq!(
        fs::metadata(candidate_dir.join(STORE_SEGMENT_FILE))
            .unwrap()
            .len(),
        0,
        "the stopped owner must have no payload tail before reopen",
    );
    let store = Store::open_existing(&candidate_dir, 16 << 20, 1024, 4096).unwrap();
    let usage = store.inventory_summary().unwrap();
    assert_eq!(
        (
            usage.objects,
            usage.chunks,
            usage.cas_parts,
            usage.committed_end,
            usage.tail_bytes
        ),
        (0, 0, 0, 0, 0),
        "the replacement must still be empty",
    );
    for service in edges.into_iter().chain(actions).chain([survivor]) {
        stop(service);
    }
}
