//! A staged large upload selects its write route after clean client EOF.
use super::{large_fixture::*, *};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{fs, io, os::unix::fs::MetadataExt as _};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, transport::Channel};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const FRAME: usize = 64 << 10;
const SIZE: usize = (16 << 20) + 1;
const TRANSFER: Duration = Duration::from_secs(35);
const PIN_HEADER: &str = "x-forge-static-replica-v1";

fn blob() -> String {
    let mut hash = Sha256::new();
    for _ in 0..SIZE / FRAME {
        hash.update([0; FRAME]);
    }
    hash.update([1]);
    let key: [u8; 32] = hash.finalize().into();
    let base = placement_oracle::Placement::initial(1).unwrap();
    assert_eq!(base.route(&key), 0);
    assert_eq!(
        base.append(1).unwrap().route(&key),
        1,
        "held digest must move"
    );
    format!(
        "blobs/{:x}/{SIZE}",
        sha2::digest::Output::<Sha256>::from(key)
    )
}

fn frame(name: &str, offset: usize) -> WriteRequest {
    let last = offset == SIZE - 1;
    WriteRequest {
        resource_name: if offset == 0 {
            name.to_owned()
        } else {
            String::new()
        },
        write_offset: offset as i64,
        data: if last { vec![1] } else { vec![0; FRAME] },
        finish_write: last,
    }
}

fn wire(service: &Service) -> ByteStreamClient<Channel> {
    let endpoint =
        tonic::transport::Endpoint::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect_timeout(START);
    ByteStreamClient::new(endpoint.connect_lazy())
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(TRANSFER);
    request
}

async fn owner_status(owner: &Service, pin: &str, upload: &str, expected: Code) {
    let mut query = request(QueryWriteStatusRequest {
        resource_name: upload.to_owned(),
    });
    query
        .metadata_mut()
        .insert(PIN_HEADER, format!("large-v1.{pin}").parse().unwrap());
    let reply = timeout(TRANSFER, wire(owner).query_write_status(query))
        .await
        .expect("pinned owner status deadline");
    if expected == Code::Ok {
        let status = reply
            .expect("owner has the exact committed object")
            .into_inner();
        assert_eq!(
            (status.complete, status.committed_size),
            (true, SIZE as i64)
        );
    } else {
        assert_eq!(reply.unwrap_err().code(), expected);
    }
}

async fn verify(edge: &Service, blob: &str) {
    timeout(TRANSFER, async {
        let mut response = wire(edge)
            .read(request(ReadRequest {
                resource_name: blob.to_owned(),
                ..Default::default()
            }))
            .await
            .expect("open complete object through edge")
            .into_inner();
        let mut offset = 0;
        while let Some(frame) = response.message().await.expect("clean read completion") {
            assert!(!frame.data.is_empty() && frame.data.len() <= SIZE - offset);
            let end = offset + frame.data.len();
            let zeros = frame.data.len() - usize::from(end == SIZE);
            assert!(
                frame.data[..zeros].iter().all(|&byte| byte == 0),
                "bad bytes at {offset}"
            );
            if end == SIZE {
                assert_eq!(frame.data[zeros], 1, "exact terminal byte");
            }
            offset = end;
        }
        assert_eq!(offset, SIZE);
    })
    .await
    .expect("full read deadline");
}

fn spool_lengths(pid: u32, spool: &Path) -> io::Result<Vec<u64>> {
    let mut lengths = Vec::new();
    for entry in fs::read_dir(format!("/proc/{pid}/fd"))? {
        let fd = entry?.path();
        let sample = || {
            if fs::read_link(&fd)?.parent() != Some(spool) {
                return Ok(None);
            }
            let meta = fs::metadata(&fd)?;
            Ok::<_, io::Error>((meta.is_file() && meta.nlink() == 0).then_some(meta.len()))
        };
        match sample() {
            Ok(Some(len)) => lengths.push(len),
            Ok(None) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(lengths)
}

pub(super) async fn wait_for_prefix(pid: u32, spool: &Path) {
    let mut sample = tokio::time::interval(Duration::from_millis(10));
    timeout(START, async {
        loop {
            sample.tick().await;
            match spool_lengths(pid, spool)
                .expect("inspect fixture edge spool")
                .as_slice()
            {
                // A growing file can expose partial page writes before the full frame lands.
                [] => {}
                [size] if *size < FRAME as u64 => {}
                [size] if *size == FRAME as u64 => return,
                lengths => panic!("unexpected staged upload lengths {lengths:?}"),
            }
        }
    })
    .await
    .expect("server must stage exactly the first frame before promotion");
}

fn edge_with_pid(root: &TestRoot, map: &Path, state: &Path, spool: &Path) -> (Service, u32) {
    watched_edge(root, &live_edge(map, state, Some(spool)))
}

pub(super) fn watched_edge(root: &TestRoot, edge: &Command) -> (Service, u32) {
    // Keep the tracked child PID through exec, as in the router scratch fixture.
    let pid_file = root.path().join("edge.pid");
    let mut child = Command::new("/bin/sh");
    child
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .args([
            "-ec",
            r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
            "edge-pid",
        ])
        .arg(&pid_file)
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .args(edge.get_args());
    let edge = root.start(child, START).expect("start watched large edge");
    let pid = fs::read_to_string(&pid_file)
        .unwrap()
        .trim_end()
        .parse()
        .unwrap();
    (edge, pid)
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("large.layout");
    let state = root.path().join("live-state");
    let [base_dir, added_dir, ac_a, ac_b, left_spool, right_spool] =
        ["base", "added", "ac-a", "ac-b", "left-spool", "right-spool"]
            .map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let base_pin = prepare_large(&base_dir);
    let added_pin = prepare_large(&added_dir);
    assert_ne!(base_pin, added_pin);

    // This fixture uses only CAS. Keep the action ports reserved and never
    // start action listeners, so no unrelated shard can serve a request.
    let [base_socket, added_socket, ac_left, ac_right] = restart_ports::reserve().unwrap();
    let action_ports = [&ac_left, &ac_right].map(|socket| socket.local_addr().unwrap().port());
    let action_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let base = large_owner(&root, &base_dir, restart_ports::release(base_socket));
    let added = inventory_owner(&root, &added_dir, restart_ports::release(added_socket));
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(format!("{}={base_pin}", base.ready.address.port()))
            .arg(member_list(action_ports, &action_pins)),
    );
    setup(&mut fleet_command("init", &map, &state));
    let (left, pid) = edge_with_pid(&root, &map, &state, &left_spool);
    let right = root
        .start(live_edge(&map, &state, Some(&right_spool)), START)
        .unwrap();
    let mut expected = live_report(
        fleet_command("prepare", &map, &state)
            .arg(format!("{}={added_pin}", added.ready.address.port())),
    );
    assert_eq!(expected["phase"], "prepared");
    assert_eq!(expected["moved_buckets"], 32_768);
    let mut activate = fleet_command("activate", &map, &state);
    activate.arg(expected["stage_sha256"].as_str().unwrap());
    expected["phase"] = Value::from("active");

    let blob = blob();
    let upload = format!("uploads/held-append/{blob}");
    {
        let (sender, receiver) = mpsc::channel(1);
        sender.try_send(frame(&upload, 0)).unwrap();
        let mut client = wire(&left);
        let write = timeout(
            TRANSFER,
            client.write(request(ReceiverStream::new(receiver))),
        );
        tokio::pin!(write);
        let promote = async {
            wait_for_prefix(pid, &left_spool).await;
            tokio::join!(
                owner_status(&base, &base_pin, &upload, Code::NotFound),
                owner_status(&added, &added_pin, &upload, Code::NotFound)
            );
            let active = tokio::task::spawn_blocking(move || live_report(&mut activate))
                .await
                .unwrap();
            assert_eq!(active, expected);
            assert_eq!(spool_lengths(pid, &left_spool).unwrap(), [FRAME as u64]);
        };
        tokio::select! {
            early = &mut write => panic!("upload finished while its tail was withheld: {early:?}"),
            () = promote => {}
        }

        // Only now send the remaining bytes, the finish flag and client EOF.
        let tail = async {
            for offset in (FRAME..SIZE).step_by(FRAME) {
                sender
                    .send(frame(&upload, offset))
                    .await
                    .expect("upload still open");
            }
            drop(sender);
        };
        let (reply, ()) = tokio::join!(&mut write, tail);
        assert_eq!(
            reply
                .expect("upload deadline")
                .expect("activated target acknowledgement")
                .into_inner()
                .committed_size,
            SIZE as i64
        );
    }
    tokio::join!(
        owner_status(&base, &base_pin, &upload, Code::NotFound),
        owner_status(&added, &added_pin, &upload, Code::Ok)
    );
    verify(&right, &blob).await;

    stop(right);
    stop(left);
    assert_empty(&left_spool);
    assert_empty(&right_spool);
    lose(base).await;
    let cold = root
        .start(live_edge(&map, &state, Some(&right_spool)), START)
        .expect("strict active reopen with former owner down");
    assert_eq!(
        live_report(&mut fleet_command("status", &map, &state)),
        expected
    );
    verify(&cold, &blob).await;
    stop(cold);
    stop(added);
    assert_empty(&right_spool);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_large_held_intake_uses_activated_owner() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("bounded held large upload fixture");
}
