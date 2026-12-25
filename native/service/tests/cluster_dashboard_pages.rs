//! The dashboard cursor is exclusive across fresh, independently observed inventories.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
#[path = "cluster_dashboard_pages/digest_growth.rs"]
mod digest_growth;
#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use client::Client;
use hyper::Method;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{fs, net::SocketAddrV4, os::fd::OwnedFd, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use wire::build::bazel::remote::execution::v2::Digest;

const START: Duration = Duration::from_secs(6);
const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(5);
const PAGE: usize = 32;
const BEHIND: usize = 4;
const AHEAD: usize = 39;
const THIRD_ONLY: usize = 35;
const ENDPOINT: &str = "/api/cluster?group=0";

struct Blob {
    label: &'static str,
    digest: Digest,
    data: Vec<u8>,
}

impl Blob {
    fn new(id: u8) -> Self {
        let data = vec![id; 17 + usize::from(id)];
        Self {
            label: "dashboard page fixture",
            digest: Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: data.len() as i64,
            },
            data,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

struct Row {
    blob: Blob,
    copies: [bool; 3],
}

struct Resume(OwnedFd);
impl Drop for Resume {
    fn drop(&mut self) {
        let _ = pidfd_send_signal(&self.0, Signal::CONT);
    }
}

async fn pause(id: i32, pid: OwnedFd) -> Resume {
    let resume = Resume(pid);
    pidfd_send_signal(&resume.0, Signal::STOP).unwrap();
    timeout(CONNECT, async {
        loop {
            let status = fs::read_to_string(format!("/proc/{id}/status")).unwrap();
            if status.lines().any(|line| {
                line.strip_prefix("State:")
                    .and_then(|s| s.split_whitespace().next())
                    == Some("T")
            }) {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fixture owner did not stop");
    resume
}

fn stop(service: &mut Service) {
    let exit = service.terminate(CONNECT).expect("stop and reap fixture");
    assert!(exit.status.success(), "{exit:?}");
}

async fn fetch(address: SocketAddrV4, after: Option<&str>) -> Value {
    let path = after.map_or_else(
        || ENDPOINT.to_string(),
        |cursor| format!("{ENDPOINT}&after={cursor}"),
    );
    let reply = http::request(address, Method::GET, &path, &[]).await;
    assert_eq!(reply.status, 200, "{path}: {}", reply.body);
    assert!(
        reply.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    serde_json::from_str(&reply.body).expect("valid dashboard JSON")
}

fn check_page<'a>(
    page: &'a Value,
    model: &[Row],
    available: [bool; 3],
    after: Option<&str>,
) -> Option<&'a str> {
    let expected: Vec<_> = model
        .iter()
        .filter(|row| {
            after.is_none_or(|after| row.blob.digest.hash.as_str() > after)
                && row
                    .copies
                    .iter()
                    .zip(available)
                    .any(|(stored, reachable)| *stored && reachable)
        })
        .collect();
    assert_eq!(page["generation"], 1);
    assert_eq!(page["group"], 0);
    assert_eq!(page["groups"], 1);
    assert_eq!(page["available"], json!(available));
    assert_eq!(page["complete"], available.iter().all(|&member| member));
    let rows = page["rows"].as_array().unwrap();
    assert_eq!(rows.len(), expected.len().min(PAGE));
    for (row, expected) in rows.iter().zip(&expected) {
        let copies: [Option<bool>; 3] =
            std::array::from_fn(|slot| available[slot].then_some(expected.copies[slot]));
        assert_eq!(row["hash"], expected.blob.digest.hash);
        assert_eq!(row["size"], expected.blob.digest.size_bytes);
        assert_eq!(row["assigned_group"], 0);
        assert_eq!(
            row["copies"],
            json!(copies),
            "{}",
            expected.blob.digest.hash
        );
    }
    let next = page.get("next").expect("dashboard next field");
    if expected.len() > PAGE {
        assert_eq!(next, expected[PAGE - 1].blob.digest.hash.as_str());
        Some(next.as_str().unwrap())
    } else {
        assert!(next.is_null());
        None
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_pages_keep_exact_coverage_and_observe_new_owner_rows() {
    timeout(Duration::from_secs(45), exercise())
        .await
        .expect("dashboard fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|slot| root.store(&format!("owner-{slot}")).unwrap());
    let pid_path = root.path().join("third.pid");
    let mut owners = dirs.each_ref().map(|dir| {
        let mut command = root.owner(dir, 0);
        if dir == &dirs[2] {
            // Keep the supervised PID through exec and acquire its pidfd
            // before pausing it. This preserves the enrolled listen port.
            let mut wrapper = Command::new("/bin/sh");
            wrapper
                .env_clear()
                .args([
                    "-c",
                    r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
                    "dashboard-owner",
                ])
                .arg(&pid_path)
                .arg(command.get_program())
                .args(command.get_args());
            wrapper.envs(
                command
                    .get_envs()
                    .filter_map(|(key, value)| value.map(|v| (key, v))),
            );
            command = wrapper;
        }
        command
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(command, START).expect("start inventory owner")
    });
    let id = fs::read_to_string(pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let pid = pidfd_open(Pid::from_raw(id).unwrap(), PidfdFlags::empty()).unwrap();
    let ports = [owners.each_ref().map(|owner| owner.ready.address.port())];
    let actions = root.store("actions").unwrap();
    let mut command = root.router(&actions, 0, &ports);
    command
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut router = root.start(command, START).expect("start dashboard router");
    let address = router.ready.inventory.unwrap();

    let mut blobs: Vec<_> = (0..45u8).map(Blob::new).collect();
    blobs.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    let mut model: Vec<_> = blobs
        .into_iter()
        .enumerate()
        .map(|(i, blob)| {
            let copies = match i {
                BEHIND | AHEAD => [false; 3],
                THIRD_ONLY => [false, false, true],
                _ => [i % 3 != 1, i % 3 != 0, i % 2 == 0],
            };
            Row { blob, copies }
        })
        .collect();
    let mut clients = Vec::new();
    for (slot, owner) in owners.iter().enumerate() {
        let client = Client::connect(owner.ready.address).await;
        let seed: Vec<_> = model
            .iter()
            .filter(|row| row.copies[slot])
            .map(|row| &row.blob)
            .collect();
        timeout(CALL, client.put_batch(&seed))
            .await
            .unwrap()
            .unwrap();
        clients.push(client);
    }

    let partial = [true, true, false];
    {
        let _resume = pause(id, pid).await;
        let first = fetch(address, None).await;
        let cursor =
            check_page(&first, &model, partial, None).expect("32-row partial page must continue");
        assert!(model[BEHIND].blob.digest.hash.as_str() < cursor);
        assert!(model[AHEAD].blob.digest.hash.as_str() > cursor);

        // An insert behind the cursor must stay excluded from its suffix.
        // An insert ahead must be visible on the very next request.
        let additions = [&model[BEHIND].blob, &model[AHEAD].blob];
        timeout(CALL, clients[0].put_batch(&additions))
            .await
            .unwrap()
            .unwrap();
        model[BEHIND].copies[0] = true;
        model[AHEAD].copies[0] = true;
        let second = fetch(address, Some(cursor)).await;
        assert!(check_page(&second, &model, partial, Some(cursor)).is_none());
        let fresh = fetch(address, None).await;
        let next = check_page(&fresh, &model, partial, None).unwrap();
        assert!(
            next < cursor,
            "behind-cursor insertion must change a fresh first page"
        );
    }

    // Cancelled page RPCs may briefly overlap on the just-resumed owner.
    let first = timeout(CALL, async {
        loop {
            let page = fetch(address, None).await;
            if page["available"] == json!([true, true, true]) {
                return page;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("third owner's inventory did not recover");
    let cursor = check_page(&first, &model, [true; 3], None).unwrap();
    let second = fetch(address, Some(cursor)).await;
    assert!(check_page(&second, &model, [true; 3], Some(cursor)).is_none());
    // Direct wire reads prove all stored bytes and deliberate absences
    // survived the operator queries, including the third-only object.
    for (slot, client) in clients.iter().enumerate() {
        let expected: Vec<_> = model
            .iter()
            .map(|row| (&row.blob, row.copies[slot]))
            .collect();
        client.verify_batch(&expected).await;
    }

    stop(&mut router);
    for owner in &mut owners {
        stop(owner);
    }
}
