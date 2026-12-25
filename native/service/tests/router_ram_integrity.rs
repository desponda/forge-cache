//! Real pinned owners and router RAM admission after corrupt and cancelled reads.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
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
use forge_service::store::Store;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::SocketAddrV4,
    os::{fd::OwnedFd, unix::fs::FileExt},
    process::Command,
    sync::Arc,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};
use tonic::Code;
use wire::build::bazel::remote::execution::v2::Digest;

const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(8);
const EVENT: Duration = Duration::from_secs(2);
const SIZE: usize = 8 << 10;

struct Blob {
    label: &'static str,
    data: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn new(label: &'static str, marker: u8) -> Self {
        let data = vec![marker; SIZE];
        let digest = Digest {
            hash: format!("{:x}", Sha256::digest(&data)),
            size_bytes: SIZE as i64,
        };
        Self {
            label,
            data,
            digest,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

struct Owner {
    service: Service,
    id: i32,
    signal: OwnedFd,
}

impl Owner {
    fn start(root: &TestRoot, slot: usize, good: &Blob, bad: &Blob) -> Self {
        let dir = root.store(&format!("owner-{slot}")).unwrap();
        let mut store = Store::open(&dir, 1 << 20, 32, 64).unwrap();
        for blob in [good, bad] {
            store
                .put(Sha256::digest(&blob.data).into(), &blob.data)
                .unwrap();
        }
        drop(store);
        let segment = dir.join("payload.v1.seg");
        assert_eq!(
            fs::read(&segment).unwrap(),
            [good.data.as_slice(), bad.data.as_slice()].concat()
        );
        let file = fs::OpenOptions::new().write(true).open(segment).unwrap();
        if slot == 0 {
            file.write_all_at(&[255], 0).unwrap();
        }
        file.write_all_at(&[255], SIZE as u64).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let pid_file = root.path().join(format!("owner-{slot}.pid"));
        let mut command = Command::new("/bin/sh");
        command
            .env_clear()
            .env("TOKIO_WORKER_THREADS", "2")
            .args([
                "-c",
                r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
                "owner-pid",
            ])
            .arg(&pid_file)
            .arg(env!("CARGO_BIN_EXE_forge-service"))
            .arg(&dir)
            .arg("0");
        let service = root.start(command, CALL).unwrap();
        let id = fs::read_to_string(pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let signal = pidfd_open(Pid::from_raw(id).unwrap(), PidfdFlags::empty()).unwrap();
        Self {
            service,
            id,
            signal,
        }
    }

    async fn pause(&self) -> Resume<'_> {
        let resume = Resume(&self.signal);
        pidfd_send_signal(&self.signal, Signal::STOP).unwrap();
        timeout(EVENT, async {
            loop {
                let status = fs::read_to_string(format!("/proc/{}/status", self.id)).unwrap();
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
        .expect("owner did not stop");
        resume
    }
}

struct Resume<'a>(&'a OwnedFd);
impl Drop for Resume<'_> {
    fn drop(&mut self) {
        let _ = pidfd_send_signal(self.0, Signal::CONT);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Ram {
    keys: u64,
    bytes: u64,
    fills: u64,
    failures: u64,
    attempts: [u64; 3],
}

async fn scrape(address: SocketAddrV4) -> Ram {
    let report = http::scrape_while_busy(address).await;
    let value = |name: &str| {
        let mut values = report.lines().filter_map(|line| {
            let (key, value) = line.split_once(' ')?;
            (key == name).then_some(value)
        });
        let count = values.next().expect(name).parse().unwrap();
        assert!(values.next().is_none(), "duplicate {name}");
        count
    };
    Ram {
        keys: value("forge_cache_frontend_ram_resident_keys"),
        bytes: value("forge_cache_frontend_ram_resident_bytes"),
        fills: value("forge_cache_frontend_ram_verified_fills_total"),
        failures: value("forge_cache_frontend_ram_failures_total"),
        attempts: std::array::from_fn(|i| {
            value(&format!(
                "forge_mirror_read_attempts_total{{group=\"0\",peer=\"{i}\"}}"
            ))
        }),
    }
}

async fn batch(client: &Client, blob: &Blob, code: Code) {
    let reply = timeout(CALL, client.batch(&[(blob, code == Code::Ok)]))
        .await
        .unwrap()
        .unwrap();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one batch item")
    };
    assert_eq!(item.digest.as_ref(), Some(&blob.digest));
    assert_eq!(item.compressor, 0);
    assert_eq!(item.status.as_ref().map_or(0, |s| s.code), code as i32);
    let expected = if code == Code::Ok {
        blob.data.as_slice()
    } else {
        &[]
    };
    assert_eq!(item.data.as_ref(), expected, "{}", blob.label);
}

async fn stream(client: &Client, blob: &Blob, code: Code) {
    let result = timeout(CALL, client.stream(blob, 0, 0)).await.unwrap();
    assert_eq!(
        result.err().map_or(Code::Ok, |e| e.code()),
        code,
        "{}",
        blob.label
    );
}

async fn cancel_pending(
    address: SocketAddrV4,
    metrics: SocketAddrV4,
    blob: Arc<Blob>,
    before: &Ram,
) {
    let stream_client = Client::connect_once(address).await;
    let batch_client = Client::connect_once(address).await;
    let mut pending = JoinSet::new();
    let stream_blob = blob.clone();
    pending.spawn(async move { stream_client.stream(&stream_blob, 0, 0).await.unwrap() });
    let batch_blob = blob;
    pending.spawn(async move {
        batch_client.batch(&[(&batch_blob, true)]).await.unwrap();
    });
    let attempts = before.attempts.iter().sum::<u64>();
    timeout(EVENT, async {
        loop {
            let sample = scrape(metrics).await;
            assert_eq!(sample.fills, before.fills);
            assert_eq!((sample.keys, sample.bytes), (before.keys, before.bytes));
            assert_eq!(sample.failures, before.failures);
            if sample.attempts.iter().sum::<u64>() == attempts + 2 {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both reads must reach the paused owners");
    pending.abort_all();
    for _ in 0..2 {
        assert!(
            timeout(EVENT, pending.join_next())
                .await
                .unwrap()
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
    }
    // The stream cancellation guard records a failure as soon as the
    // router drops the unfinished fill. Owners remain stopped throughout.
    timeout(EVENT, async {
        loop {
            let sample = scrape(metrics).await;
            assert_eq!(sample.fills, before.fills);
            assert_eq!((sample.keys, sample.bytes), (before.keys, before.bytes));
            assert_eq!(sample.attempts.iter().sum::<u64>(), attempts + 2);
            if sample.failures == before.failures + 1 {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("router did not drop the cancelled fill");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_ram_requires_two_verified_reads_after_corruption_and_cancellation() {
    let root = TestRoot::new().unwrap();
    let good = Blob::new("corrupt primary with verified fallback", 17);
    let bad = Blob::new("corrupt on all owners", 39);
    let probation = Arc::new(Blob::new("initially absent", 71));
    let mut owners = std::array::from_fn::<_, 3, _>(|i| Owner::start(&root, i, &good, &bad));
    let ports = owners
        .each_ref()
        .map(|owner| owner.service.ready.address.port());
    let actions = root.store("actions").unwrap();
    let mut command = root.router(&actions, 0, &[ports]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_FRONTEND_RAM_BYTES", (2 * SIZE).to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit");
    let mut router = root.start(command, CALL).unwrap();
    let address = router.ready.address;
    let metrics = router.ready.inventory.unwrap();
    let client = Client::connect_once(address).await;

    batch(&client, &good, Code::Ok).await;
    let first = scrape(metrics).await;
    assert_eq!(
        first,
        Ram {
            keys: 0,
            bytes: 0,
            fills: 1,
            failures: 0,
            attempts: [1, 1, 0]
        }
    );
    stream(&client, &bad, Code::DataLoss).await;
    batch(&client, &bad, Code::DataLoss).await;
    assert_eq!(
        scrape(metrics).await,
        Ram {
            failures: 2,
            attempts: [3, 3, 2],
            ..first
        }
    );
    stream(&client, &good, Code::Ok).await;
    let warm = scrape(metrics).await;
    assert_eq!(
        warm.attempts,
        [4, 4, 2],
        "ByteStream must also bypass the corrupt primary"
    );
    assert_eq!(
        (warm.fills, warm.keys, warm.bytes, warm.failures),
        (2, 1, SIZE as u64, 2)
    );

    batch(&client, &probation, Code::NotFound).await;
    stream(&client, &probation, Code::NotFound).await;
    let absent = scrape(metrics).await;
    assert_eq!(
        (absent.fills, absent.keys, absent.bytes, absent.failures),
        (2, 1, SIZE as u64, 4)
    );
    timeout(CALL, client.put_batch(&[&probation]))
        .await
        .unwrap()
        .unwrap();
    {
        let _paused = tokio::join!(owners[0].pause(), owners[1].pause(), owners[2].pause());
        cancel_pending(address, metrics, Arc::clone(&probation), &absent).await;
    }

    stream(&client, &probation, Code::Ok).await;
    let once = scrape(metrics).await;
    assert_eq!((once.fills, once.keys, once.bytes), (3, 1, SIZE as u64));
    batch(&client, &probation, Code::Ok).await;
    let twice = scrape(metrics).await;
    assert_eq!(
        (twice.fills, twice.keys, twice.bytes),
        (4, 2, (2 * SIZE) as u64)
    );

    for owner in &mut owners {
        assert!(owner.service.terminate(CONNECT).unwrap().status.success());
    }
    batch(&client, &good, Code::Ok).await;
    stream(&client, &probation, Code::Ok).await;
    batch(&client, &bad, Code::Unavailable).await;
    stream(&client, &bad, Code::Unavailable).await;
    assert!(router.terminate(CONNECT).unwrap().status.success());
}
