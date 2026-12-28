//! Real standard owners behind the opt-in disposable router.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use std::{os::unix::process::ExitStatusExt, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout_at};
use tonic::{Code, Request, Status, transport::Endpoint};
use wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};
use wire_client::{Blob, Client, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const RECONNECT: Duration = Duration::from_secs(15);
const OWNER_COUNT: usize = 4;
const DOWN: usize = 1;
const HEALTHY: usize = 3;
const PIN_HEADER: &str = "x-forge-static-replica-v1";
const WRONG_PIN: &str = "wrong storage member";

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn prepare(dir: &Path) -> String {
    let output = process::output(cli().arg("prepare-member").arg(dir), START, 4096)
        .expect("bounded prepare-member");
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let pin = text.strip_suffix('\n').expect("one line with the pin");
    assert_eq!(pin.len(), 64);
    assert!(pin.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')));
    assert!(pin.bytes().any(|c| c != b'0'));
    pin.to_owned()
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    let service = root.start(command, START).expect("prepared owner ready");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

async fn owner_pin(service: &Service) -> String {
    let endpoint = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC);
    let reply = CapabilitiesClient::new(endpoint.connect_lazy())
        .get_capabilities(Request::new(GetCapabilitiesRequest::default()))
        .await
        .expect("owner capabilities");
    let pins = reply.metadata().get_all(PIN_HEADER);
    let mut pins = pins.iter();
    let pin = pins.next().unwrap().to_str().unwrap().to_owned();
    assert!(pins.next().is_none());
    pin
}

fn router(root: &TestRoot, dir: &Path) -> Service {
    let mut command = cli();
    command.arg("disposable-router").arg(dir).arg("0");
    root.start(command, START).expect("disposable router ready")
}

// Derive each expected slot independently from SHA-256's first two bytes.
// The label separates cases even if two bounded searches use the same nonce.
fn for_slot(slot: usize, label: u8, size: usize) -> Blob {
    let mut bytes = (0..size).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    bytes[2] = label;
    for nonce in 0..256u16 {
        bytes[..2].copy_from_slice(&nonce.to_le_bytes());
        let hash = digest(&bytes).hash;
        let lo = u8::from_str_radix(&hash[..2], 16).unwrap();
        let hi = u8::from_str_radix(&hash[2..4], 16).unwrap();
        if usize::from(u16::from_le_bytes([lo, hi])) % OWNER_COUNT == slot {
            return Blob::new(&bytes);
        }
    }
    panic!("fixture did not reach slot {slot} for label {label}");
}

fn kill(service: &mut Service) {
    let exit = service.crash(START).expect("kill and reap owner");
    assert_eq!(
        exit.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );
}

fn error<T: std::fmt::Debug>(result: Result<T, Status>, code: Code) -> Status {
    let status = result.expect_err("RPC unexpectedly succeeded");
    assert_eq!(status.code(), code, "{status}");
    status
}

async fn wait_for_reopen(client: &Client, item: &Blob) {
    let until = tokio::time::Instant::now() + RECONNECT;
    timeout_at(until, async {
        loop {
            // A classified disconnect can still return a miss while the
            // existing connection to the old process is being retired.
            let missing = client.find(&[item]).await.expect("reconnecting presence");
            if missing.is_empty() {
                break;
            }
            assert_eq!(missing, [digest(&item.data)]);
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("live router did not reach the strictly reopened owner");
}

async fn wait_for_wrong_pin(client: &Client, item: &Blob) {
    let until = tokio::time::Instant::now() + RECONNECT;
    timeout_at(until, async {
        loop {
            match client.find(&[item]).await {
                Ok(missing) => assert_eq!(missing, [digest(&item.data)]),
                Err(status) => {
                    assert_eq!(status.code(), Code::Unavailable, "{status}");
                    assert_eq!(status.message(), WRONG_PIN);
                    break;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("same-port substitute was treated as a miss");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_routes_one_copy_and_fences_an_offline_or_substituted_owner() {
    let root = TestRoot::new().unwrap();
    let paths = ["owner-a", "owner-b", "owner-c", "owner-d"].map(|name| root.store(name).unwrap());
    let pins = paths.each_ref().map(|path| prepare(path));
    // The cold router starts while this owner is down and still enrolled.
    let [offline] = restart_ports::reserve().expect("reserve the restartable owner port");
    let mut offline = Some(offline);
    let mut owners: [Service; OWNER_COUNT] = std::array::from_fn(|slot| {
        let port = if slot == DOWN {
            restart_ports::release(offline.take().unwrap())
        } else {
            0
        };
        owner(&root, &paths[slot], port)
    });
    let ports = owners.each_ref().map(|node| node.ready.address.port());
    for (node, pin) in owners.iter().zip(&pins) {
        assert_eq!(owner_pin(node).await, *pin);
    }

    let dir = root.store("router").unwrap();
    let initialized = process::output(
        cli()
            .arg("disposable-init")
            .arg(&dir)
            .args(ports.map(|port| port.to_string())),
        START,
        4096,
    )
    .expect("bounded disposable-init");
    assert!(initialized.status.success(), "{initialized:?}");

    let mut warm_router = router(&root, &dir);
    let warm = Client::new(&warm_router);
    let seeded = [0, 1, 2, 3].map(|slot| for_slot(slot, 1, 4096));
    warm.put(&seeded.each_ref()).await;

    let stream = for_slot(DOWN, 2, (256 << 10) + 19);
    assert_eq!(
        warm.upload(&stream).await.unwrap(),
        stream.data.len() as i64
    );
    warm.complete(&stream).await;
    for (slot, service) in owners.iter().enumerate() {
        let direct = Client::new(service);
        let codes: [Code; OWNER_COUNT] = std::array::from_fn(|index| {
            if index == slot {
                Code::Ok
            } else {
                Code::NotFound
            }
        });
        direct.read(&seeded.each_ref(), &codes).await;
        direct.stream(&stream, 0, 0, codes[DOWN]).await;
    }

    drop(warm);
    assert!(warm_router.terminate(START).unwrap().status.success());
    kill(&mut owners[DOWN]);
    let mut cold_router = router(&root, &dir);
    let cold = Client::new(&cold_router);
    let pair = [&seeded[DOWN], &seeded[HEALTHY]];
    cold.missing(&pair, &[&seeded[DOWN]]).await;
    cold.read(&pair, &[Code::NotFound, Code::Ok]).await;
    cold.stream(&stream, 0, 0, Code::NotFound).await;
    cold.stream(&seeded[HEALTHY], 7, 23, Code::Ok).await;
    cold.complete(&seeded[HEALTHY]).await;

    let refused_batch = for_slot(DOWN, 3, 4096);
    let accepted_batch = for_slot(HEALTHY, 3, 4096);
    cold.write(
        &[&refused_batch, &accepted_batch],
        &[Code::Unavailable, Code::Ok],
    )
    .await
    .expect("one unavailable item cannot block the healthy shard");
    let refused_stream = for_slot(DOWN, 4, (256 << 10) + 29);
    let accepted_stream = for_slot(HEALTHY, 4, (256 << 10) + 29);
    error(cold.upload(&refused_stream).await, Code::Unavailable);
    for blob in [&stream, &refused_stream] {
        let status = cold
            .query(blob)
            .await
            .expect_err("absent owner confirmed an upload");
        assert!(
            matches!(status.code(), Code::NotFound | Code::Unavailable),
            "{status}"
        );
    }
    assert_eq!(
        cold.upload(&accepted_stream).await.unwrap(),
        accepted_stream.data.len() as i64
    );
    cold.complete(&accepted_stream).await;
    cold.read(&[&accepted_batch], &[Code::Ok]).await;
    cold.stream(&accepted_stream, 0, 0, Code::Ok).await;

    owners[DOWN] = owner(&root, &paths[DOWN], ports[DOWN]);
    assert_eq!(owner_pin(&owners[DOWN]).await, pins[DOWN]);
    wait_for_reopen(&cold, &seeded[DOWN]).await;
    cold.read(&pair, &[Code::Ok, Code::Ok]).await;
    cold.stream(&stream, 0, 0, Code::Ok).await;
    cold.complete(&stream).await;
    let refused = [&refused_batch, &refused_stream];
    for (slot, service) in owners.iter().enumerate() {
        let direct = Client::new(service);
        direct.missing(&refused, &refused).await;
        let status = if slot == HEALTHY {
            Code::Ok
        } else {
            Code::NotFound
        };
        direct.read(&[&accepted_batch], &[status]).await;
        direct.stream(&accepted_stream, 7, 23, status).await;
    }
    cold.missing(&refused, &refused).await;
    error(cold.query(&refused_stream).await, Code::NotFound);

    kill(&mut owners[DOWN]);
    let substitute_path = root.store("substitute").unwrap();
    let substitute_pin = prepare(&substitute_path);
    assert_ne!(substitute_pin, pins[DOWN]);
    let mut substitute = owner(&root, &substitute_path, ports[DOWN]);
    assert_eq!(owner_pin(&substitute).await, substitute_pin);
    let direct = Client::new(&substitute);
    direct.put(&[&seeded[DOWN]]).await;
    wait_for_wrong_pin(&cold, &seeded[DOWN]).await;
    assert_eq!(
        error(cold.find(&pair).await, Code::Unavailable).message(),
        WRONG_PIN
    );
    cold.stream(&seeded[DOWN], 0, 0, Code::Unavailable).await;
    assert_eq!(
        error(cold.query(&stream).await, Code::Unavailable).message(),
        WRONG_PIN
    );
    assert_eq!(
        error(cold.upload(&refused_stream).await, Code::Unavailable).message(),
        WRONG_PIN
    );
    direct.missing(&refused, &refused).await;
    cold.read(&[&accepted_batch], &[Code::Ok]).await;

    drop(direct);
    assert!(substitute.terminate(START).unwrap().status.success());
    owners[DOWN] = owner(&root, &paths[DOWN], ports[DOWN]);
    assert_eq!(owner_pin(&owners[DOWN]).await, pins[DOWN]);
    wait_for_reopen(&cold, &seeded[DOWN]).await;
    cold.stream(&stream, 0, 0, Code::Ok).await;
    cold.missing(&refused, &refused).await;

    drop(cold);
    assert!(cold_router.terminate(START).unwrap().status.success());
    for mut service in owners {
        assert!(service.terminate(START).unwrap().status.success());
    }
}

#[path = "disposable_router/hot_reads.rs"]
mod hot_reads;

#[path = "disposable_router/settings.rs"]
mod settings;
