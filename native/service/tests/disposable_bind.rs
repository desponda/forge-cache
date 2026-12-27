//! Admission and cold reopen of a bound disposable action-only store.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};

const WAIT: Duration = Duration::from_secs(10);
const MAX_BYTES: u64 = 16 << 20;

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn output(command: &mut Command) -> Output {
    process::output(command, WAIT, 8192).expect("bounded disposable CLI")
}

fn refused(command: &mut Command) {
    let failed = output(command);
    assert_eq!(failed.status.code(), Some(1), "{command:?}: {failed:?}");
    assert!(failed.stdout.is_empty(), "{command:?}: {failed:?}");
    assert!(!failed.stderr.is_empty(), "{command:?}: {failed:?}");
}

fn success(command: &mut Command) -> Vec<u8> {
    let done = output(command);
    assert!(done.status.success(), "{command:?}: {done:?}");
    done.stdout
}

fn prepare(dir: &Path) -> String {
    let output = success(cli().arg("prepare-member").arg(dir));
    let pin = std::str::from_utf8(&output)
        .unwrap()
        .strip_suffix('\n')
        .expect("one newline-terminated member pin");
    assert_eq!(pin.len(), 64);
    assert!(pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert!(pin.bytes().any(|b| b != b'0'));
    pin.to_owned()
}

fn configure(file: &Path, cas: &[String; 2], actions: &[String; 2]) -> Command {
    let mut command = cli();
    command
        .arg("disposable-layout")
        .arg(file)
        .arg(cas.join(","))
        .arg(actions.join(","));
    command
}

fn shard(verb: &str, file: &Path, port: u16, dir: &Path) -> Command {
    let mut command = cli();
    command.arg(verb).arg(file).arg(port.to_string()).arg(dir);
    command
}

fn store(dir: &Path) -> Store {
    Store::open_existing(dir, MAX_BYTES, 1024, 4096).expect("strict fixture store open")
}

fn empty_receipt(dir: &Path, pin: &str) -> Option<(u64, [u8; 32])> {
    let store = store(dir);
    assert_eq!(
        format!(
            "{:x}",
            sha2::digest::Output::<Sha256>::from(store.member_id().unwrap().unwrap())
        ),
        pin
    );
    let usage = store.inventory_summary().unwrap();
    assert_eq!(
        (usage.objects, usage.actions, usage.committed_end),
        (0, 0, 0)
    );
    store.placement_receipt().unwrap()
}

fn stop(mut service: Service) {
    let exit = service
        .terminate(WAIT)
        .expect("stop and reap fixture process");
    assert!(exit.status.success(), "{exit:?}");
}

#[test]
fn disposable_action_binding_is_explicit_strict_and_immutable() {
    let root = TestRoot::new().unwrap();
    let [cas_a, cas_b, action_a, action_b, empty] =
        ["cas-a", "cas-b", "action-a", "action-b", "empty"].map(|name| root.store(name).unwrap());
    let [cas_pin_a, cas_pin_b, action_pin_a, action_pin_b] =
        [&cas_a, &cas_b, &action_a, &action_b].map(|dir| prepare(dir));

    // Use the second action pin with a valid standard store that contains
    // data. A correct slot and pin do not make a nonempty store bindable.
    let data = b"existing storage payload";
    let key = Sha256::digest(data).into();
    store(&action_b).put(key, data).unwrap();

    let [
        cas_socket_a,
        cas_socket_b,
        action_socket_a,
        action_socket_b,
        unknown_socket,
    ] = std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let cas_port = port(&cas_socket_a);
    let action_port = port(&action_socket_a);
    let action_port_b = port(&action_socket_b);
    let unknown = port(&unknown_socket);
    let cas = [
        format!("{cas_port}={cas_pin_a}"),
        format!("{}={cas_pin_b}", port(&cas_socket_b)),
    ];
    let actions = [
        format!("{action_port}={action_pin_a}"),
        format!("{action_port_b}={action_pin_b}"),
    ];

    let layout = root.path().join("placement.layout");
    let reordered = root.path().join("reordered.layout");
    success(&mut configure(&layout, &cas, &actions));
    let swapped = [cas[1].clone(), cas[0].clone()];
    success(&mut configure(&reordered, &swapped, &actions));
    let original = fs::read(&layout).unwrap();
    let other = fs::read(&reordered).unwrap();
    assert_ne!(
        other, original,
        "ordered CAS roster must affect layout identity"
    );
    refused(&mut configure(&layout, &swapped, &actions));
    assert_eq!(fs::read(&layout).unwrap(), original);

    // Free the target port so a broken startup cannot pass a negative
    // assertion merely by losing the listener bind.
    drop(action_socket_a);
    let missing = root.path().join("missing");
    for dir in [&missing, &empty] {
        for verb in ["disposable-bind", "disposable-actions"] {
            refused(&mut shard(verb, &layout, action_port, dir));
        }
    }
    assert!(!missing.exists());
    assert!(empty.read_dir().unwrap().next().is_none());
    refused(&mut shard(
        "disposable-actions",
        &layout,
        action_port,
        &action_a,
    ));
    refused(&mut shard("disposable-bind", &layout, unknown, &action_a));
    refused(&mut shard("disposable-bind", &layout, cas_port, &cas_a));
    refused(&mut shard(
        "disposable-bind",
        &layout,
        action_port_b,
        &action_a,
    ));
    refused(&mut shard("disposable-bind", &layout, action_port, &cas_a));
    refused(&mut shard(
        "disposable-bind",
        &layout,
        action_port_b,
        &action_b,
    ));
    assert_eq!(empty_receipt(&action_a, &action_pin_a), None);
    assert_eq!(empty_receipt(&cas_a, &cas_pin_a), None);
    {
        let data_store = store(&action_b);
        assert_eq!(data_store.placement_receipt().unwrap(), None);
        assert_eq!(
            data_store.get(key, data.len() as u64).unwrap().as_deref(),
            Some(data.as_slice())
        );
    }

    // A live regular owner of this prepared store blocks offline attachment.
    let mut ordinary = root.owner(&action_a, 0);
    ordinary.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let ordinary = root.start(ordinary, WAIT).expect("unbound standard owner");
    refused(&mut shard(
        "disposable-bind",
        &layout,
        action_port,
        &action_a,
    ));
    stop(ordinary);
    assert_eq!(empty_receipt(&action_a, &action_pin_a), None);

    success(&mut shard(
        "disposable-bind",
        &layout,
        action_port,
        &action_a,
    ));
    let receipt = empty_receipt(&action_a, &action_pin_a).expect("durable layout binding");
    assert_eq!(receipt.0, 1);
    assert_ne!(receipt.1, [0; 32]);

    // The bound receipt is for the correct layout, but a different action
    // port in that layout selects a different pin.
    drop(action_socket_b);
    refused(&mut shard(
        "disposable-actions",
        &layout,
        action_port_b,
        &action_a,
    ));
    assert_eq!(empty_receipt(&action_a, &action_pin_a), Some(receipt));

    // The same port and pin occur in both layouts. The binding must reject
    // the foreign order even when supplied at the original filename.
    fs::write(&layout, &other).unwrap();
    refused(&mut shard(
        "disposable-actions",
        &layout,
        action_port,
        &action_a,
    ));
    refused(&mut shard(
        "disposable-bind",
        &layout,
        action_port,
        &action_a,
    ));
    assert_eq!(empty_receipt(&action_a, &action_pin_a), Some(receipt));
    assert_eq!(fs::read(&layout).unwrap(), other);
    fs::write(&layout, &original).unwrap();

    refused(&mut root.owner(&action_a, 0));
    refused(
        root.owner(&action_a, 0)
            .env("FORGE_REQUIRE_EXISTING_STORE", "1"),
    );
    for _ in 0..2 {
        let service = root
            .start(
                shard("disposable-actions", &layout, action_port, &action_a),
                WAIT,
            )
            .expect("bound action shard ready");
        assert_eq!(service.ready.address.port(), action_port);
        stop(service);
        assert_eq!(empty_receipt(&action_a, &action_pin_a), Some(receipt));
    }
    assert_eq!(fs::read(&layout).unwrap(), original);

    drop(cas_socket_a);
    let mut ordinary = root.owner(&cas_a, cas_port);
    ordinary.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    stop(
        root.start(ordinary, WAIT)
            .expect("standard CAS role stays usable"),
    );
}
