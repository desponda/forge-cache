//! Offline disposable-capacity must authenticate its own authority and every sample.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[path = "disposable_capacity/large.rs"]
mod large;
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

use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};

const FORGE: &str = env!("CARGO_BIN_EXE_forge-service");
const WAIT: Duration = Duration::from_secs(10);
const PLACEMENT: &str = "placement.v1";
const QUOTAS: [u64; 2] = [31, 63];

fn cli(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(FORGE);
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

fn run(command: &mut Command) -> Output {
    process::output(command, WAIT, 8192).expect("bounded disposable CLI")
}

fn capacity(dir: &Path) -> Output {
    run(&mut cli("disposable-capacity", dir))
}

fn init(dir: &Path, ports: [u16; 2]) -> Output {
    run(cli("disposable-init", dir).args(ports.map(|port| port.to_string())))
}

fn refused(output: Output) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "unexpected report: {output:?}");
    assert!(!output.stderr.is_empty(), "{output:?}");
}

fn owner(root: &TestRoot, dir: &Path, port: u16, quota: u64) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_OBJECTS", quota.to_string());
    let service = root.start(command, WAIT).expect("prepared owner ready");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn prepare(dir: &Path) -> String {
    prepared_pin(run(&mut cli("prepare-member", dir)))
}

fn prepared_pin(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let pin = text.strip_suffix('\n').expect("newline-terminated pin");
    assert_eq!(pin.len(), 64);
    assert!(pin.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')));
    pin.to_owned()
}

struct Lab {
    root: TestRoot,
    paths: [PathBuf; 2],
    pins: [String; 2],
    ports: [u16; 2],
    owners: [Service; 2],
}

impl Lab {
    fn start() -> Self {
        let root = TestRoot::new().unwrap();
        let paths = ["left", "right"].map(|name| root.store(name).unwrap());
        let pins = paths.each_ref().map(|dir| prepare(dir));
        assert_ne!(pins[0], pins[1]);
        let owners = [
            owner(&root, &paths[0], 0, QUOTAS[0]),
            owner(&root, &paths[1], 0, QUOTAS[1]),
        ];
        let ports = owners.each_ref().map(|owner| owner.ready.address.port());
        Self {
            root,
            paths,
            pins,
            ports,
            owners,
        }
    }

    fn authority(&self, name: &str, ports: [u16; 2]) -> PathBuf {
        let dir = self.root.store(name).unwrap();
        let output = init(&dir, ports);
        assert!(output.status.success(), "{output:?}");
        dir
    }
}

fn report(dir: &Path, observed: usize) -> Value {
    let output = capacity(dir);
    assert!(output.status.success(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).expect("one capacity report");
    assert_eq!(report["schema"], "forge-disposable-capacity-v1");
    assert_eq!(report["copies"], 1);
    assert_eq!(report["observed_owners"], observed);
    assert_eq!(report["complete"], observed == 2);
    let owners = report["owners"].as_array().unwrap();
    assert_eq!(owners.len(), 2);
    for (slot, row) in owners.iter().enumerate() {
        assert_eq!(row["slot"], slot);
    }
    if observed == 1 {
        assert_eq!(
            report["totals"],
            json!({
                "indexed_chunk_bytes": null,
                "payload_allocated_bytes": null,
                "index_allocated_bytes": null,
            })
        );
    } else {
        assert_eq!(report["totals"]["indexed_chunk_bytes"], "0");
        for field in ["payload_allocated_bytes", "index_allocated_bytes"] {
            let parse = |value: &Value| value.as_str().unwrap().parse::<u128>().unwrap();
            let sum = parse(&owners[0]["capacity"][field]) + parse(&owners[1]["capacity"][field]);
            assert_eq!(parse(&report["totals"][field]), sum);
        }
    }
    report
}

fn empty_owner(report: &Value, slot: usize, quota: u64) {
    let row = &report["owners"][slot];
    assert_eq!(row["status"], "ok");
    let capacity = &row["capacity"];
    assert_eq!(
        capacity["objects"],
        json!({"used": "0", "limit": quota.to_string(), "remaining": quota.to_string()})
    );
    assert_eq!(capacity["committed_end_bytes"], "0");
    assert_eq!(capacity["reserved_tail_bytes"], "0");
    assert_eq!(capacity["action_result_bytes"], "0");
    assert_eq!(capacity["indexed_chunk_bytes"], "0");
}

#[test]
fn disposable_capacity_reports_only_pinned_owners_and_requires_stopped_router() {
    let mut lab = Lab::start();
    let dir = lab.authority("authority", lab.ports);
    let complete = report(&dir, 2);
    empty_owner(&complete, 0, QUOTAS[0]);
    empty_owner(&complete, 1, QUOTAS[1]);

    let exit = lab.owners[1]
        .crash(WAIT)
        .expect("kill and reap right owner");
    assert_eq!(
        exit.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );
    let missing = report(&dir, 1);
    empty_owner(&missing, 0, QUOTAS[0]);
    let row = &missing["owners"][1];
    assert!(matches!(
        row["status"].as_str(),
        Some("transport_error" | "timeout")
    ));
    assert_eq!(row["capacity"], Value::Null);

    let different = lab.root.store("substitute").unwrap();
    assert_ne!(prepare(&different), lab.pins[1]);
    let mut substitute = owner(&lab.root, &different, lab.ports[1], QUOTAS[1] + 1);
    let wrong_pin = report(&dir, 1);
    empty_owner(&wrong_pin, 0, QUOTAS[0]);
    assert_eq!(
        wrong_pin["owners"][1],
        json!({"slot": 1, "status": "identity_mismatch", "capacity": null})
    );
    assert!(substitute.terminate(WAIT).unwrap().status.success());

    lab.owners[1] = owner(&lab.root, &lab.paths[1], lab.ports[1], QUOTAS[1]);
    empty_owner(&report(&dir, 2), 1, QUOTAS[1]);

    let mut router = lab
        .root
        .start(
            {
                let mut command = cli("disposable-router", &dir);
                command.arg("0");
                command
            },
            WAIT,
        )
        .expect("disposable router owns the action database");
    refused(capacity(&dir));
    assert!(router.terminate(WAIT).unwrap().status.success());
    empty_owner(&report(&dir, 2), 1, QUOTAS[1]);
}

#[test]
fn disposable_capacity_refuses_valid_foreign_placement_before_report() {
    let lab = Lab::start();
    let reverse = [lab.ports[1], lab.ports[0]];
    let first = lab.authority("first", lab.ports);
    let second = lab.authority("second", reverse);
    let first_file = first.join(PLACEMENT);
    let second_file = second.join(PLACEMENT);
    let first_roster = fs::read(&first_file).unwrap();
    let second_roster = fs::read(&second_file).unwrap();
    assert_ne!(first_roster, second_roster);
    empty_owner(&report(&first, 2), 0, QUOTAS[0]);
    empty_owner(&report(&second, 2), 0, QUOTAS[1]);

    refused(init(&first, reverse));
    assert_eq!(fs::read(&first_file).unwrap(), first_roster);

    // Both entire manifests were produced by the CLI, with healthy pins and
    // valid seals. Only their respective databases can disambiguate them.
    fs::write(&first_file, &second_roster).unwrap();
    fs::write(&second_file, &first_roster).unwrap();
    refused(capacity(&first));
    refused(capacity(&second));
    assert_eq!(fs::read(&first_file).unwrap(), second_roster);
    assert_eq!(fs::read(&second_file).unwrap(), first_roster);

    fs::write(&first_file, &first_roster).unwrap();
    fs::write(&second_file, &second_roster).unwrap();
    empty_owner(&report(&first, 2), 0, QUOTAS[0]);
    empty_owner(&report(&second, 2), 0, QUOTAS[1]);
}

fn interrupted_files(dir: &Path) -> BTreeMap<OsString, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let info = entry.metadata().unwrap();
            assert!(info.is_file() && info.len() <= 1024);
            (entry.file_name(), fs::read(entry.path()).unwrap())
        })
        .collect()
}

#[test]
fn disposable_capacity_refuses_a_mid_init_cut_and_reinit_preserves_it() {
    let lab = Lab::start();
    let complete = lab.authority("complete", lab.ports);
    let interrupted = lab.root.store("interrupted").unwrap();
    // One shell block fits the complete two-owner manifest, but prevents
    // redb from growing its file enough to commit the authority receipt.
    let output = run(Command::new("/bin/sh")
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .args([
            "-c",
            "set -e; ulimit -c 0; ulimit -f 1; trap '' XFSZ; exec \"$@\"",
            "disposable-init-cut",
            FORGE,
            "disposable-init",
        ])
        .arg(&interrupted)
        .args(lab.ports.map(|port| port.to_string())));
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let before = interrupted_files(&interrupted);
    assert_eq!(
        before[std::ffi::OsStr::new(PLACEMENT)],
        fs::read(complete.join(PLACEMENT)).unwrap(),
        "the failure must occur after the exact manifest was stored"
    );

    refused(capacity(&interrupted));
    assert_eq!(interrupted_files(&interrupted), before);
    refused(init(&interrupted, lab.ports));
    assert_eq!(interrupted_files(&interrupted), before);
    empty_owner(&report(&complete, 2), 0, QUOTAS[0]);
}
