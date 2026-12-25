use super::{Blob, Client, EXIT, START, http};
use crate::support::{Service, TestRoot};
use rustix::process::{Signal, pidfd_send_signal};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::fd::OwnedFd,
    path::Path,
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tonic::Code;

const PEER: &[&str] = &[
    "read_attempts",
    "read_selected_items",
    "deadline_failures",
    "skipped_calls",
];
const GROUP: &[&str] = &[
    "degraded_write_items",
    "repair_completions",
    "repair_failures",
    "repair_transfer_deferrals",
];

type Series = BTreeMap<String, u64>;

fn key(metric: &str, group: usize, peer: Option<usize>) -> String {
    let peer = peer.map_or_else(String::new, |id| format!(",peer=\"{id}\""));
    format!("forge_mirror_{metric}_total{{group=\"{group}\"{peer}}}")
}

fn zero() -> Series {
    let mut result = BTreeMap::new();
    for group in 0..2 {
        for peer in 0..3 {
            for name in PEER {
                result.insert(key(name, group, Some(peer)), 0);
            }
        }
        for name in GROUP {
            result.insert(key(name, group, None), 0);
        }
    }
    result
}

fn bump(values: &mut Series, metric: &str, group: usize, peer: Option<usize>, count: u64) {
    *values.get_mut(&key(metric, group, peer)).unwrap() += count;
}

fn parse(body: &str) -> Series {
    let allowed = zero();
    let names = PEER
        .iter()
        .chain(GROUP)
        .map(|name| format!("forge_mirror_{name}_total"))
        .collect::<BTreeSet<_>>();
    let mut seen_types = BTreeSet::new();
    let mut values = BTreeMap::new();
    for line in body.lines() {
        if line.starts_with("# HELP ") {
            continue;
        }
        if let Some(typed) = line.strip_prefix("# TYPE ") {
            let name = typed.strip_suffix(" counter").expect("mirror type");
            assert!(names.contains(name) && seen_types.insert(name), "{line}");
            continue;
        }
        let (series, value) = line.split_once(' ').expect("value delimiter");
        assert!(
            allowed.contains_key(series),
            "unexpected mirror series: {series}"
        );
        assert!(
            seen_types.contains(series.split_once('{').unwrap().0),
            "{line}"
        );
        assert!(
            !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()),
            "{line}"
        );
        assert!(
            values
                .insert(series.to_owned(), value.parse().unwrap())
                .is_none(),
            "{line}"
        );
    }
    assert_eq!(values.len(), allowed.len());
    assert_eq!(seen_types.len(), names.len());
    values
}

async fn scrape(router: &Service) -> Series {
    parse(&http::scrape(router.ready.inventory.unwrap()).await)
}

async fn repair(router: &Service, metric: &str, minimum: u64) -> Series {
    timeout(Duration::from_secs(15), async {
        loop {
            let report = scrape(router).await;
            if report[&key(metric, 0, None)] >= minimum {
                return report;
            }
            sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {metric}"))
}

fn tracked_owner(root: &TestRoot, dir: &Path, pid_file: &Path) -> Service {
    // exec preserves the PID of the direct, supervised child. The fixture
    // binds the signal handle only after that exact child announces readiness.
    let mut command = super::command_recording_pid(pid_file);
    command.arg(dir).arg("0");
    root.start(command, START).unwrap()
}

struct Resume(OwnedFd);
impl Drop for Resume {
    fn drop(&mut self) {
        let _ = pidfd_send_signal(&self.0, Signal::CONT);
    }
}

async fn pause(pid_file: &Path) -> Resume {
    let (id, fd) = super::owned_pid(pid_file);
    let guard = Resume(fd);
    pidfd_send_signal(&guard.0, Signal::STOP).unwrap();
    timeout(Duration::from_secs(2), async {
        loop {
            let status = fs::read_to_string(format!("/proc/{id}/status")).unwrap();
            if status
                .lines()
                .find_map(|line| line.strip_prefix("State:"))
                .and_then(|state| state.split_whitespace().next())
                == Some("T")
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("owned replica did not stop");
    guard
}

#[tokio::test]
async fn mirror_series_account_for_selection_cooldown_and_recovery() {
    let root = TestRoot::new().unwrap();
    let dirs = (0..6)
        .map(|i| root.store(&format!("owner{i}")).unwrap())
        .collect::<Vec<_>>();
    let pid_file = root.path().join("paused-owner.pid");
    let mut owners = vec![tracked_owner(&root, &dirs[0], &pid_file)];
    owners.extend(
        dirs[1..]
            .iter()
            .map(|dir| root.start(root.owner(dir, 0), START).unwrap()),
    );
    let ports = owners
        .iter()
        .map(|service| service.ready.address.port())
        .collect::<Vec<_>>();
    let groups = [
        [ports[0], ports[1], ports[2]],
        [ports[3], ports[4], ports[5]],
    ];
    let actions = root.store("actions").unwrap();
    let router_command = |metrics: Option<u16>| {
        let mut cmd = root.router(&actions, 0, &groups);
        cmd.env("FORGE_MIRROR_ACKS", "2");
        if let Some(port) = metrics {
            cmd.env("FORGE_INVENTORY_PORT", port.to_string());
        }
        cmd
    };
    let mut router = root.start(router_command(Some(0)), START).unwrap();
    let metrics = router.ready.inventory.unwrap();
    let mut expected = zero();
    assert_eq!(scrape(&router).await, expected);
    http::rejects(metrics, "/").await;
    let cas = Client::connect(router.ready.address).await;

    let [left, right, batch, stream] = [
        b"alpha".as_slice(),
        b"delta",
        b"beta",
        b"fresh stream output",
    ]
    .map(Blob::new);
    assert_eq!(
        [&left, &right, &batch, &stream]
            .map(|blob| u8::from_str_radix(&blob.digest.hash[..2], 16).unwrap() % 2),
        [0, 1, 0, 0]
    );
    cas.put(&[
        (&left, &left.bytes, Code::Ok),
        (&right, &right.bytes, Code::Ok),
    ])
    .await;
    cas.verify(&[&left, &left, &right]).await;
    for group in 0..2 {
        bump(&mut expected, "read_attempts", group, Some(0), 1);
        bump(
            &mut expected,
            "read_selected_items",
            group,
            Some(0),
            if group == 0 { 2 } else { 1 },
        );
    }
    for peer in 1..3 {
        cas.verify(&[&left, &right]).await;
        for group in 0..2 {
            bump(&mut expected, "read_attempts", group, Some(peer), 1);
            bump(&mut expected, "read_selected_items", group, Some(peer), 1);
        }
    }
    assert_eq!(
        cas.read(right.resource(), 0, &right.bytes, super::RPC)
            .await,
        Code::Ok
    );
    bump(&mut expected, "read_attempts", 1, Some(0), 1);
    bump(&mut expected, "read_selected_items", 1, Some(0), 1);
    assert_eq!(scrape(&router).await, expected);

    let paused = pause(&pid_file).await;
    cas.verify(&[&left]).await;
    bump(&mut expected, "read_attempts", 0, Some(0), 1);
    bump(&mut expected, "deadline_failures", 0, Some(0), 1);
    bump(&mut expected, "read_attempts", 0, Some(1), 1);
    bump(&mut expected, "read_selected_items", 0, Some(1), 1);
    assert_eq!(scrape(&router).await, expected);

    cas.put(&[
        (&batch, &batch.bytes, Code::Ok),
        (&batch, b"bad", Code::InvalidArgument),
    ])
    .await;
    cas.write(&stream).await;
    bump(&mut expected, "degraded_write_items", 0, None, 2);
    bump(&mut expected, "skipped_calls", 0, Some(0), 2);
    let failures = key("repair_failures", 0, None);
    let failed = repair(&router, "repair_failures", 1).await;
    expected.insert(failures.clone(), failed[&failures]);
    assert_eq!(failed, expected);
    drop(paused);
    let recovered = repair(&router, "repair_completions", 2).await;
    assert!(recovered[&failures] >= expected[&failures]);
    expected.insert(failures.clone(), recovered[&failures]);
    bump(&mut expected, "repair_completions", 0, None, 2);
    assert_eq!(recovered, expected);

    for owner in &owners[..3] {
        Client::connect(owner.ready.address)
            .await
            .verify(&[&batch, &stream])
            .await;
    }
    http::connection_budget(metrics, Duration::from_secs(7)).await;
    assert_eq!(scrape(&router).await, expected);
    drop(cas);
    assert_eq!(router.crash(EXIT).unwrap().status.code(), None);
    assert_eq!(owners[0].crash(EXIT).unwrap().status.code(), None);
    let error = root
        .start(router_command(Some(ports[0])), START)
        .err()
        .expect("listener took stopped owner port");
    let exit = error.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1));
    assert!(
        exit.stderr
            .contains("router metrics cannot bind an owner port"),
        "{exit:?}"
    );
    owners[0] = root.start(root.owner(&dirs[0], ports[0]), START).unwrap();
    Client::connect(owners[0].ready.address)
        .await
        .verify(&[&batch, &stream])
        .await;
    let mut restarted = root.start(router_command(Some(0)), START).unwrap();
    assert_eq!(scrape(&restarted).await, zero());
    restarted.crash(EXIT).unwrap();
    let disabled = root.start(router_command(None), START).unwrap();
    assert!(disabled.ready.inventory.is_none());
    Client::connect(disabled.ready.address)
        .await
        .verify(&[&left, &right])
        .await;
}
