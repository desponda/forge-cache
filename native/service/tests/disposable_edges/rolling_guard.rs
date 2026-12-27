//! A paused rolling edge must fence the receipt for its durable replacement.
use super::*;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{fs, os::fd::OwnedFd};
use tokio::time::sleep;

const UNCONFIRMED: &str =
    "Error: \"published growth has unconfirmed edges, check disposable-live-status\"\n";

fn id(value: &str) -> &str {
    assert_eq!(value.len(), 64, "{value:?}");
    assert!(
        value
            .bytes()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert!(value.bytes().any(|c| c != b'0'));
    value
}

fn id_line(output: &str) -> &str {
    id(output.strip_suffix('\n').expect("terminated ID"))
}

fn capture(cmd: &mut Command, path: Option<&Path>) -> Value {
    let output = setup(cmd);
    let row: Value = serde_json::from_str(&output).expect("receipt JSON");
    assert!(row.is_object());
    assert_eq!(output, format!("{row}\n"), "canonical receipt stdout");
    if let Some(path) = path {
        fs::write(path, output).unwrap();
    }
    row
}

fn refuse(cmd: &mut Command, stderr: Option<&str>) {
    let result = process::output(cmd, START, 4096).expect("bounded refusal");
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    let observed = std::str::from_utf8(&result.stderr).unwrap();
    if let Some(expected) = stderr {
        assert_eq!(observed, expected, "{cmd:?}");
    } else {
        assert!(!observed.is_empty(), "{cmd:?}: {result:?}");
    }
}

struct Pause(Option<OwnedFd>);

impl Pause {
    async fn edge(pid_path: &Path, state: &Path) -> Self {
        let pid: i32 = fs::read_to_string(pid_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let fd = pidfd_open(Pid::from_raw(pid).unwrap(), PidfdFlags::empty()).unwrap();
        let args = fs::read(format!("/proc/{pid}/cmdline")).unwrap();
        let mut args = args.split(|&byte| byte == 0).skip(1);
        assert_eq!(args.next(), Some(b"disposable-live-edge".as_slice()));
        assert_eq!(args.nth(1), Some(state.as_os_str().as_encoded_bytes()));

        let pause = Self(Some(fd));
        pidfd_send_signal(pause.0.as_ref().unwrap(), Signal::STOP).unwrap();
        timeout(START, async {
            loop {
                let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
                if status.lines().any(|line| {
                    line.strip_prefix("State:")
                        .and_then(|fields| fields.split_whitespace().next())
                        == Some("T")
                }) {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("owned edge did not stop");
        pause
    }

    fn resume(mut self) {
        pidfd_send_signal(self.0.as_ref().unwrap(), Signal::CONT).expect("resume fixture edge");
        self.0 = None;
    }
}

impl Drop for Pause {
    fn drop(&mut self) {
        if let Some(fd) = &self.0 {
            let _ = pidfd_send_signal(fd, Signal::CONT);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_replace_requires_the_paused_root_to_adopt_before_activation() {
    let Shards {
        root,
        layout: map,
        cas_pins,
        cas: [lost, survivor],
        actions,
        ..
    } = start_shards();
    let layout_bytes = fs::read(&map).unwrap();
    let base_sha = format!("{:x}", Sha256::digest(&layout_bytes));
    let mut enrolled = ["rolling-a", "rolling-b"].map(|name| {
        let state = root.path().join(name);
        let output = setup(fleet_command("init", &map, &state).args(["--rolling", "2"]));
        (id_line(&output).to_owned(), state)
    });
    enrolled.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let ids = enrolled.each_ref().map(|(id, _)| id.as_str());
    let roots = enrolled.each_ref().map(|(_, state)| state);
    assert!(ids[0] < ids[1]);
    let control = |verb, index: usize| fleet_command(verb, &map, roots[index]);
    let bind = |i, order: [usize; 2]| {
        setup(control("bind", i).arg(order.map(|index| ids[index]).join(",")))
    };
    let fleet = bind(0, [0, 1]);
    let fleet = id_line(&fleet);
    assert_eq!(id_line(&bind(1, [1, 0])), fleet);

    let pid_path = root.path().join("edge-b.pid");
    let edge_a = root
        .start(
            {
                let mut cmd = control("edge", 0);
                cmd.args(["0", "--fleet", fleet]);
                cmd
            },
            START,
        )
        .expect("rolling edge A");
    let mut edge_b_cmd = Command::new("/bin/sh");
    edge_b_cmd
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .args([
            "-ec",
            r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
            "rolling-edge",
        ])
        .arg(&pid_path)
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg("disposable-live-edge")
        .arg(&map)
        .arg(roots[1])
        .args(["0", "--fleet", fleet]);
    let edge_b = root.start(edge_b_cmd, START).expect("rolling edge B");
    let [a, b] = [&edge_a, &edge_b].map(Client::new);

    let paths = |suffix: &str| ["a", "b"].map(|host| root.path().join(format!("{host}.{suffix}")));
    let genesis_files = paths("genesis");
    let prepared_files = paths("prepared");
    let active_files = paths("active");
    let status = |i, path: Option<&Path>| capture(&mut control("status", i), path);
    let check = |row: &Value, i: usize, phase: &str, generation: u64, head: &str| {
        assert_eq!(row["phase"], phase);
        assert_eq!(row["generation"].as_u64(), Some(generation));
        assert_eq!(row["head_sha256"], head);
        assert_eq!(row["root_id"], ids[i]);
        assert_eq!(row["fleet_sha256"], fleet);
        assert_eq!(row["base_sha256"], base_sha);
    };

    let genesis_a = status(0, Some(&genesis_files[0]));
    let genesis = id(genesis_a["head_sha256"].as_str().unwrap());
    check(&genesis_a, 0, "active", 0, genesis);
    let genesis_b = status(1, Some(&genesis_files[1]));
    check(&genesis_b, 1, "active", 0, genesis);

    let candidate_dir = root.store("rolling-candidate").unwrap();
    let new_pin = prepare(&candidate_dir);
    assert_ne!(new_pin, cas_pins[0]);
    let [socket] = restart_ports::reserve().unwrap();
    let new_port = restart_ports::release(socket);
    let candidate = owner(&root, &candidate_dir, new_port);
    let target = Client::new(&candidate);
    let steady = Blob::new(&on_slot(1, |n| {
        format!("rolling survivor {n}").into_bytes()
    }));
    let fresh = Blob::new(&on_slot(0, |n| {
        format!("rolling replacement {n}").into_bytes()
    }));
    a.put(&[&steady]).await;
    b.read(&[&steady], &[Code::Ok]).await;
    target.read(&[&fresh], &[Code::NotFound]).await;
    lose(lost).await;

    let replace = |i| {
        let mut cmd = control("replace", i);
        cmd.args([genesis, "0", &cas_pins[0]])
            .arg(format!("{new_port}={new_pin}"))
            .args(&genesis_files);
        cmd
    };
    // Only A, the lower enrolled ID, can choose the replacement. The
    // follower must use A's original prepared stdout in addition to genesis.
    refuse(&mut replace(1), None);
    assert_eq!(status(1, None), genesis_b);
    let paused = Pause::edge(&pid_path, roots[1]).await;
    let prepared = capture(&mut replace(0), Some(&prepared_files[0]));
    let head = id(prepared["head_sha256"].as_str().unwrap());
    assert_ne!(head, genesis);
    check(&prepared, 0, "prepared", 1, head);

    // B can persist the operation but cannot acknowledge adoption while its
    // serving edge is stopped. A stale active receipt from B cannot stand in.
    refuse(replace(1).arg(&prepared_files[0]), Some(UNCONFIRMED));
    refuse(&mut control("status", 1), Some(UNCONFIRMED));
    refuse(
        control("activate", 0)
            .arg(head)
            .args([&prepared_files[0], &genesis_files[1]]),
        None,
    );
    assert_eq!(status(0, None), prepared);
    a.read(&[&steady], &[Code::Ok]).await;
    target.read(&[&fresh], &[Code::NotFound]).await;

    paused.resume();
    check(&status(1, Some(&prepared_files[1])), 1, "prepared", 1, head);
    assert_eq!(status(0, None), prepared);
    for i in [0, 1] {
        let files = if i == 0 {
            [&prepared_files[0], &prepared_files[1]]
        } else {
            [&active_files[0], &prepared_files[1]]
        };
        let active = capture(
            control("activate", i).arg(head).args(files),
            Some(&active_files[i]),
        );
        check(&active, i, "active", 1, head);
        assert_eq!(status(i, None), active);
    }
    for i in [0, 1] {
        let verified = capture(control("verify", i).arg(head).args(&active_files), None);
        assert_eq!(verified, status(i, None));
    }

    b.put(&[&fresh]).await;
    a.read(&[&fresh, &steady], &[Code::Ok; 2]).await;
    target
        .read(&[&fresh, &steady], &[Code::Ok, Code::NotFound])
        .await;
    Client::new(&survivor)
        .read(&[&fresh, &steady], &[Code::NotFound, Code::Ok])
        .await;
    assert_eq!(fs::read(map).unwrap(), layout_bytes);

    drop((a, b, target));
    [edge_a, edge_b]
        .into_iter()
        .chain(actions)
        .chain([candidate, survivor])
        .for_each(stop);
}
