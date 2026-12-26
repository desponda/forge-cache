//! Hold the controller while one owner is dead, then let it recover the triple.
use super::{Launch, PORT_FIXTURE, START, TestRoot, closed, connect, owner_id, ready, reserve};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::Errno,
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use serde_json::{Value, json};
use std::{fs, os::fd::OwnedFd, path::Path, process::Command, time::Duration};
use tokio::time::{MissedTickBehavior, interval, timeout};

use super::{
    process,
    wire_client::{self, Blob, Client},
};

const RECOVERY: Duration = Duration::from_secs(25);
const RESTARTING: usize = 3;

pub(super) struct PausedController(OwnedFd);

impl PausedController {
    pub(super) async fn pause(parent: Pid) -> Self {
        let controller = Self(pidfd_open(parent, PidfdFlags::empty()).unwrap());
        pidfd_send_signal(&controller.0, Signal::STOP).unwrap();
        wait_stopped(parent).await;
        controller
    }
}

impl Drop for PausedController {
    fn drop(&mut self) {
        // Resume before unwinding the surrounding service and process guards.
        if let Err(error) = pidfd_send_signal(&self.0, Signal::CONT) {
            eprintln!("could not resume fixture controller: {error}");
        }
    }
}

pub(super) fn children(parent: Pid, ports: [u16; 4]) -> [Option<Pid>; 4] {
    let parent = parent.as_raw_nonzero();
    let mut found = [None; 4];
    let roster = fs::read_to_string(format!("/proc/{parent}/task/{parent}/children"))
        .expect("read launcher child roster");
    for child in roster.split_ascii_whitespace() {
        let path = format!("/proc/{child}/cmdline");
        let args = match fs::read(&path) {
            Ok(args) => args,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("{path}: {error}"),
        };
        let mut args = args.split(|&byte| byte == 0).skip(1);
        if args.next() != Some(b"local-cluster-child".as_slice()) {
            continue; // A replacement may be between spawn and exec.
        }
        assert_eq!(args.next(), Some(parent.to_string().as_bytes()));
        let role = args.next().unwrap();
        if role == b"health" {
            continue;
        }
        args.next().expect("role store path");
        let port: u16 = std::str::from_utf8(args.next().unwrap())
            .unwrap()
            .parse()
            .unwrap();
        let slot = ports
            .iter()
            .position(|&expected| expected == port)
            .expect("unexpected role port");
        assert_eq!(
            role,
            if slot == 0 {
                b"router".as_slice()
            } else {
                b"owner".as_slice()
            }
        );
        let pid = Pid::from_raw(child.parse().unwrap()).unwrap();
        assert!(
            found[slot].replace(pid).is_none(),
            "two children on port {port}"
        );
    }
    found
}

pub(super) async fn replacement_pid(
    parent: Pid,
    ports: [u16; 4],
    before: [Pid; 4],
    failed: usize,
) -> Pid {
    timeout(RECOVERY, async {
        let mut probes = interval(Duration::from_millis(25));
        probes.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            probes.tick().await;
            let now = children(parent, ports);
            for (slot, pid) in now.into_iter().enumerate() {
                if slot != failed
                    && let Some(pid) = pid
                {
                    assert_eq!(pid, before[slot], "healthy role restarted");
                }
            }
            if let Some(pid) = now[failed]
                && pid != before[failed]
            {
                return pid;
            }
        }
    })
    .await
    .expect("failed owner did not respawn")
}

fn state(pid: Pid) -> u8 {
    let path = format!("/proc/{}/status", pid.as_raw_nonzero());
    let text = fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    text.lines()
        .find_map(|line| line.strip_prefix("State:"))
        .and_then(|state| state.trim().as_bytes().first())
        .copied()
        .expect("owner process state")
}

pub(super) async fn wait_stopped(pid: Pid) {
    timeout(START, async {
        let mut samples = interval(Duration::from_millis(20));
        samples.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            samples.tick().await;
            if state(pid) == b'T' {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{pid:?} did not stop"));
}

fn group_exited(pidfd: &OwnedFd) -> bool {
    let mut descriptors = [PollFd::new(pidfd, PollFlags::IN)];
    match poll(&mut descriptors, Some(&Timespec::default())) {
        Ok(_) => {
            let events = descriptors[0].revents();
            assert!(
                !events.intersects(PollFlags::ERR | PollFlags::NVAL),
                "polling the fixture pidfd failed: {events:?}"
            );
            events.intersects(PollFlags::IN | PollFlags::HUP)
        }
        Err(Errno::INTR) => false,
        Err(error) => panic!("polling the fixture pidfd failed: {error}"),
    }
}

pub(super) async fn wait_group_exit(pidfd: &OwnedFd) {
    // A process pidfd (opened without PIDFD_THREAD) becomes readable
    // after the last thread exits. The /proc leader can be a zombie
    // before the remaining threads release their sockets.
    timeout(START, async {
        let mut samples = interval(Duration::from_millis(20));
        samples.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            samples.tick().await;
            if group_exited(pidfd) {
                return;
            }
        }
    })
    .await
    .expect("fixture process thread group did not exit");
}

#[tokio::test]
async fn zombie_observation_cannot_replace_pidfd_exit() {
    let root = TestRoot::new().unwrap();
    // Separate children let us hold an observable zombie and a live task
    // independently, without orchestrating a race inside kernel teardown.
    let mut leader =
        process::Process::start(Command::new("/bin/sh").args(["-c", "exit 0"]), root.path())
            .unwrap();
    let leader_pid = Pid::from_raw(leader.pid().try_into().unwrap()).unwrap();
    let leader_fd = pidfd_open(leader_pid, PidfdFlags::empty()).unwrap();
    wait_group_exit(&leader_fd).await;
    assert_eq!(state(leader_pid), b'Z');

    let mut remaining = process::Process::start(
        Command::new("/bin/sh").args(["-c", "kill -STOP $$"]),
        root.path(),
    )
    .unwrap();
    let remaining_pid = Pid::from_raw(remaining.pid().try_into().unwrap()).unwrap();
    let remaining_fd = pidfd_open(remaining_pid, PidfdFlags::empty()).unwrap();
    wait_stopped(remaining_pid).await;
    assert!(!group_exited(&remaining_fd));
    assert_eq!(state(leader_pid), b'Z');

    pidfd_send_signal(&remaining_fd, Signal::KILL).unwrap();
    wait_group_exit(&remaining_fd).await;
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        remaining.poll().unwrap().unwrap().signal(),
        Some(Signal::KILL.as_raw())
    );
    assert!(group_exited(&remaining_fd));
    timeout(START, leader.wait()).await.unwrap().unwrap();
}

pub(super) fn expected_debt(entries: u64, size: usize) -> Value {
    json!({
        "version": 1, "generation": "1", "capacity": 65536,
        "entries": entries, "logical_bytes": size,
        "groups": [{"group": 0, "entries": entries, "logical_bytes": size}]
    })
}

pub(super) async fn debt(
    root: &TestRoot,
    actions: &Path,
    expected: Value,
    pending: Option<&Value>,
) {
    timeout(RECOVERY, async {
        let mut probes = interval(Duration::from_millis(1100));
        probes.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            probes.tick().await;
            let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
            command.env_clear().arg("repair-status").arg(actions);
            let mut child = process::Process::start(&mut command, root.path()).unwrap();
            let response = timeout(Duration::from_secs(4), child.wait())
                .await
                .expect("repair-status deadline");
            match response {
                Ok(stdout) => {
                    let observed: Value =
                        serde_json::from_str(&stdout).expect("repair status JSON");
                    if observed == expected {
                        return;
                    }
                    assert_eq!(Some(&observed), pending, "unexpected debt report");
                }
                Err(error) => {
                    let error = error.to_string();
                    assert!(
                        error.contains("repair status busy") || error.contains("action store busy"),
                        "{error}"
                    );
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("repair queue did not reach {expected}"));
}

#[tokio::test]
async fn two_ack_supervisor_restarts_only_failed_owner_and_drains_debt() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(85), exercise())
        .await
        .expect("owner restart fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("supervised-two-ack").unwrap();
    let actions = dir.join("actions");
    let (held, ports) = reserve();
    drop(held);
    let mut launch = Launch::new(&root, "supervised-two-ack");
    let mut command = launch.command(&dir, ports, false);
    command.env("FORGE_MIRROR_ACKS", "2");
    let service = ready(&root, command, ports);
    let parent = launch.group().unwrap();
    let before = children(parent, ports).map(|slot| slot.expect("all four roles at readiness"));
    let owner_before = before[RESTARTING];
    let owner_port = ports[RESTARTING];
    let saved_pin = owner_id(&connect(owner_port).await).await;
    let files = super::persistent_files(&dir);
    let client = Client::new(&service);
    let warm = Blob::new(b"verified across all owners before the failure");
    let new = Blob::new(b"acknowledged while one supervised owner is a zombie");
    client.put(&[&warm]).await;
    let warm_digest = wire_client::digest(&warm.data);
    for port in &ports[1..] {
        super::exact(&connect(*port).await, &warm_digest, &warm.data).await;
    }

    let controller = PausedController::pause(parent).await;
    let victim = pidfd_open(owner_before, PidfdFlags::empty()).unwrap();
    pidfd_send_signal(&victim, Signal::KILL).unwrap();
    // With its actual parent stopped, the dead owner remains observable as a
    // zombie and cannot be replaced under this gate. Wait for the whole
    // process to exit before probing the listener exactly once.
    wait_group_exit(&victim).await;
    closed(owner_port);

    client.read(&[&warm], &[tonic::Code::Ok]).await;
    assert_eq!(client.upload(&new).await.unwrap(), new.data.len() as i64);
    client.complete(&new).await;
    client.read(&[&warm, &new], &[tonic::Code::Ok; 2]).await;
    let new_digest = wire_client::digest(&new.data);
    for port in &ports[1..RESTARTING] {
        super::exact(&connect(*port).await, &new_digest, &new.data).await;
    }
    let pending = expected_debt(1, new.data.len());
    debt(&root, &actions, pending.clone(), None).await;
    assert_eq!(state(parent), b'T');
    assert_eq!(state(owner_before), b'Z');
    drop(controller);

    let replacement = replacement_pid(parent, ports, before, RESTARTING).await;
    let env = fs::read(format!("/proc/{}/environ", replacement.as_raw_nonzero())).unwrap();
    assert!(
        env.split(|&byte| byte == 0)
            .any(|entry| entry == b"FORGE_REQUIRE_EXISTING_STORE=1")
    );

    debt(&root, &actions, expected_debt(0, 0), Some(&pending)).await;
    assert_eq!(super::persistent_files(&dir), files);
    assert_eq!(owner_id(&connect(owner_port).await).await, saved_pin);
    for port in &ports[1..] {
        let owner = connect(*port).await;
        super::exact(&owner, &warm_digest, &warm.data).await;
        super::exact(&owner, &new_digest, &new.data).await;
    }
    client.read(&[&warm, &new], &[tonic::Code::Ok; 2]).await;
    assert_eq!(launch.group(), Some(parent));
    let after = children(parent, ports);
    assert_eq!(
        after,
        [
            Some(before[0]),
            Some(before[1]),
            Some(before[2]),
            Some(replacement)
        ]
    );

    drop(client);
    launch.stop(service).await;
    ports.into_iter().for_each(closed);
}
