use super::{Launch, PORT_FIXTURE, START, STOP, TestRoot, address, closed, ready, request};
use crate::wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};
use rustix::{
    fs::{CWD, OFlags, RenameFlags, fcntl_getfl, fcntl_setfl, renameat_with},
    io::{Errno, write},
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use std::{
    fs,
    io::{self, Read},
    os::fd::OwnedFd,
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tonic::transport::Endpoint;

fn pin(pid: Pid) -> OwnedFd {
    pidfd_open(pid, PidfdFlags::empty()).expect("pin local-cluster fixture PID")
}

struct Role {
    fd: OwnedFd,
    owner: bool,
}

fn roles(parent: Pid) -> Vec<Role> {
    // The root future launches children on the launcher thread, and the
    // fresh fixture has no transient strict-health process.
    let id = parent.as_raw_nonzero();
    let children = fs::read_to_string(format!("/proc/{id}/task/{id}/children")).unwrap();
    assert_eq!(children.split_ascii_whitespace().count(), 4, "{children}");
    children
        .split_ascii_whitespace()
        .map(|child| {
            let fd = pin(Pid::from_raw(child.parse().unwrap()).unwrap());
            let args = fs::read(format!("/proc/{child}/cmdline")).unwrap();
            let mut args = args.split(|&byte| byte == 0).skip(1);
            assert_eq!(args.next(), Some(b"local-cluster-child".as_slice()));
            assert_eq!(args.next(), Some(id.to_string().as_bytes()));
            let role = args.next().unwrap();
            assert!(matches!(role, b"owner" | b"router"));
            Role {
                fd,
                owner: role == b"owner",
            }
        })
        .collect()
}

fn all_reaped(roles: &[Role]) {
    for role in roles {
        // A pidfd identifies the spawned process even after PID reuse.
        assert_eq!(
            pidfd_send_signal(&role.fd, Signal::CONT),
            Err(Errno::SRCH),
            "local-cluster left a role process behind"
        );
    }
}

#[tokio::test]
async fn an_unexpected_owner_exit_stops_and_reaps_the_other_roles() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner-exit").unwrap();
    let (listeners, ports) = super::reserve();
    drop(listeners);
    let mut launch = Launch::new(&root, "owner-exit");
    let mut service = ready(&root, launch.command(&dir, ports, false), ports);
    let children = roles(launch.group().unwrap());
    let owner = children.iter().find(|role| role.owner).unwrap();
    pidfd_send_signal(&owner.fd, Signal::KILL).unwrap();
    let exit = service
        .wait(STOP)
        .expect("launcher exited after losing an owner");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stderr.contains("owner") && exit.stderr.contains("exited unexpectedly"),
        "{exit:?}"
    );
    launch.assert_reaped();
    all_reaped(&children);
    ports.into_iter().for_each(closed);
}

#[tokio::test]
async fn replacing_the_root_after_readiness_stops_and_reaps_every_role() {
    let _ports = PORT_FIXTURE.lock().await;
    for acks in ["3", "2"] {
        let root = TestRoot::new().unwrap();
        let dir = root.store("original").unwrap().canonicalize().unwrap();
        let displaced = root.store("substitute").unwrap();
        let (listeners, ports) = super::reserve();
        drop(listeners);
        let mut launch = Launch::new(&root, "root-loss");
        let mut command = launch.command(&dir, ports, false);
        command.env("FORGE_MIRROR_ACKS", acks);
        let mut service = ready(&root, command, ports);
        let children = roles(launch.group().unwrap());
        let original = super::persistent_files(&dir);

        // Exchange the names after public readiness. There is no missing
        // pathname interval, and no child receives a signal from the test.
        renameat_with(CWD, &dir, CWD, &displaced, RenameFlags::EXCHANGE).unwrap();
        let exit = service.wait(STOP).unwrap_or_else(|error| {
            panic!("{acks}-ack launcher did not exit after root loss: {error}")
        });
        assert_eq!(exit.status.code(), Some(1), "{acks}-ack: {exit:?}");
        assert!(
            exit.stderr
                .contains(&format!("local-cluster root changed: {}", dir.display())),
            "{acks}-ack: {exit:?}"
        );
        launch.assert_reaped();
        all_reaped(&children);
        ports.into_iter().for_each(closed);
        assert!(fs::read_dir(&dir).unwrap().next().is_none());
        assert_eq!(super::persistent_files(&displaced), original);
    }
}

fn full_pipe() -> (io::PipeReader, io::PipeWriter, usize) {
    let (read, write_end) = io::pipe().unwrap();
    let flags = fcntl_getfl(&write_end).unwrap();
    fcntl_setfl(&write_end, flags | OFlags::NONBLOCK).unwrap();
    // Single-byte writes at the tail ensure that no readiness line could
    // fit even if the pipe's capacity is not divisible by the block size.
    let block = [b'x'; 4096];
    let mut filled = 0;
    for bytes in [&block[..], &block[..1]] {
        loop {
            match write(&write_end, bytes) {
                Ok(count) => {
                    filled += count;
                    assert!(count != 0 && filled <= 1 << 20);
                }
                Err(Errno::AGAIN) => break,
                Err(error) => panic!("fill readiness pipe: {error}"),
            }
        }
    }
    assert!(filled > 0);
    fcntl_setfl(&write_end, flags).unwrap();
    (read, write_end, filled)
}

async fn actual_router(port: u16) {
    let endpoint = Endpoint::from_shared(format!("http://{}", address(port)))
        .unwrap()
        .connect_timeout(Duration::from_millis(250));
    timeout(START, async {
        loop {
            let probe = async {
                let mut client = CapabilitiesClient::new(endpoint.connect().await?);
                client
                    .get_capabilities(request(GetCapabilitiesRequest::default()))
                    .await?;
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            if matches!(timeout(Duration::from_millis(300), probe).await, Ok(Ok(()))) {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("router completed a real RPC before the announcement deadline");
}

#[tokio::test]
async fn sigterm_before_public_readiness_reaps_every_role_with_a_full_stdout_pipe() {
    abort_blocked_startup(Signal::TERM, false).await;
}

#[tokio::test]
async fn an_owner_killed_before_public_readiness_fails_startup_and_reaps_every_role() {
    abort_blocked_startup(Signal::KILL, false).await;
}

#[tokio::test]
async fn a_failed_startup_exits_even_with_a_blocked_diagnostic_pipe() {
    abort_blocked_startup(Signal::KILL, true).await;
}

async fn abort_blocked_startup(signal: Signal, block_stderr: bool) {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("blocked-readiness").unwrap();
    let (listeners, ports) = super::reserve();
    drop(listeners);
    let mut launch = Launch::new(&root, "blocked-readiness");
    let (reader, writer, filled) = full_pipe();
    let mut command = launch.command(&dir, ports, false);
    if block_stderr {
        command.env("LOCAL_CLUSTER_TEST_BLOCK_STDERR", "1");
    }
    let report = root.start_report(command, writer).unwrap();

    // The real RPC distinguishes the router from the launcher prebind
    // socket. Nobody has read the pipe, so public readiness is still gated.
    actual_router(ports[0]).await;
    let parent = launch.group().unwrap();
    let children = roles(parent);
    let target = if signal == Signal::TERM {
        pin(parent)
    } else {
        children
            .iter()
            .find(|role| role.owner)
            .unwrap()
            .fd
            .try_clone()
            .unwrap()
    };
    pidfd_send_signal(target, signal).unwrap();
    // The readiness probe ran a real HTTP/2 client. Let its connection
    // task finish while the supervisor drains the router.
    let exit = tokio::task::spawn_blocking(move || report.wait(STOP))
        .await
        .expect("join the launcher shutdown wait")
        .expect("launcher exited without waiting for a stdout reader");
    if signal == Signal::TERM {
        assert!(exit.status.success(), "{exit:?}");
    } else {
        assert_eq!(exit.status.code(), Some(1), "{exit:?}");
        if !block_stderr {
            assert!(
                exit.stderr.contains("owner") && exit.stderr.contains("exited unexpectedly"),
                "{exit:?}"
            );
        }
    }
    launch.assert_reaped();
    all_reaped(&children);
    ports.into_iter().for_each(closed);

    let mut captured = Vec::new();
    reader
        .take((filled + 1) as u64)
        .read_to_end(&mut captured)
        .unwrap();
    assert_eq!(
        captured,
        vec![b'x'; filled],
        "launcher emitted readiness after interrupted startup"
    );
}
