#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Process-level policy for the local router's opt-in inventory views.

#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)]
#[path = "../examples/growth-load/process.rs"]
mod process;
#[allow(dead_code)]
mod support;

use hyper::Method;
use std::{
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};

const START: Duration = Duration::from_secs(8);
const FLAG: &str = "FORGE_CLUSTER_DASHBOARD";
const INVENTORY: &str = "FORGE_INVENTORY_PORT";

fn service() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn stop(mut child: Service) {
    let exit = child.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn refused(root: &TestRoot, mut command: Command) {
    let mut child =
        process::Process::start(&mut command, root.path()).expect("start policy refusal probe");
    let status = tokio::time::timeout(START, async {
        loop {
            if let Some(status) = child.poll().unwrap() {
                break status;
            }
            tokio::time::sleep(process::POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("policy refusal timed out for {command:?}"));
    assert_eq!(status.code(), Some(1), "{command:?}: {status}");
    let error = child.report(status).unwrap_err().to_string();
    assert!(error.contains(FLAG), "{command:?}: {error}");
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn invalid_or_unsupported_dashboard_opt_in_fails_before_creating_state() {
    let root = TestRoot::new().unwrap();
    let absent = root.path().join("missing");
    let held: [_; 3] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let [a, b, c] = held
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().port());
    let triple = format!("{a},{b},{c}");
    let port = a.to_string();
    for value in ["2", "invalid"] {
        let mut cmd = service();
        cmd.arg("cluster")
            .arg(&absent)
            .arg("0")
            .arg(&triple)
            .env(INVENTORY, "0")
            .env(FLAG, value);
        refused(&root, cmd).await;
    }
    for role in ["cluster", "cluster-current"] {
        let mut cmd = service();
        cmd.arg(role).arg(&absent).arg("0").env(FLAG, "1");
        if role == "cluster" {
            cmd.arg(&triple);
        }
        refused(&root, cmd).await;
    }

    let absent = absent.to_str().unwrap();
    for args in [
        vec![absent, "0"],
        vec!["frontend", port.as_str(), "0"],
        vec!["quorum-router", absent, "0"],
        vec!["cluster-edge", absent, "0", port.as_str()],
        vec!["cluster-live-edge", absent, "0", port.as_str()],
    ] {
        let mut cmd = service();
        cmd.args(args).env(INVENTORY, "0").env(FLAG, "1");
        refused(&root, cmd).await;
    }
}

async fn get(address: SocketAddrV4, path: &str) -> http::Reply {
    http::request(address, Method::GET, path, &[]).await
}

async fn status(address: SocketAddrV4, path: &str, expected: u16) {
    let reply = get(address, path).await;
    assert_eq!(reply.status, expected, "{path}: {}", reply.body);
}

#[tokio::test]
async fn only_opted_in_local_routers_serve_dashboard_views() {
    let root = TestRoot::new().unwrap();
    let owners: [_; 3] = std::array::from_fn(|index| {
        let dir = root.store(&format!("owner-{index}")).unwrap();
        let mut cmd = root.owner(&dir, 0);
        cmd.env("FORGE_PREFILL_SOURCE", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(cmd, START).expect("start pinned owner")
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("actions").unwrap();

    for setting in [None, Some("0"), Some("1")] {
        let mut cmd = root.router(&actions, 0, &[ports]);
        cmd.env(INVENTORY, "0").env("TOKIO_WORKER_THREADS", "2");
        if let Some(value) = setting {
            cmd.env(FLAG, value);
        }
        let router = root.start(cmd, START).expect("start local cluster");
        let address = router.ready.inventory.expect("loopback inventory listener");
        http::scrape(address).await;
        if setting == Some("1") {
            let page = get(address, "/").await;
            assert_eq!(page.status, 200);
            assert!(
                page.headers["content-type"]
                    .to_str()
                    .unwrap()
                    .starts_with("text/html")
            );
            status(address, "/api/cluster", 200).await;
        } else {
            for path in [
                "/",
                "/api/cluster",
                "/hot",
                "/api/hot",
                "/actions",
                "/api/actions",
            ] {
                status(address, path, 404).await;
            }
        }
        stop(router);
    }

    let mut cmd = service();
    cmd.arg("cluster-current")
        .arg(&actions)
        .arg("0")
        .env(INVENTORY, "0")
        .env(FLAG, "1")
        .env("FORGE_FRONTEND_RAM_BYTES", "4096");
    let router = root.start(cmd, START).expect("reopen the local authority");
    let address = router.ready.inventory.unwrap();
    http::scrape(address).await;
    http::rejects(address, "/unknown").await;
    for path in ["/api/cluster?group=0", "/api/hot", "/api/actions"] {
        let reply = get(address, path).await;
        assert_eq!(reply.status, 200, "{path}: {}", reply.body);
        assert!(
            reply.headers["content-type"]
                .to_str()
                .unwrap()
                .starts_with("application/json")
        );
        serde_json::from_str::<serde_json::Value>(&reply.body).expect("dashboard JSON");
    }
    for path in ["/hot", "/actions"] {
        status(address, path, 200).await;
    }
    for path in [
        "/api/cluster?group=999",
        "/api/cluster?group=0&group=0",
        "/api/cluster?group=0&after=not-hex",
        "/api/cluster?after=not-hex",
        "/api/cluster?unexpected=1",
    ] {
        status(address, path, 400).await;
    }
    for (method, headers, expected) in [
        (Method::POST, &[][..], 405),
        (
            Method::GET,
            &[("origin", "http://untrusted.example")][..],
            403,
        ),
    ] {
        let reply = http::request(address, method, "/api/cluster", headers).await;
        assert_eq!(reply.status, expected, "unexpected dashboard response");
    }
    stop(router);
    for owner in owners {
        stop(owner);
    }
}
