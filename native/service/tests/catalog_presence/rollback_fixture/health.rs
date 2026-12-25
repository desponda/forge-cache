//! Run quorum-health against the rollback fixture's metadata ledger and owners.

use super::*;
use serde_json::json;

const REPORT_LIMIT: u64 = 4096;

fn expect_health(fixture: &Fixture, pins: &[[u8; 32]], statuses: [&str; 3], repairs: u64) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", fixture.acks.to_string())
        .arg("quorum-health")
        .arg(&fixture.config);
    let (reader, writer) = io::pipe().unwrap();
    let report = fixture.root.start_report(command, writer).unwrap();
    let exit = report.wait(START).expect("quorum-health finished");

    let ports = fixture.groups[0];
    let responding = statuses.iter().filter(|&&status| status == "ok").count();
    if responding == 3 {
        assert_eq!(exit.status.code(), Some(0), "{exit:?}");
    } else {
        assert!(exit.status.code().is_some_and(|code| code != 0), "{exit:?}");
    }
    let mut stdout = String::new();
    reader
        .take(REPORT_LIMIT + 1)
        .read_to_string(&mut stdout)
        .unwrap();
    assert!(stdout.len() as u64 <= REPORT_LIMIT);
    for &pin in pins {
        let hex = format!("{:x}", sha2::digest::Output::<Sha256>::from(pin));
        assert!(
            !stdout.contains(&hex),
            "health report leaked an owner identity"
        );
    }
    let actual: Value = serde_json::from_str(&stdout).unwrap_or_else(|error| {
        panic!("expected one JSON health report: {error}; {stdout:?}; {exit:?}")
    });
    let owners: [Value; 3] = std::array::from_fn(|slot| {
        let elapsed_ms = actual["groups"][0]["owners"][slot]["elapsed_ms"]
            .as_u64()
            .expect("nonnegative integer owner probe duration");
        json!({ "port": ports[slot], "status": statuses[slot], "elapsed_ms": elapsed_ms })
    });
    // The fixture bootstraps CONFIG at revision 1, then publishes the seed
    // blob and action in later transactions. Those writes never change CONFIG.
    assert_eq!(
        actual,
        json!({
            "schema": "forge-quorum-health-v1",
            "state": "active",
            "revision": 1,
            "generation": 1,
            "acks": fixture.acks,
            "repairs": repairs,
            "groups": [{
                "group": 0,
                "ports": ports,
                "weight": 1,
                "buckets": 65_536,
                "owners": owners,
                "responding_members": responding,
                "status": if responding == 3 { "full" } else { "one_unavailable" },
            }],
            "destination": null,
        }),
    );
}

fn reserve_offline_port(port: u16) -> tokio::net::TcpSocket {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    // Match the owner's SO_REUSEADDR while binding across TIME_WAIT, then
    // exclude other reuse-enabled listeners for the duration of the outage.
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket.set_reuseaddr(false).unwrap();
    socket
}

#[tokio::test]
async fn offline_port_survives_owner_active_close_and_excludes_listeners() {
    use tokio::{io::AsyncReadExt, net::TcpStream};
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    drop(listener);
    drop(server);
    // The owner sends the first FIN, leaving its local endpoint in TIME_WAIT.
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    drop(client);

    let reserved = reserve_offline_port(addr.port());
    assert_eq!(
        TcpListener::bind(addr).await.unwrap_err().kind(),
        io::ErrorKind::AddrInUse
    );
    assert_eq!(
        TcpStream::connect(addr).await.unwrap_err().kind(),
        io::ErrorKind::ConnectionRefused
    );
    drop(reserved);
    let _restarted = TcpListener::bind(addr).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_health_reports_config_revision_and_ordered_pin_failures() {
    let mut fixture = Fixture::start().await;
    let pins = {
        let first = fixture.owners[0].as_ref().unwrap();
        let second = fixture.owners[1].as_ref().unwrap();
        let third = fixture.owners[2].as_ref().unwrap();
        let (a, b, c) = tokio::join!(pin(first), pin(second), pin(third));
        [a, b, c]
    };
    expect_health(&fixture, &pins, ["ok"; 3], 0);

    let slot = 1;
    let port = fixture.groups[0][slot];
    stop(&mut fixture.owners[slot].take().unwrap());
    let socket = reserve_offline_port(port);
    write_blob(fixture.routers[0].ready.address, MOVING)
        .await
        .expect("publish with one active owner offline");
    expect_health(&fixture, &pins, ["ok", "transport_error", "ok"], 1);
    drop(socket);

    let dir = fixture.root.store("health-wrong-owner").unwrap();
    let wrong = fixture
        .root
        .start(fixture.root.owner(&dir, port), START)
        .unwrap();
    let wrong_pin = pin(&wrong).await;
    assert_ne!(wrong_pin, pins[slot]);
    fixture.owners[slot] = Some(wrong);
    expect_health(
        &fixture,
        &[pins[0], pins[1], pins[2], wrong_pin],
        ["ok", "identity_mismatch", "ok"],
        1,
    );

    fixture.shutdown().await;
}
