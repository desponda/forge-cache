//! Real CAS owners and two live edges cut over without rebinding.
use super::*;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tonic::transport::Endpoint;

#[allow(dead_code)]
#[path = "../../examples/prefill-load/oracle.rs"]
mod placement_oracle;

use placement_oracle::Placement;
use wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};

const BUCKETS: usize = 65_536;
const PIN: &str = "x-forge-static-replica-v1";

fn live(verb: &str, map: &Path, state: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(verb).arg(map).arg(state);
    cmd
}

fn receipt(cmd: &mut Command) -> Value {
    let output = setup(cmd);
    assert_eq!(output.lines().count(), 1, "{output:?}");
    serde_json::from_str(&output).expect("one live placement report")
}

fn start_edge(root: &TestRoot, map: &Path, state: &Path, port: u16) -> Service {
    let mut cmd = live("disposable-live-edge", map, state);
    cmd.arg(port.to_string());
    let edge = root.start(cmd, START).expect("start live edge");
    assert_eq!(edge.ready.address.port(), port);
    edge
}

async fn assert_pin(owner: &Service, pin: &str) {
    let channel = Endpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy();
    let reply = CapabilitiesClient::new(channel)
        .get_capabilities(GetCapabilitiesRequest::default())
        .await
        .unwrap();
    assert_eq!(
        reply
            .metadata()
            .get_all(PIN)
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect::<Vec<_>>(),
        [pin]
    );
}

fn witness(label: &str, matches: impl Fn(&[u8; 32]) -> bool) -> Blob {
    for nonce in 0..256 {
        let data = format!("disposable live growth {label} {nonce}").into_bytes();
        if matches(&Sha256::digest(&data).into()) {
            return Blob::new(&data);
        }
    }
    panic!("fixture did not find {label}");
}

async fn await_dual_reads(edge: &Client, only_on_candidate: &Blob) {
    timeout(RPC, async {
        loop {
            let missing = edge.find(&[only_on_candidate]).await.unwrap();
            if missing.is_empty() {
                break;
            }
            assert_eq!(missing, [digest(&only_on_candidate.data)]);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("live edge did not install the prepared read view");
    edge.read(&[only_on_candidate], &[Code::Ok]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_edges_keep_old_bytes_and_cut_writes_over_together() {
    timeout(Duration::from_secs(90), exercise_growth())
        .await
        .expect("disposable live growth fixture deadline");
}

async fn exercise_growth() {
    let base = Placement::initial(1).unwrap();
    let middle = base.append(1).unwrap();
    let target = middle.append(1).unwrap();
    let moved = (0..BUCKETS)
        .filter(|&bucket| {
            let mut key = [0; 32];
            key[..2].copy_from_slice(&(bucket as u16).to_le_bytes());
            base.route(&key) != target.route(&key)
        })
        .count();
    let old = witness("old output", |key| target.route(key) == 2);
    let staged = witness("write during prepare", |key| target.route(key) == 1);
    let candidate_only = witness("prepared read on final owner", |key| {
        middle.route(key) == 1 && target.route(key) == 2
    });
    let intermediate_only = witness("never read intermediate owner", |key| {
        middle.route(key) == 1 && target.route(key) == 2
    });
    let final_a = witness("active left write", |key| target.route(key) == 1);
    let final_b = witness("active right write", |key| target.route(key) == 2);
    let stable = witness("active stable write", |key| target.route(key) == 0);

    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let state = root.path().join("live-state");
    let cas_dirs = ["base", "candidate-a", "candidate-b"].map(|name| root.store(name).unwrap());
    let action_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let cas_pins = cas_dirs.each_ref().map(|dir| prepare(dir));
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let [
        base_sock,
        first_sock,
        second_sock,
        ac_a,
        ac_b,
        edge_a,
        edge_b,
    ] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let action_ports = [&ac_a, &ac_b].map(port);
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{}={}", port(&base_sock), cas_pins[0]))
            .arg(member_list(action_ports, &action_pins)),
    );
    for (port, dir) in action_ports.into_iter().zip(&action_dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let action_services = [ac_a, ac_b]
        .into_iter()
        .zip(&action_dirs)
        .map(|(socket, dir)| authority(&root, &map, restart_ports::release(socket), dir))
        .collect::<Vec<_>>();
    let cas_services = [base_sock, first_sock, second_sock]
        .into_iter()
        .zip(&cas_dirs)
        .map(|(socket, dir)| owner(&root, dir, restart_ports::release(socket)))
        .collect::<Vec<_>>();
    for (service, pin) in cas_services.iter().zip(&cas_pins) {
        assert_pin(service, pin).await;
    }
    let added = format!(
        "{}={},{}={}",
        cas_services[1].ready.address.port(),
        cas_pins[1],
        cas_services[2].ready.address.port(),
        cas_pins[2],
    );
    let map_bytes = std::fs::read(&map).unwrap();
    let base_sha = format!("{:x}", Sha256::digest(&map_bytes));
    setup(&mut live("disposable-live-init", &map, &state));
    let report = |phase: &str, stage: Option<&str>| {
        json!({
            "phase": phase,
            "base_sha256": base_sha,
            "stage_sha256": stage,
            "original_owners": 1,
            "target_owners": if stage.is_some() { 3 } else { 1 },
            "moved_buckets": if stage.is_some() { moved } else { 0 },
            "total_buckets": BUCKETS,
        })
    };
    assert_eq!(
        receipt(&mut live("disposable-live-status", &map, &state)),
        report("base", None)
    );

    let edge_ports = [&edge_a, &edge_b].map(port);
    let [left, right] = [edge_a, edge_b]
        .map(|socket| start_edge(&root, &map, &state, restart_ports::release(socket)));
    let a = Client::new(&left);
    let b = Client::new(&right);
    let [origin, first, second]: [Client; 3] =
        std::array::from_fn(|i| Client::new(&cas_services[i]));
    let action_key = digest(b"live growth old action");
    let action = action_result(&[&old], None);
    a.put(&[&old]).await;
    assert_eq!(a.update(&action_key, &action).await.unwrap(), action);
    assert_eq!(b.action(&action_key).await.unwrap(), action);
    origin.read(&[&old], &[Code::Ok]).await;
    for candidate in [&first, &second] {
        candidate.read(&[&old], &[Code::NotFound]).await;
    }

    let prepared = receipt(live("disposable-live-prepare", &map, &state).arg(added));
    let stage_sha = prepared["stage_sha256"].as_str().unwrap();
    assert_eq!(stage_sha.len(), 64);
    assert!(
        stage_sha
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert_ne!(stage_sha, base_sha);
    assert_eq!(prepared, report("prepared", Some(stage_sha)));
    assert_eq!(
        receipt(&mut live("disposable-live-status", &map, &state)),
        prepared
    );

    first.put(&[&intermediate_only]).await;
    second.put(&[&candidate_only]).await;
    tokio::join!(
        await_dual_reads(&a, &candidate_only),
        await_dual_reads(&b, &candidate_only)
    );
    for client in [&a, &b] {
        client
            .read(&[&old, &intermediate_only], &[Code::Ok, Code::NotFound])
            .await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
    }
    b.put(&[&staged]).await;
    origin
        .read(
            &[&old, &staged, &candidate_only],
            &[Code::Ok, Code::Ok, Code::NotFound],
        )
        .await;
    first
        .read(
            &[&old, &staged, &intermediate_only],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;
    second
        .read(
            &[&old, &staged, &candidate_only],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;

    let active = receipt(live("disposable-live-activate", &map, &state).arg(stage_sha));
    assert_eq!(active, report("active", Some(stage_sha)));
    assert_eq!(
        receipt(&mut live("disposable-live-status", &map, &state)),
        active
    );
    a.put(&[&final_a, &stable]).await;
    b.put(&[&final_b]).await;
    origin
        .read(
            &[&old, &staged, &stable, &final_a, &final_b],
            &[Code::Ok, Code::Ok, Code::Ok, Code::NotFound, Code::NotFound],
        )
        .await;
    first
        .read(
            &[&old, &staged, &final_a, &final_b],
            &[Code::NotFound, Code::NotFound, Code::Ok, Code::NotFound],
        )
        .await;
    second
        .read(
            &[&old, &staged, &final_a, &final_b],
            &[Code::NotFound, Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;
    let final_reads = [&old, &staged, &candidate_only, &final_a, &final_b, &stable];
    for client in [&a, &b] {
        client.read(&final_reads, &[Code::Ok; 6]).await;
        client.read(&[&intermediate_only], &[Code::NotFound]).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
    }

    drop((a, b));
    stop(left);
    stop(right);
    let [left, right] = edge_ports.map(|port| start_edge(&root, &map, &state, port));
    for edge in [&left, &right] {
        let client = Client::new(edge);
        client.read(&final_reads, &[Code::Ok; 6]).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
    }
    assert_eq!(std::fs::read(&map).unwrap(), map_bytes);
    assert_eq!(
        receipt(&mut live("disposable-live-status", &map, &state)),
        active
    );
    for service in [left, right]
        .into_iter()
        .chain(action_services)
        .chain(cas_services)
    {
        stop(service);
    }
}
