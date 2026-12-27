//! One bound shard owns the eviction policy shared by both public edges.
use super::*;
use forge_service::store::{STORE_SEGMENT_FILE, Store};
use sha2::{Digest as _, Sha256};
use std::fs;

fn shard(map: &Path, port: u16, dir: &Path, limit: &str) -> Command {
    let mut cmd = command();
    cmd.arg("disposable-actions")
        .arg(map)
        .arg(port.to_string())
        .arg(dir)
        .args(["--turnover", limit, "4096"]);
    cmd
}

fn assert_placement(dir: &Path, layout: &[u8]) {
    let store = Store::open_existing(dir, 16 << 20, 1024, 4096).unwrap();
    let layout_id: [u8; 32] = Sha256::digest(layout).into();
    assert_eq!(store.placement_receipt().unwrap(), Some((1, layout_id)));
    let usage = store.inventory_summary().unwrap();
    assert_eq!(usage.actions, 2);
    assert_eq!((usage.objects, usage.committed_end), (0, 0));
}

async fn assert_visible(
    clients: &[Client; 2],
    keys: &[api::Digest; 3],
    results: &[api::ActionResult; 3],
    payload: &Blob,
) {
    for client in clients {
        assert_eq!(client.action(&keys[0]).await.unwrap(), results[0]);
        miss(client, &keys[1]).await;
        assert_eq!(client.action(&keys[2]).await.unwrap(), results[2]);
        client.read(&[payload], &[Code::Ok]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_action_shard_keeps_a_cross_edge_hit_through_turnover_and_restart() {
    timeout(Duration::from_secs(75), exercise())
        .await
        .expect("action turnover fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let [payload_dir, shard_dir, unused_dir] =
        ["owner", "action-first", "action-unused"].map(|name| root.store(name).unwrap());
    let pin = prepare(&payload_dir);
    let action_pins = [&shard_dir, &unused_dir].map(|dir| prepare(dir));
    let [cas, first, unused] = restart_ports::reserve().unwrap();
    let action_ports = [&first, &unused].map(|socket| socket.local_addr().unwrap().port());
    let cas_port = restart_ports::release(cas);
    let payload_owner = owner(&root, &payload_dir, cas_port);
    setup(
        command()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(format!("{cas_port}={pin}"))
            .arg(member_list(action_ports, &action_pins)),
    );
    let layout_bytes = fs::read(&layout).unwrap();
    let port = restart_ports::release(first);
    setup(
        command()
            .arg("disposable-bind")
            .arg(&layout)
            .arg(port.to_string())
            .arg(&shard_dir),
    );

    // All three keys are routed to the first of the two action slots.
    let keys = ["a", "b", "c"].map(|name| {
        digest(&on_slot(0, |nonce| {
            format!("turnover {name} {nonce}").into_bytes()
        }))
    });
    let payload = Blob::new(b"shared CAS output across all three action results");
    let results = ["a", "b", "c"].map(|name| {
        let mut result = action_result(&[&payload], None);
        result.output_files[0].path = format!("{name}.out");
        result
    });
    let start_shard = || {
        root.start(shard(&layout, port, &shard_dir, "2"), START)
            .expect("bound action shard with two action slots")
    };
    let service = start_shard();
    let edges = [(); 2].map(|()| edge(&root, &layout));
    let clients = edges.each_ref().map(Client::new);
    clients[0].put(&[&payload]).await;
    let segment = payload_dir.join(STORE_SEGMENT_FILE);
    let payload_before = fs::read(&segment).unwrap();
    assert!(!payload_before.is_empty());
    let action_segment = shard_dir.join(STORE_SEGMENT_FILE);
    let action_before = fs::read(&action_segment).unwrap();
    assert!(action_before.is_empty());

    for i in 0..2 {
        assert_eq!(
            clients[0].update(&keys[i], &results[i]).await.unwrap(),
            results[i]
        );
    }
    // Probe only A before admitting C. Fetching B here would change its
    // second-chance bit and invalidate the intended victim.
    assert_eq!(clients[1].action(&keys[0]).await.unwrap(), results[0]);
    assert_eq!(
        clients[0].update(&keys[2], &results[2]).await.unwrap(),
        results[2]
    );
    assert_visible(&clients, &keys, &results, &payload).await;
    drop(clients);
    for node in edges.into_iter().chain([service, payload_owner]) {
        stop(node);
    }
    assert_placement(&shard_dir, &layout_bytes);

    let rejected = process::output(&mut shard(&layout, port, &shard_dir, "1"), START, 4096)
        .expect("bounded refusal below existing action count");
    assert_eq!(rejected.status.code(), Some(1), "{rejected:?}");
    assert!(
        rejected.stdout.is_empty() && !rejected.stderr.is_empty(),
        "{rejected:?}"
    );
    assert_placement(&shard_dir, &layout_bytes);

    let payload_owner = owner(&root, &payload_dir, cas_port);
    let service = start_shard();
    let edges = [(); 2].map(|()| edge(&root, &layout));
    let clients = edges.each_ref().map(Client::new);
    assert_visible(&clients, &keys, &results, &payload).await;
    drop(clients);
    for node in edges.into_iter().chain([service, payload_owner]) {
        stop(node);
    }
    assert_eq!(fs::read(&layout).unwrap(), layout_bytes);
    assert_eq!(fs::read(&segment).unwrap(), payload_before);
    assert_eq!(fs::read(&action_segment).unwrap(), action_before);
}
