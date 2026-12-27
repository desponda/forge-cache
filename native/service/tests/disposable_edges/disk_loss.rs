//! A different store at a failed member's port must not inherit its writes.
use super::*;
use api::{GetCapabilitiesRequest, capabilities_client::CapabilitiesClient};
use forge_service::store::Store;
use std::fs;
use tonic::{Request, Status, transport::Endpoint};

const LOST: usize = 0;
const HEALTHY: usize = 1;
const PIN_HEADER: &str = "x-forge-static-replica-v1";

async fn confirm_pin(service: &Service, expected: &str) {
    let endpoint = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC);
    let reply = CapabilitiesClient::new(endpoint.connect_lazy())
        .get_capabilities(Request::new(GetCapabilitiesRequest::default()))
        .await
        .expect("direct owner capabilities");
    let pins = reply.metadata().get_all(PIN_HEADER);
    let mut pins = pins.iter();
    assert_eq!(pins.next().unwrap().to_str().unwrap(), expected);
    assert!(pins.next().is_none());
}

fn sample(slot: usize, label: u8, size: usize) -> Vec<u8> {
    on_slot(slot as u16, |n| {
        let mut bytes = vec![label; size];
        bytes[..4].copy_from_slice(&n.to_le_bytes());
        bytes
    })
}

fn wrong_pin<T: std::fmt::Debug>(result: Result<T, Status>) {
    let status = result.expect_err("stale pin must refuse a same-port substitute");
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(status.message(), "wrong storage member", "{status:?}");
}

async fn cas_loss() {
    let Shards {
        root,
        layout,
        cas_ports,
        cas_pins,
        action_pins,
        cas: [lost, healthy],
        actions: authorities,
        ..
    } = start_shards();
    let original_layout = fs::read(&layout).unwrap();
    let substitute_dir = root.store("unrelated-cas").unwrap();
    let substitute_pin = prepare(&substitute_dir);
    assert!(!cas_pins.contains(&substitute_pin));
    assert!(!action_pins.contains(&substitute_pin));

    let lost_blob = Blob::new(&sample(LOST, 1, 4096));
    let healthy_blob = Blob::new(&sample(HEALTHY, 2, 4096));
    let lost_key = digest(&sample(0, 3, 32));
    let healthy_key = digest(&sample(1, 4, 32));
    let lost_action = action_result(&[&lost_blob], None);
    let healthy_action = action_result(&[&healthy_blob], None);
    let seed = edge(&root, &layout);
    let writer = Client::new(&seed);
    writer.put(&[&lost_blob, &healthy_blob]).await;
    assert_eq!(
        writer.update(&lost_key, &lost_action).await.unwrap(),
        lost_action
    );
    assert_eq!(
        writer.update(&healthy_key, &healthy_action).await.unwrap(),
        healthy_action
    );
    assert_eq!(writer.action(&lost_key).await.unwrap(), lost_action);
    Client::new(&lost)
        .read(&[&lost_blob, &healthy_blob], &[Code::Ok, Code::NotFound])
        .await;
    Client::new(&healthy)
        .read(&[&lost_blob, &healthy_blob], &[Code::NotFound, Code::Ok])
        .await;
    drop(writer);
    stop(seed);

    // Both edges load the original layout while both owners are live.
    // Keep their transports to the lost slot unused until the substitute is
    // ready so the pin check never depends on reconnect timing.
    let edges = [edge(&root, &layout), edge(&root, &layout)];
    let clients = edges.each_ref().map(Client::new);
    for client in &clients {
        assert_eq!(client.action(&healthy_key).await.unwrap(), healthy_action);
        client.read(&[&healthy_blob], &[Code::Ok]).await;
    }

    lose(lost).await;
    // The original data directory remains in place. Only the independent
    // prepared store is opened on the old port.
    let substitute = owner(&root, &substitute_dir, cas_ports[LOST]);
    confirm_pin(&substitute, &substitute_pin).await;
    Client::new(&substitute)
        .missing(&[&lost_blob], &[&lost_blob])
        .await;

    let denied_batch = [5, 6].map(|label| Blob::new(&sample(LOST, label, 4096)));
    let denied_stream = [7, 8].map(|label| Blob::new(&sample(LOST, label, 4096)));
    let healthy_writes = [9, 10].map(|label| Blob::new(&sample(HEALTHY, label, 4096)));
    for (i, client) in clients.iter().enumerate() {
        client
            .read(&[&lost_blob, &healthy_blob], &[Code::Unavailable, Code::Ok])
            .await;
        client.stream(&lost_blob, 0, 0, Code::Unavailable).await;
        wrong_pin(client.find(&[&lost_blob]).await);
        wrong_pin(client.query(&lost_blob).await);
        wrong_pin(client.action(&lost_key).await);
        client
            .write(
                &[&denied_batch[i], &healthy_writes[i]],
                &[Code::Unavailable, Code::Ok],
            )
            .await
            .expect("one failed item must not prevent healthy publication");
        wrong_pin(client.upload(&denied_stream[i]).await);
        assert_eq!(client.action(&healthy_key).await.unwrap(), healthy_action);
        client.stream(&healthy_blob, 0, 0, Code::Ok).await;
    }
    for client in &clients {
        client
            .read(&healthy_writes.each_ref(), &[Code::Ok; 2])
            .await;
    }

    let absent = [
        &lost_blob,
        &denied_batch[0],
        &denied_batch[1],
        &denied_stream[0],
        &denied_stream[1],
    ];
    let direct = Client::new(&substitute);
    direct.missing(&absent, &absent).await;
    direct.read(&absent, &[Code::NotFound; 5]).await;
    for blob in &denied_stream {
        assert_eq!(direct.query(blob).await.unwrap_err().code(), Code::NotFound);
    }
    let direct_healthy = Client::new(&healthy);
    direct_healthy
        .read(&healthy_writes.each_ref(), &[Code::Ok; 2])
        .await;
    direct_healthy.missing(&absent, &absent).await;
    assert_eq!(fs::read(&layout).unwrap(), original_layout);

    drop((direct, direct_healthy, clients));
    for service in edges
        .into_iter()
        .chain(authorities)
        .chain([substitute, healthy])
    {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_edges_refuse_same_port_cas_disk_substitution() {
    timeout(Duration::from_secs(120), cas_loss())
        .await
        .expect("bounded CAS disk loss fixture");
}

fn bind(layout: &Path, port: u16, dir: &Path) {
    setup(
        command()
            .arg("disposable-bind")
            .arg(layout)
            .arg(port.to_string())
            .arg(dir),
    );
}

fn for_slot(slot: u16, title: &str) -> Vec<u8> {
    on_slot(slot, |n| format!("{title} {n}").into_bytes())
}

async fn exact_action(client: &Client, key: &api::Digest, expected: &api::ActionResult) {
    let actual = client.action(key).await.expect("verified action hit");
    assert_eq!(actual.encode_to_vec(), expected.encode_to_vec());
}

fn empty_replacement(dir: &Path) -> ([u8; 32], (u64, [u8; 32])) {
    let store = Store::open_existing(dir, 16 << 20, 1024, 4096).expect("strict empty action store");
    let usage = store.inventory_summary().unwrap();
    assert_eq!(
        (
            usage.actions,
            usage.action_bytes,
            usage.objects,
            usage.committed_end
        ),
        (0, 0, 0, 0),
        "replacement accepted a write or acquired CAS data"
    );
    (
        store.member_id().unwrap().expect("prepared pin"),
        store
            .placement_receipt()
            .unwrap()
            .expect("replacement layout binding"),
    )
}

async fn action_loss() {
    let Shards {
        root,
        layout,
        cas_ports,
        cas_pins,
        action_dirs,
        action_pins,
        action_ports,
        cas: [cas_a, cas_b],
        actions: [lost, survivor],
        ..
    } = start_shards();
    let original_layout = fs::read(&layout).unwrap();
    let cas_members = member_list(cas_ports, &cas_pins);
    let payloads = [
        Blob::new(&for_slot(0, "surviving action output")),
        Blob::new(&for_slot(1, "lost action output, retained in CAS")),
    ];
    let lost_key = digest(&for_slot(0, "lost action"));
    let live_key = digest(&for_slot(1, "live action"));
    let new_lost_key = digest(&for_slot(0, "new action for the fenced slot"));
    let new_live_key = digest(&for_slot(1, "new action for the healthy slot"));
    let lost_result = action_result(&[&payloads[1]], None);
    let live_result = action_result(&[&payloads[0]], None);

    // Seed through the normal public API, then leave both trial edges'
    // channels to the lost slot unused until the substitute is listening.
    let seed = edge(&root, &layout);
    let client = Client::new(&seed);
    client.put(&[&payloads[0], &payloads[1]]).await;
    assert_eq!(
        client.update(&lost_key, &lost_result).await.unwrap(),
        lost_result
    );
    assert_eq!(
        client.update(&live_key, &live_result).await.unwrap(),
        live_result
    );
    exact_action(&client, &lost_key, &lost_result).await;
    exact_action(&client, &live_key, &live_result).await;
    drop(client);
    stop(seed);

    let [left, right] = [edge(&root, &layout), edge(&root, &layout)];
    let clients = [Client::new(&left), Client::new(&right)];
    for client in &clients {
        exact_action(client, &live_key, &live_result).await;
    }
    Client::new(&cas_a)
        .stream(&payloads[0], 0, 0, Code::Ok)
        .await;
    Client::new(&cas_b)
        .stream(&payloads[1], 0, 0, Code::Ok)
        .await;

    lose(lost).await;
    // Retain the crashed files intact and provision an independently
    // bound empty index at the former path and address.
    let retired = root.path().join("retired-action-volume");
    fs::rename(&action_dirs[0], &retired).expect("isolate original action volume");
    let replacement = root.store("ac-a").unwrap();
    let replacement_pin = prepare(&replacement);
    assert!(!action_pins.contains(&replacement_pin));
    let replacement_layout = root.path().join("replacement.layout");
    setup(
        command()
            .arg("disposable-layout")
            .arg(&replacement_layout)
            .arg(&cas_members)
            .arg(member_list(
                action_ports,
                &[replacement_pin, action_pins[1].clone()],
            )),
    );
    bind(&replacement_layout, action_ports[0], &replacement);
    let before = empty_replacement(&replacement);
    let substitute = authority(&root, &replacement_layout, action_ports[0], &replacement);

    for client in &clients {
        wrong_pin(client.action(&lost_key).await);
        wrong_pin(client.update(&lost_key, &live_result).await);
        wrong_pin(client.update(&new_lost_key, &lost_result).await);
        exact_action(client, &live_key, &live_result).await;
        client
            .read(&[&payloads[0], &payloads[1]], &[Code::Ok; 2])
            .await;
        client.stream(&payloads[0], 0, 0, Code::Ok).await;
    }
    let new_result = action_result(&[&payloads[1]], None);
    assert_eq!(
        clients[0].update(&new_live_key, &new_result).await.unwrap(),
        new_result
    );
    exact_action(&clients[1], &new_live_key, &new_result).await;

    stop(substitute);
    assert_eq!(empty_replacement(&replacement), before);
    assert_eq!(fs::read(&layout).unwrap(), original_layout);
    assert!(retired.join("index.v1.redb").is_file());
    drop(clients);
    for service in [left, right, survivor, cas_a, cas_b] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_pin_after_action_disk_loss_fences_only_that_slot() {
    timeout(Duration::from_secs(120), action_loss())
        .await
        .expect("action disk loss fixture deadline");
}
