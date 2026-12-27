//! Live control-plane and byte-placement evidence at the maximum roster width.
use super::*;
use placement_oracle::Placement;
use sha2::{Digest as _, Sha256};

fn witness(label: usize, placement: impl Fn(&[u8; 32]) -> bool) -> Blob {
    for nonce in 0..4096 {
        let payload = format!("rolling cap {label} {nonce}");
        if placement(&Sha256::digest(payload.as_bytes()).into()) {
            return Blob::new(payload.as_bytes());
        }
    }
    panic!("no placement witness for cohort {label}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "full live eight-owner and strict restart rehearsal"]
async fn rolling_fleet_reaches_eight_and_reopens_every_cohort() {
    timeout(Duration::from_secs(180), exercise())
        .await
        .expect("full rolling fleet deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let [cas @ .., action_a, action_b, edge_a, edge_b] = restart_ports::reserve::<13>().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let edge_ports = [&edge_a, &edge_b].map(port);
    let directories = (0..9)
        .map(|i| root.store(&format!("cas-{i}")).unwrap())
        .collect::<Vec<_>>();
    let roster = cas
        .iter()
        .zip(&directories)
        .map(|(listener, dir)| format!("{}={}", port(listener), prepare(dir)))
        .collect::<Vec<_>>();
    let a = prepare(&root.store("ac-a").unwrap());
    let b = prepare(&root.store("ac-b").unwrap());
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(&roster[0])
            .arg(member_list([port(&action_a), port(&action_b)], &[a, b])),
    );
    let original_map = fs::read(&map).unwrap();
    let fleet = Fleet::enroll(&map, ["a", "b"].map(|name| root.path().join(name)));
    let start = |i: usize| {
        root.start(fleet.edge_command(i, edge_ports[i]), START)
            .unwrap()
    };
    let mut cas = cas.into_iter();
    let mut owners = vec![owner(
        &root,
        &directories[0],
        restart_ports::release(cas.next().unwrap()),
    )];
    assert_eq!([edge_a, edge_b].map(restart_ports::release), edge_ports);
    let edges = [0, 1].map(start);
    let clients = edges.each_ref().map(Client::new);
    let mut oracle = vec![Placement::initial(1).unwrap()];
    for i in 0..7 {
        oracle.push(oracle[i].append(1).unwrap());
    }
    let hot = witness(0, |key| {
        oracle[1].route(key) == 1 && oracle[3].route(key) == 3 && oracle[7].route(key) == 7
    });
    clients[0].put(&[&hot]).await;
    let mut active =
        [0, 1].map(|i| capture(&fleet, i, &mut fleet.command(i, "status"), "active", 0));
    let mut samples = vec![hot];
    for slot in 1..8 {
        owners.push(owner(
            &root,
            &directories[slot],
            restart_ports::release(cas.next().unwrap()),
        ));
        let generation = slot as u64;
        let prepared = stage(&fleet, &active, generation, &roster[slot]);
        let next = activate(&fleet, &prepared, generation);
        for row in &next {
            assert_eq!(row.row["cas"], serde_json::json!(roster[..=slot]));
            assert_eq!(row.row["parent_sha256"], active[0].head);
        }
        active = next;
        let blob = witness(slot, |key| oracle[slot].route(key) == slot);
        clients[slot % 2].put(&[&blob]).await;
        Client::new(&owners[slot]).read(&[&blob], &[Code::Ok]).await;
        samples.push(blob);
        let historical = samples.iter().collect::<Vec<_>>();
        for client in &clients {
            client
                .read(&historical, &vec![Code::Ok; historical.len()])
                .await;
        }
    }
    let _ninth = cas.next().unwrap();
    refuse(
        &fleet,
        proposal(&fleet, 0, &active[0].head, &roster[8]).args(active.each_ref().map(|r| &r.path)),
        active.each_ref(),
        Some("invalid rolling CAS size"),
    );

    let ports = owners
        .iter()
        .map(|o| o.ready.address.port())
        .collect::<Vec<_>>();
    for edge in edges {
        stop(edge);
    }
    for service in owners {
        stop(service);
    }
    let owners = directories
        .iter()
        .zip(ports)
        .map(|(dir, port)| owner(&root, dir, port))
        .collect::<Vec<_>>();
    let edges = [0, 1].map(start);
    let all = samples.iter().collect::<Vec<_>>();
    for (i, edge) in edges.iter().enumerate() {
        same_receipt(&fleet, i, &active[i]);
        assert_eq!(
            report(&setup(
                fleet
                    .command(i, "verify")
                    .arg(&active[i].head)
                    .args(active.each_ref().map(|r| &r.path))
            )),
            active[i].row
        );
        Client::new(edge).read(&all, &[Code::Ok; 8]).await;
    }
    // Every cohort has exactly its original physical home, even after the
    // hot digest has moved in the routing table several times.
    for (slot, service) in owners.iter().enumerate() {
        let mut codes = [Code::NotFound; 8];
        codes[slot] = Code::Ok;
        Client::new(service).read(&all, &codes).await;
    }
    assert_eq!(fs::read(&map).unwrap(), original_map);
    for service in edges.into_iter().chain(owners) {
        stop(service);
    }
}
