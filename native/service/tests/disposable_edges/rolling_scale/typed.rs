//! Eight-owner enrollment and the first wide transition for retaining owners.
use super::*;
use crate::rolling_turnover::{direct_presence, prepare_cas, reject, turnover_owner};

const INITIAL: usize = 8;
const WIDE: usize = 9;

fn layout_command(verb: &str, map: &Path, action_members: &str, cas: &[String]) -> Command {
    let mut cli = command();
    cli.arg(verb)
        .arg(map)
        .arg(cas.join(","))
        .arg(action_members);
    cli
}

#[test]
fn enrolls_eight_real_large_owners() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("large.layout");
    let [ac_a, ac_b] = restart_ports::reserve().unwrap();
    let actions =
        ["large-action-a", "large-action-b"].map(|name| prepare(&root.store(name).unwrap()));
    let action_members = member_list([&ac_a, &ac_b].map(listener_port), &actions);
    let sockets = restart_ports::reserve::<INITIAL>().unwrap();
    let mut owners = Vec::new();
    let members = sockets.map(|socket| {
        let port = restart_ports::release(socket);
        let dir = root.store(&format!("large-{port}")).unwrap();
        let pin = prepare_large(&dir);
        owners.push(start_large(&root, &dir, port, false, false));
        format!("{port}={pin}")
    });
    let create =
        |map, cas: &[String]| layout_command("disposable-large-layout", map, &action_members, cas);
    let bad = root.path().join("bad.layout");
    let mut wrong = members.clone();
    let (port, _) = members[7].split_once('=').unwrap();
    wrong[7] = format!("{port}={}", "fc".repeat(32));
    refused(&mut create(&bad, &wrong));
    assert!(!bad.exists());
    assert_eq!(setup(&mut create(&map, &members)), "");
    assert!(
        fs::read_to_string(&map)
            .unwrap()
            .contains(&format!("\ncas {}\n", members.join(",")))
    );
    for owner in owners {
        stop(owner);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turnover_enrolls_eight_and_appends_ninth_on_live_addresses() {
    timeout(Duration::from_secs(120), wide_turnover())
        .await
        .expect("turnover wide transition deadline");
}

async fn wide_turnover() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("turnover-wide.layout");
    let dirs = std::array::from_fn::<_, WIDE, _>(|i| root.store(&format!("turnover-{i}")).unwrap());
    let pins = dirs.each_ref().map(|dir| prepare_cas(dir));
    let sockets = restart_ports::reserve::<WIDE>().unwrap();
    let ports = sockets.each_ref().map(listener_port);
    let members = (0..WIDE)
        .map(|i| format!("{}={}", ports[i], pins[i]))
        .collect::<Vec<_>>();
    let [ac_a, ac_b, edge_a, edge_b] = restart_ports::reserve().unwrap();
    let action_dirs = ["action-a", "action-b"].map(|name| root.store(name).unwrap());
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let action_members = member_list([&ac_a, &ac_b].map(listener_port), &action_pins);

    let start_owner = |i: usize| turnover_owner(&root, dirs[i].as_path(), ports[i], 4);
    let mut owners = Vec::new();
    let mut sockets = sockets.into_iter();
    for (i, socket) in sockets.by_ref().take(INITIAL).enumerate() {
        assert_eq!(restart_ports::release(socket), ports[i]);
        owners.push(start_owner(i));
    }
    let candidate_socket = sockets.next().unwrap();
    let create = |map, cas: &[String]| {
        layout_command("disposable-turnover-layout", map, &action_members, cas)
    };
    let bad = root.path().join("wrong.layout");
    let mut wrong = members[..INITIAL].to_vec();
    wrong[7] = format!("{}={}", ports[7], pins[8]);
    reject(&mut create(&bad, &wrong), "wrong storage member");
    assert!(!bad.exists());
    let [silent] = restart_ports::reserve().unwrap();
    // The last slot opens a socket but never performs the protocol handshake.
    // The second probe group shares the initial enrollment deadline.
    wrong[7] = format!("{}={}", listener_port(&silent), pins[7]);
    reject(&mut create(&bad, &wrong), "owner capabilities timed out");
    assert!(!bad.exists());
    drop(silent);

    assert_eq!(setup(&mut create(&map, &members[..INITIAL])), "");
    let original_map = fs::read(&map).unwrap();
    let authorities = [ac_a, ac_b]
        .into_iter()
        .zip(&action_dirs)
        .map(|(socket, dir)| {
            let port = restart_ports::release(socket);
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(port.to_string())
                    .arg(dir),
            );
            authority(&root, &map, port, dir)
        })
        .collect::<Vec<_>>();
    let roster = Roster {
        fleet: Fleet::enroll(&map, ["left", "right"].map(|name| root.path().join(name))),
        members,
    };
    let edge_ports = [edge_a, edge_b].map(restart_ports::release);
    let start = |i: usize| {
        let edge = root
            .start(roster.fleet.edge_command(i, edge_ports[i]), START)
            .unwrap();
        assert_eq!(edge.ready.address.port(), edge_ports[i]);
        edge
    };
    let edges = [0, 1].map(start);
    let [left, right] = edges.each_ref().map(Client::new);
    let current = [0, 1].map(|i| {
        roster.capture(
            i,
            &mut roster.fleet.command(i, "status"),
            "active",
            0,
            INITIAL,
        )
    });
    let wide = cut(&[INITIAL, WIDE]);
    let moving = |bucket: usize| wide.active[bucket].0 == 8;
    let old = witness("typed historical output", moving);
    let new = witness("typed wide output", moving);
    let absent = witness("typed missing output", moving);
    let key = digest(b"typed wide action closure");
    let historical = action_result(&[&old], None);
    left.put(&[&old]).await;
    assert_eq!(left.update(&key, &historical).await.unwrap(), historical);
    assert_eq!(right.action(&key).await.unwrap(), historical);
    let previous = usize::from(wide.active[bucket(&old)].1.unwrap());
    direct_presence(&owners[previous], &pins[previous], &old, Some(true)).await;

    assert_eq!(restart_ports::release(candidate_socket), ports[8]);
    let candidate = start_owner(8);
    let prepared = roster.prepare(&current, INITIAL, WIDE, 1);
    stop(candidate);
    let foreign_dir = root.store("wrong-profile").unwrap();
    prepare(&foreign_dir);
    let foreign = owner(&root, &foreign_dir, ports[8]);
    reject(
        roster
            .fleet
            .command(0, "activate")
            .arg(&prepared[0].head)
            .args(prepared.each_ref().map(|receipt| &receipt.path)),
        "wrong storage member",
    );
    for (i, receipt) in prepared.iter().enumerate() {
        assert_eq!(
            setup(&mut roster.fleet.command(i, "status")),
            fs::read_to_string(&receipt.path).unwrap()
        );
    }
    stop(foreign);
    owners.push(start_owner(8));

    let leader = roster.activate(0, prepared.each_ref(), 1, WIDE);
    assert_eq!(left.upload(&new).await.unwrap(), new.data.len() as i64);
    direct_presence(&owners[8], &pins[8], &new, Some(true)).await;
    direct_presence(&owners[8], &pins[8], &old, Some(false)).await;
    right.stream(&new, 0, 0, Code::Ok).await;
    left.stream(&old, 0, 0, Code::Ok).await;
    left.stream(&absent, 0, 0, Code::NotFound).await;
    let follower = roster.activate(1, [&leader, &prepared[1]], 1, WIDE);
    let full = action_result(&[&old, &new], None);
    assert_eq!(right.update(&key, &full).await.unwrap(), full);
    assert_eq!(left.action(&key).await.unwrap(), full);
    let active = [leader, follower];
    for (i, receipt) in active.iter().enumerate() {
        let status = report(&setup(roster.fleet.command(i, "status").arg("--roster")));
        assert_eq!(status["roster"]["cas"], serde_json::json!(roster.members));
        assert_eq!(status["roster"]["head_sha256"], receipt.head);
        let head = fs::read(roster.fleet.roots[i].join("head")).unwrap();
        assert!(head.starts_with(b"forge-disposable-roster-v3\n"));
    }

    for service in edges.into_iter().chain(owners.drain(..)) {
        stop(service);
    }
    owners.extend((0..WIDE).map(start_owner));
    let edges = [0, 1].map(start);
    for (i, edge) in edges.iter().enumerate() {
        assert_eq!(
            setup(
                roster
                    .fleet
                    .command(i, "verify")
                    .arg(&active[i].head)
                    .args(active.each_ref().map(|receipt| &receipt.path)),
            ),
            fs::read_to_string(&active[i].path).unwrap()
        );
        let client = Client::new(edge);
        assert_eq!(client.action(&key).await.unwrap(), full);
        client
            .read(
                &[&old, &new, &absent],
                &[Code::Ok, Code::Ok, Code::NotFound],
            )
            .await;
    }
    assert_eq!(fs::read(&map).unwrap(), original_map);
    for service in edges.into_iter().chain(owners).chain(authorities) {
        stop(service);
    }
}
