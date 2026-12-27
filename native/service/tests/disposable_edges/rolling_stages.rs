//! Repeated appends retain the previous roster and require exact fleet receipts.
use super::rolling_support::{Fleet, report};
use super::*;
use std::fs;

struct Receipt {
    path: PathBuf,
    head: String,
    row: serde_json::Value,
}

fn capture(
    fleet: &Fleet<'_>,
    root: usize,
    cmd: &mut Command,
    phase: &str,
    generation: u64,
) -> Receipt {
    let path = fleet
        .map
        .with_file_name(format!("stage-{generation}-{phase}-{root}.json"));
    let text = setup(cmd);
    let row = fleet.save(root, &text, phase, generation, &path);
    let head = row["head_sha256"].as_str().unwrap().to_owned();
    let receipt = Receipt { path, head, row };
    same_receipt(fleet, root, &receipt);
    receipt
}

fn same_receipt(fleet: &Fleet<'_>, root: usize, expected: &Receipt) {
    assert_eq!(
        setup(&mut fleet.command(root, "status")),
        fs::read_to_string(&expected.path).unwrap()
    );
}

fn refuse(fleet: &Fleet<'_>, cmd: &mut Command, current: [&Receipt; 2], diagnostic: Option<&str>) {
    let result = process::output(cmd, START, 4096).expect("bounded refusal");
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    let stderr = std::str::from_utf8(&result.stderr).unwrap();
    assert!(!stderr.is_empty(), "{cmd:?}");
    if let Some(diagnostic) = diagnostic {
        assert!(stderr.contains(diagnostic), "{cmd:?}: {stderr}");
    }
    for (i, expected) in current.into_iter().enumerate() {
        same_receipt(fleet, i, expected);
    }
}

fn proposal(fleet: &Fleet<'_>, root: usize, parent: &str, additions: &str) -> Command {
    let mut cmd = fleet.command(root, "prepare");
    cmd.arg(parent).arg(additions);
    cmd
}

fn stage(
    fleet: &Fleet<'_>,
    current: &[Receipt; 2],
    generation: u64,
    additions: &str,
) -> [Receipt; 2] {
    let reports = current.each_ref().map(|r| &r.path);
    let left = capture(
        fleet,
        0,
        proposal(fleet, 0, &current[0].head, additions).args(reports),
        "prepared",
        generation,
    );
    let right = capture(
        fleet,
        1,
        proposal(fleet, 1, &current[0].head, additions)
            .args(reports)
            .arg(&left.path),
        "prepared",
        generation,
    );
    assert_eq!(left.head, right.head);
    [left, right]
}

fn activate(fleet: &Fleet<'_>, prepared: &[Receipt; 2], generation: u64) -> [Receipt; 2] {
    let cli = |i| {
        let mut cmd = fleet.command(i, "activate");
        cmd.arg(&prepared[0].head);
        cmd
    };
    let left = capture(
        fleet,
        0,
        cli(0).args(prepared.each_ref().map(|r| &r.path)),
        "active",
        generation,
    );
    same_receipt(fleet, 1, &prepared[1]);
    let right = capture(
        fleet,
        1,
        cli(1).args([&left.path, &prepared[1].path]),
        "active",
        generation,
    );
    assert_eq!(left.head, prepared[0].head);
    assert_eq!(right.head, prepared[0].head);
    [left, right]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_second_append_refuses_invalid_candidates_and_resumes_after_reopen() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("repeated rolling stage deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let [base_dir, first_dir, next_dir, nonempty_dir, ac_a, ac_b] =
        ["base", "first", "next", "nonempty", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let [base_pin, first_pin, next_pin, nonempty_pin, a_pin, b_pin] = [
        &base_dir,
        &first_dir,
        &next_dir,
        &nonempty_dir,
        &ac_a,
        &ac_b,
    ]
    .map(|dir| prepare(dir));
    // There are no action RPCs. Hold the action addresses unserved and
    // distinct from all real CAS endpoints for the whole control-plane trial.
    let [
        base,
        first,
        next,
        nonempty,
        action_a,
        action_b,
        edge_a,
        edge_b,
    ] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let base_entry = format!("{}={base_pin}", port(&base));
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(&base_entry)
            .arg(member_list(
                [port(&action_a), port(&action_b)],
                &[a_pin, b_pin],
            )),
    );
    let map_bytes = fs::read(&map).unwrap();
    let base = owner(&root, &base_dir, restart_ports::release(base));
    let first = owner(&root, &first_dir, restart_ports::release(first));
    let first_entry = format!("{}={first_pin}", first.ready.address.port());
    let fleet = Fleet::enroll(&map, ["a", "b"].map(|name| root.path().join(name)));
    let edge_ports = [&edge_a, &edge_b].map(port);
    let start = |i: usize| {
        let edge = root
            .start(fleet.edge_command(i, edge_ports[i]), START)
            .expect("rolling edge ready");
        assert_eq!(edge.ready.address.port(), edge_ports[i]);
        edge
    };
    let edges = [edge_a, edge_b]
        .into_iter()
        .enumerate()
        .map(|(i, listener)| {
            assert_eq!(restart_ports::release(listener), edge_ports[i]);
            start(i)
        })
        .collect::<Vec<_>>();

    let genesis = [0, 1].map(|i| capture(&fleet, i, &mut fleet.command(i, "status"), "active", 0));
    let first_prepared = stage(&fleet, &genesis, 1, &first_entry);
    let first_active = activate(&fleet, &first_prepared, 1);

    // The prior addition is now a populated serving member in its own
    // right. The next stage must apply the empty-store check only to additions.
    let prior_data = Blob::new(b"published on first addition");
    let first_client = Client::new(&first);
    first_client.put(&[&prior_data]).await;
    first_client.read(&[&prior_data], &[Code::Ok]).await;
    let nonempty = owner(&root, &nonempty_dir, restart_ports::release(nonempty));
    let nonempty_entry = format!("{}={nonempty_pin}", nonempty.ready.address.port());
    let unrelated = Blob::new(b"independent content on a proposed new owner");
    Client::new(&nonempty).put(&[&unrelated]).await;

    let next_port = restart_ports::release(next);
    let next_entry = format!("{next_port}={next_pin}");
    let offline = timeout(
        RPC,
        TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, next_port)),
    )
    .await
    .expect("fresh connection deadline")
    .unwrap_err();
    assert_eq!(offline.kind(), ErrorKind::ConnectionRefused);
    let propose = |i, entry: &str| proposal(&fleet, i, &first_active[0].head, entry);
    let receipts = first_active.each_ref().map(|r| &r.path);
    refuse(
        &fleet,
        propose(0, &next_entry).args(receipts),
        first_active.each_ref(),
        Some("could not confirm pinned CAS candidate"),
    );
    let next = owner(&root, &next_dir, next_port);
    let wrong_pin = format!("{next_port}={nonempty_pin}");
    for (entry, reason) in [
        (wrong_pin.as_str(), "could not confirm pinned CAS candidate"),
        (nonempty_entry.as_str(), "expected an empty CAS candidate"),
    ] {
        refuse(
            &fleet,
            propose(0, entry).args(receipts),
            first_active.each_ref(),
            Some(reason),
        );
    }

    refuse(
        &fleet,
        propose(0, &next_entry).arg(receipts[0]),
        first_active.each_ref(),
        None,
    );
    refuse(
        &fleet,
        propose(0, &next_entry).args([&genesis[0].path, receipts[1]]),
        first_active.each_ref(),
        None,
    );
    refuse(
        &fleet,
        propose(1, &next_entry).args(receipts),
        first_active.each_ref(),
        None,
    );

    let leader = capture(
        &fleet,
        0,
        propose(0, &next_entry).args(receipts),
        "prepared",
        2,
    );
    assert_ne!(leader.head, first_active[0].head);
    let mixed = [&leader, &first_active[1]];
    refuse(
        &fleet,
        propose(1, &next_entry)
            .args(receipts)
            .arg(&first_prepared[0].path),
        mixed,
        None,
    );
    let wrong_root = map.with_file_name("second-proposal-wrong-root.json");
    let mut wrong = leader.row.clone();
    wrong["root_id"] = first_active[1].row["root_id"].clone();
    fs::write(&wrong_root, format!("{wrong}\n")).unwrap();
    refuse(
        &fleet,
        propose(1, &next_entry).args(receipts).arg(wrong_root),
        mixed,
        None,
    );
    let follower = capture(
        &fleet,
        1,
        propose(1, &next_entry).args(receipts).arg(&leader.path),
        "prepared",
        2,
    );
    assert_eq!(follower.head, leader.head);
    let prepared = [leader, follower];

    // Both reopened listeners must acquire the prepared adoption guard
    // and retain the existing exact candidate, without another prepare.
    for edge in edges {
        lose(edge).await;
    }
    let edges = [0, 1].map(start);
    for (i, receipt) in prepared.iter().enumerate() {
        same_receipt(&fleet, i, receipt);
    }
    for stale in [&first_prepared[1].path, &first_active[1].path] {
        refuse(
            &fleet,
            fleet
                .command(0, "activate")
                .arg(&prepared[0].head)
                .args([&prepared[0].path, stale]),
            prepared.each_ref(),
            None,
        );
    }
    let active = activate(&fleet, &prepared, 2);

    let expected = serde_json::json!([base_entry, first_entry, next_entry]);
    for (i, row) in active.iter().enumerate() {
        assert_eq!(row.row["cas"], expected);
        assert_eq!(row.row["parent_sha256"], first_active[0].head);
        let text = setup(
            fleet
                .command(i, "verify")
                .arg(&row.head)
                .args(active.each_ref().map(|r| &r.path)),
        );
        assert_eq!(report(&text), row.row);
    }

    // Three current owners + six proposed owners exceed eight. The same
    // request fits under eight if counted against the original layout.
    // Assert a structural refusal, so an unreachable probe cannot pass.
    let extras = restart_ports::reserve::<6>().unwrap();
    let excess = extras
        .iter()
        .enumerate()
        .map(|(i, socket)| {
            format!(
                "{}={}",
                port(socket),
                digest(format!("extra owner {i}").as_bytes()).hash
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    refuse(
        &fleet,
        proposal(&fleet, 0, &active[0].head, &excess).args(active.each_ref().map(|r| &r.path)),
        active.each_ref(),
        Some("invalid rolling CAS size"),
    );

    first_client.read(&[&prior_data], &[Code::Ok]).await;
    Client::new(&nonempty)
        .read(&[&unrelated], &[Code::Ok])
        .await;
    assert_eq!(fs::read(&map).unwrap(), map_bytes);
    for service in edges.into_iter().chain([base, first, next, nonempty]) {
        stop(service);
    }
}

#[path = "rolling_stages/capacity.rs"]
mod capacity;
