use super::*;

// Exercise operator recovery of a slot whose ordinal exceeds the old
// placement limit. No CAS process is running when we inspect the pins.
pub(super) fn inspect(roster: &Roster<'_>, active: &[Receipt; 2]) {
    for (i, receipt) in active.iter().enumerate() {
        let root = &roster.fleet.roots[i];
        let before = fs::read(root.join("head")).unwrap();
        let output = setup(roster.fleet.command(i, "status").arg("--roster"));
        let row = report(&output);
        let pins = &row["roster"];
        assert_eq!(roster.fleet.check(i, pins, "active", 3), receipt.head);
        assert_eq!(pins["cas"], serde_json::json!(roster.members));
        assert_eq!(fs::read(root.join("head")).unwrap(), before);
        let diagnostic = root.with_extension("roster");
        fs::write(&diagnostic, output).unwrap();
        refused(
            roster
                .fleet
                .command(i, "verify")
                .arg(&receipt.head)
                .arg(&diagnostic)
                .arg(&active[1 - i].path),
        );
    }
}

pub(super) async fn replace(
    root: &TestRoot,
    roster: &Roster<'_>,
    active: &[Receipt; 2],
    stores: &mut Vec<Service>,
    edges: &[Service; 2],
    cut: &model::Cut,
    gates: &[ReadGate],
    large: bool,
) {
    let slot = OWNERS - 1;
    let clients = edges.each_ref().map(Client::new);
    let blob = witness("wide replacement", |i| usize::from(cut.active[i].0) == slot);
    let batched = witness("wide held batch", |i| usize::from(cut.active[i].0) == slot);
    let stable = witness("wide stable batch", |i| cut.active[i].0 == 0);
    let [listener] = restart_ports::reserve().unwrap();
    let dir = root.store("replacement").unwrap();
    let pin = if large {
        prepare_large(&dir)
    } else {
        prepare(&dir)
    };
    let port = restart_ports::release(listener);
    let new = start_owner_for(root, &dir, port, large);
    let candidate = format!("{port}={pin}");
    let (_, old) = roster.members[slot].split_once('=').unwrap();
    let proposal = |i| {
        let mut cli = roster.fleet.command(i, "replace");
        cli.args([&active[0].head, &slot.to_string(), old, &candidate])
            .args(active.each_ref().map(|r| &r.path));
        cli
    };
    let calls = || gates.iter().map(ReadGate::mutations).sum::<usize>();
    let initial = calls();
    let (one, release_one) = gates[slot].arm();
    let (two, release_two) = gates[slot].arm();
    let transition = async {
        let arrivals = timeout(RPC, async { [one.await.unwrap(), two.await.unwrap()] })
            .await
            .unwrap();
        assert!(arrivals.contains(&ProofCall::Write) && arrivals.contains(&ProofCall::Batch));
        let lost = Client::new(&stores[slot]);
        lost.stream(&blob, 0, 0, Code::Ok).await;
        lost.stream(&batched, 0, 0, Code::Ok).await;
        stop(stores.pop().unwrap());
        let a = roster.capture(0, &mut proposal(0), "prepared", 4, OWNERS);
        release_one.send(()).unwrap();
        release_two.send(()).unwrap();
        a
    };
    let items = [&batched, &stable];
    let (a, upload, batch) = tokio::join!(
        transition,
        clients[0].upload(&blob),
        clients[0].write(&items, &[Code::Unavailable, Code::Ok])
    );
    assert_eq!(upload.unwrap_err().code(), Code::Unavailable);
    batch.unwrap();
    assert_eq!(calls() - initial, 3, "one stream and two owner sub-batches");
    Client::new(&stores[0])
        .stream(&stable, 0, 0, Code::Ok)
        .await;
    Client::new(&new)
        .stream(&batched, 0, 0, Code::NotFound)
        .await;
    let b = roster.capture(1, proposal(1).arg(&a.path), "prepared", 4, OWNERS);
    assert_eq!(
        clients[1].upload(&blob).await.unwrap_err().code(),
        Code::Unavailable
    );
    let first = roster.activate(0, [&a, &b], 4, OWNERS);
    let second = roster.activate(1, [&first, &b], 4, OWNERS);
    assert_eq!(first.head, second.head);
    clients[1].stream(&blob, 0, 0, Code::NotFound).await;
    assert_eq!(
        clients[1].upload(&blob).await.unwrap(),
        blob.data.len() as i64
    );
    Client::new(&new).stream(&blob, 0, 0, Code::Ok).await;
    clients[0].stream(&blob, 0, 0, Code::Ok).await;
    stores.push(new);
}

pub(super) fn inventory(roster: &Roster<'_>, active: &Receipt) {
    let output = process::output(
        roster
            .fleet
            .command(0, "capacity")
            .arg("--require-writable"),
        START,
        32768,
    )
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    let row: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(row["placement"]["head_sha256"], active.head);
    assert_eq!(row["read_owners"]["complete"], true);
    let slots = row["read_owners"]["owners"].as_array().unwrap();
    assert_eq!(slots.len(), OWNERS);
    for (i, slot) in slots.iter().enumerate() {
        assert_eq!(slot["slot"], i);
        assert_eq!(slot["status"], "ok");
    }
}
