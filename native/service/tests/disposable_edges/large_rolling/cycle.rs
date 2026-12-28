//! Pressure and loss on the same rolling roots and client connections.
use super::*;
use wire::google::bytestream::QueryWriteStatusRequest;

fn limits() -> Command {
    let mut cli = command();
    cli.env("FORGE_MAX_OBJECTS", "2")
        .env("FORGE_MAX_BYTES", (128 << 20).to_string())
        .env("FORGE_MAX_PARTS", "2048");
    cli
}

async fn range(stream: &mut Stream, key: &api::Digest, tail: u8) {
    let req = stream.request(ReadRequest {
        resource_name: format!("blobs/{}/{}", key.hash, key.size_bytes),
        read_offset: key.size_bytes - 3,
        read_limit: 3,
    });
    let mut reply = stream.rpc.read(req).await.unwrap().into_inner();
    let mut bytes = Vec::new();
    while let Some(frame) = reply.message().await.unwrap() {
        assert!(bytes.len() + frame.data.len() <= 3);
        bytes.extend(frame.data);
    }
    assert_eq!(bytes, [0, 0, tail]);
}

async fn run(size: usize, tail: u8) {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("mixed.layout");
    let dirs = ["stable", "lost", "added", "replacement"].map(|name| root.store(name).unwrap());
    let pins = dirs.each_ref().map(|dir| {
        prepared_pin(setup(
            limits().args(["prepare-member", "--large-cycle"]).arg(dir),
        ))
    });
    let sockets = restart_ports::reserve::<4>().unwrap();
    let ports = sockets.each_ref().map(|s| s.local_addr().unwrap().port());
    let cas = [0, 1, 2, 3].map(|i| format!("{}={}", ports[i], pins[i]));
    let start = |i: usize| {
        let mut cmd = limits();
        cmd.env("FORGE_LOCAL_VERIFY", "1")
            .env("FORGE_LARGE_CYCLE_PIN", &pins[i])
            .arg(&dirs[i])
            .arg(ports[i].to_string());
        let s = root.start(cmd, START).unwrap();
        assert_eq!(s.ready.address.port(), ports[i]);
        s
    };
    let [stable, lost, added, spare] = sockets
        .into_iter()
        .enumerate()
        .map(|(i, s)| {
            assert_eq!(restart_ports::release(s), ports[i]);
            start(i)
        })
        .collect::<Vec<_>>()
        .try_into()
        .ok()
        .unwrap();
    let ac_dirs = ["ac0", "ac1"].map(|name| root.store(name).unwrap());
    let ac_sockets = restart_ports::reserve::<2>().unwrap();
    let ac_ports = ac_sockets
        .each_ref()
        .map(|s| s.local_addr().unwrap().port());
    let ac = member_list(ac_ports, &ac_dirs.each_ref().map(|dir| prepare(dir)));
    let layout = |verb: &str, file: &Path| {
        let mut cmd = command();
        cmd.arg(verb).arg(file).arg(cas[..2].join(",")).arg(&ac);
        cmd
    };
    let invalid_map = root.path().join("mixed");
    let refusal = process::output(
        &mut layout("disposable-turnover-layout", &invalid_map),
        START,
        4096,
    )
    .expect("bounded invalid layout filename check");
    assert_eq!(refusal.status.code(), Some(1), "{refusal:?}");
    assert!(refusal.stdout.is_empty(), "{refusal:?}");
    assert!(
        String::from_utf8_lossy(&refusal.stderr)
            .contains("choose layout or a filename ending in .layout"),
        "{refusal:?}"
    );
    assert!(!invalid_map.exists());
    refused(&mut layout("disposable-large-layout", &map));
    assert!(!map.exists());
    setup(&mut layout("disposable-turnover-layout", &map));
    let frozen = fs::read(&map).unwrap();
    assert!(frozen.starts_with(b"forge-disposable-cycle-layout-v1\n"));
    refused(&mut edge_command(&map, None));
    let bad = root.path().join("nonrolling");
    refused(&mut fleet_command("init", &map, &bad));
    assert!(!bad.exists());
    let shard = |i: usize| {
        let mut cli = command();
        cli.arg("disposable-actions")
            .arg(&map)
            .arg(ac_ports[i].to_string())
            .arg(&ac_dirs[i])
            .args(["--turnover", "1", "1048576"]);
        root.start(cli, START).unwrap()
    };
    for i in 0..2 {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(ac_ports[i].to_string())
                .arg(&ac_dirs[i]),
        );
    }
    assert_eq!(ac_sockets.map(restart_ports::release), ac_ports);
    let shards = [0, 1].map(shard);
    let fleet = Fleet::enroll(&map, ["a", "b"].map(|name| root.path().join(name)));
    let spools = ["spool0", "spool1"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let edge_cmd = |i: usize| {
        let mut cli = fleet.edge_command(i, 0);
        cli.arg("--spool")
            .arg(&spools[i])
            .env("FORGE_LOCAL_VERIFY", i.to_string());
        cli
    };
    refused(&mut fleet.edge_command(0, 0));
    refused(edge_cmd(0).env("FORGE_DISPOSABLE_HANDOFF", "1"));
    let edge = |i| root.start(edge_cmd(i), START).unwrap();
    let edges = [0, 1].map(edge);
    let [a, b] = edges.each_ref().map(Client::new);
    let mut first = Stream::single(&edges[0], None).await;
    let mut second = Stream::single(&edges[1], None).await;
    let before = Placement::initial(2).unwrap();
    let after = before.append(1).unwrap();
    let large = payload(size, tail, &before, &after);
    let side = Blob::new(b"large rolling sidecar 1");
    let side_key = digest(&side.data);
    let hash = Sha256::digest(&side.data).into();
    assert_eq!((before.route(&hash), after.route(&hash)), (1, 2));
    let [old, key] =
        ["old", "latest"].map(|label| digest(&on_slot(0, |i| format!("{label}-{i}").into_bytes())));
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "result".into(),
            digest: Some(large.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(side_key.clone()),
        ..Default::default()
    };
    a.put(&[&side]).await;
    first.upload(&large, tail).await;
    for id in [&old, &key] {
        assert_eq!(a.update(id, &action).await.unwrap(), action);
        assert_eq!(b.action(id).await.unwrap(), action);
    }
    miss(&a, &old).await;
    range(&mut second, &large, tail).await;
    // Both resident objects have a second chance from the successful
    // proofs above. The first pressure attempt clears those hints but
    // must refuse without retiring either object.
    let probe = Blob::new(&on_slot(1, |i| {
        format!("hot pressure refusal-{i}").into_bytes()
    }));
    b.write(&[&probe], &[Code::ResourceExhausted])
        .await
        .unwrap();
    b.missing(&[&side, &probe], &[&probe]).await;
    // Query the owner directly. The edge's upload status re-verifies
    // bytes, which would give this object another second chance.
    let mut direct = Stream::single(&lost, None).await;
    direct.pin = Some(format!("cycle-v1.{}", pins[1]));
    let query = direct.request(QueryWriteStatusRequest {
        resource_name: format!(
            "uploads/pressure-check/blobs/{}/{}",
            large.hash, large.size_bytes
        ),
    });
    let present = direct
        .rpc
        .query_write_status(query)
        .await
        .unwrap()
        .into_inner();
    assert!(present.complete);
    assert_eq!(present.committed_size, large.size_bytes);
    drop(direct);

    // Both incoming items are fresh. Both must survive this ordered batch
    // at an object limit of two, so neither old dependency may remain.
    let churn = [0, 1].map(|n| Blob::new(&on_slot(1, |i| format!("churn-{n}-{i}").into_bytes())));
    b.put(&[&churn[0], &churn[1]]).await;
    for item in &churn {
        first.read(&digest(&item.data), Code::Ok).await;
    }
    miss(&a, &key).await;
    miss(&b, &key).await;
    first.read(&large, Code::NotFound).await;
    second.read(&side_key, Code::NotFound).await;
    let capacity =
        large_fixture::live_report(fleet.command(0, "capacity").arg("--require-writable"));
    let objects = &capacity["read_owners"]["owners"][1]["capacity"]["objects"];
    assert_eq!(objects["used"], "2");
    assert_eq!(objects["limit"], "2");
    let genesis = receipts(&fleet, 0, "active", &cas[..2], |i, _| {
        fleet.command(i, "status")
    });
    lose(lost).await;
    let replaced = [cas[0].clone(), cas[3].clone()];
    let plan = receipts(&fleet, 1, "prepared", &replaced, |i, paths| {
        let mut cmd = fleet.command(i, "replace");
        cmd.args([&*genesis.head, "1", &pins[1], &cas[3]])
            .args(&genesis.paths);
        if i == 1 {
            cmd.arg(&paths[0]);
        }
        cmd
    });
    first.refuse_first_frame(&large).await;
    let active = promote(&fleet, 1, &replaced, &plan, false);
    a.put(&[&side]).await;
    second.upload(&large, tail).await;
    assert_eq!(a.action(&key).await.unwrap(), action);
    let plan = receipts(
        &fleet,
        2,
        "prepared",
        &[cas[0].clone(), cas[3].clone(), cas[2].clone()],
        |i, paths| {
            let mut cmd = fleet.command(i, "prepare");
            cmd.arg(&active.head).arg(&cas[2]).args(&active.paths);
            if i == 1 {
                cmd.arg(&paths[0]);
            }
            cmd
        },
    );
    // Both edges adopted dual reads. Substituting an ordinary large
    // owner at the prepared address must block activation and fallback.
    lose(added).await;
    let wrong_dir = root.store("foreign").unwrap();
    prepare_large(&wrong_dir);
    let wrong = inventory_owner(&root, &wrong_dir, ports[2]);
    refused(
        fleet
            .command(0, "activate")
            .arg(&plan.head)
            .args(&plan.paths),
    );
    assert_eq!(
        setup(&mut fleet.command(0, "status")),
        fs::read_to_string(&plan.paths[0]).unwrap()
    );
    stop(wrong);
    let added = start(2);
    let active = promote(
        &fleet,
        2,
        &[cas[0].clone(), cas[3].clone(), cas[2].clone()],
        &plan,
        false,
    );
    first.read(&large, Code::Ok).await;
    assert_eq!(b.action(&key).await.unwrap(), action);
    let fresh = payload(SIZE, 5, &before, &after);
    first.upload(&fresh, 5).await;
    second.read(&fresh, Code::Ok).await;
    for (service, i, old, new) in [
        (&spare, 3, Code::Ok, Code::NotFound),
        (&added, 2, Code::NotFound, Code::Ok),
    ] {
        let mut direct = Stream::single(service, None).await;
        direct.pin = Some(format!("cycle-v1.{}", pins[i]));
        direct.read(&large, old).await;
        direct.read(&fresh, new).await;
    }
    drop((a, b, first, second));
    edges
        .into_iter()
        .chain(shards)
        .chain([stable, spare, added])
        .for_each(stop);
    spools.iter().for_each(|dir| assert_empty(dir));
    let owners = [0, 3, 2].map(start);
    let shards = [0, 1].map(shard);
    for i in 0..2 {
        let cold = edge(i);
        verify(&fleet, i, &active);
        let client = Client::new(&cold);
        miss(&client, &old).await;
        assert_eq!(client.action(&key).await.unwrap(), action);
        let mut stream = Stream::single(&cold, None).await;
        range(&mut stream, &large, tail).await;
        stream.read(&side_key, Code::Ok).await;
        stream.read(&fresh, Code::Ok).await;
        drop((stream, client));
        stop(cold);
        assert_empty(&spools[i]);
    }
    shards.into_iter().chain(owners).for_each(stop);
    assert_eq!(fs::read(&map).unwrap(), frozen);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_turnover() {
    timeout(Duration::from_secs(180), run(SIZE, 2))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "128 MiB pressure, mixed action proof, replacement and growth"]
async fn mixed_turnover_max() {
    timeout(Duration::from_secs(300), run(MAX_SIZE, 7))
        .await
        .unwrap();
}
