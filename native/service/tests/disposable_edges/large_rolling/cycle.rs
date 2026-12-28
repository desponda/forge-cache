//! Pressure and loss on the same rolling roots and client connections.
use super::{super::expandcli::expand, *};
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

fn pod_owner(dir: &Path, uid: &str, pin: &str, port: u16) -> Command {
    let mut cli = limits();
    cli.env("FORGE_LOCAL_VERIFY", "1")
        .arg("pod-cycle-owner")
        .arg(dir)
        .args([uid, pin])
        .arg(port.to_string());
    cli
}

fn pod_refused(cli: &mut Command, diagnostic: &str) {
    let result = process::output(cli, START, 4096).expect("bounded strict owner refusal");
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(result.stdout.is_empty(), "{result:?}");
    assert!(
        String::from_utf8_lossy(&result.stderr).contains(diagnostic),
        "{result:?}"
    );
}

async fn run(size: usize, tail: u8, pod_uid: Option<&str>) {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("mixed.layout");
    let dirs = ["stable", "lost", "added", "replacement"].map(|name| root.store(name).unwrap());
    let pins = std::array::from_fn::<_, 4, _>(|i| {
        let mut cli = limits();
        match pod_uid.filter(|_| i == 2) {
            Some(uid) => {
                cli.arg("pod-cycle-init").arg(&dirs[i]).arg(uid);
            }
            None => {
                cli.args(["prepare-member", "--large-cycle"]).arg(&dirs[i]);
            }
        }
        prepared_pin(setup(&mut cli))
    });
    let sockets = restart_ports::reserve::<4>().unwrap();
    let ports = sockets.each_ref().map(|s| s.local_addr().unwrap().port());
    let cas = [0, 1, 2, 3].map(|i| format!("{}={}", ports[i], pins[i]));
    let start = |i: usize| {
        let cmd = if let Some(uid) = pod_uid.filter(|_| i == 2) {
            pod_owner(&dirs[i], uid, &pins[i], ports[i])
        } else {
            let mut cli = limits();
            cli.env("FORGE_LOCAL_VERIFY", "1")
                .env("FORGE_LARGE_CYCLE_PIN", &pins[i])
                .arg(&dirs[i])
                .arg(ports[i].to_string());
            cli
        };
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
    let edge_sockets = restart_ports::reserve::<2>().unwrap();
    let edge_ports = edge_sockets
        .each_ref()
        .map(|s| s.local_addr().unwrap().port());
    let edge_cmd = |i: usize, port| {
        let mut cli = fleet.edge_command(i, port);
        cli.arg("--spool")
            .arg(&spools[i])
            .env("FORGE_LOCAL_VERIFY", i.to_string());
        cli
    };
    refused(&mut fleet.edge_command(0, 0));
    refused(edge_cmd(0, 0).env("FORGE_DISPOSABLE_HANDOFF", "1"));
    let edge = |i| root.start(edge_cmd(i, edge_ports[i]), START).unwrap();
    let [leader_port, follower_port] = edge_sockets;
    assert_eq!(restart_ports::release(leader_port), edge_ports[0]);
    let leader = edge(0);
    assert_eq!(restart_ports::release(follower_port), edge_ports[1]);
    let follower = edge(1);
    let [a, b] = [&leader, &follower].map(Client::new);
    let mut first = Stream::single(&leader, None).await;
    let mut second = Stream::single(&follower, None).await;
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
    let statuses = || [0, 1].map(|i| setup(&mut fleet.command(i, "status")));
    let expected = [cas[0].clone(), cas[3].clone(), cas[2].clone()];
    let op = root.path().join("cycle-append");
    let path = |p: &Path| p.to_str().unwrap().to_owned();
    let args = |mode: &str, candidate: &str, journal: &Path| {
        [
            mode.into(),
            env!("CARGO_BIN_EXE_forge-service").into(),
            path(&map),
            active.head.clone(),
            candidate.into(),
            path(journal),
            path(&fleet.roots[1]),
            path(&fleet.roots[0]),
        ]
    };
    let resume = ["resume".into(), path(&op)];
    let run = |args: &[String]| expand::run(args, |_, _| Ok(())).map_err(|e| e.to_string());
    let original = statuses();
    let preview = run(&args("preview", &cas[2], &op)).unwrap();
    let preview: serde_json::Value = serde_json::from_str(&preview).unwrap();
    assert_eq!(preview["phase"], "preview");
    assert_eq!(preview["cas"], serde_json::json!(expected));
    assert!(!op.exists());
    assert_eq!(statuses(), original);

    // A valid pin for the wrong storage type cannot prepare a cycle root.
    lose(added).await;
    let wrong_dir = root.store("foreign").unwrap();
    let wrong_pin = prepare_large(&wrong_dir);
    let wrong = inventory_owner(&root, &wrong_dir, ports[2]);
    let foreign = format!("{}={wrong_pin}", ports[2]);
    let refused_op = root.path().join("refused-append");
    let error = run(&args("apply", &foreign, &refused_op)).unwrap_err();
    assert!(error.contains("wrong storage member"), "{error}");
    assert_eq!(statuses(), original);
    assert!(refused_op.join("intent").is_file());
    assert!(!refused_op.join("prepared-0.json").exists());
    stop(wrong);
    let added = start(2);

    // Lose the first response while only the leader has prepared.
    // Resume must recover that receipt before preparing the follower.
    let error = expand::run(&args("apply", &cas[2], &op), |verb, index| {
        assert_eq!((verb, index), ("prepare", 0));
        Err("lost cycle leader prepare result".into())
    })
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("lost cycle leader prepare result")
    );
    assert!(!op.join("prepared-0.json").exists());
    assert!(!op.join("prepared-1.json").exists());
    let leader_only = statuses();
    let leader_status: serde_json::Value = serde_json::from_str(&leader_only[0]).unwrap();
    let leader_head = fleet.check(0, &leader_status, "prepared", 2).to_owned();
    assert_eq!(leader_status["cas"], serde_json::json!(expected));
    assert_eq!(leader_only[1], original[1]);

    let error = expand::run(&resume, |verb, index| {
        if (verb, index) == ("prepare", 1) {
            return Err("lost cycle prepare result".into());
        }
        Ok(())
    })
    .unwrap_err();
    assert!(error.to_string().contains("lost cycle prepare result"));
    assert!(!op.join("prepared-1.json").exists());
    let prepared = statuses();
    let prepared_rows = prepared
        .each_ref()
        .map(|row| serde_json::from_str(row).unwrap());
    let target = fleet.check(0, &prepared_rows[0], "prepared", 2).to_owned();
    assert_eq!(target, leader_head);
    assert_eq!(prepared[0], leader_only[0]);
    assert_eq!(fleet.check(1, &prepared_rows[1], "prepared", 2), target);
    for row in &prepared_rows {
        assert_eq!(row["cas"], serde_json::json!(expected));
    }

    // The prepared append may not activate if its candidate was swapped.
    lose(added).await;
    let wrong = inventory_owner(&root, &wrong_dir, ports[2]);
    let error = run(&resume).unwrap_err();
    assert!(error.contains("wrong storage member"), "{error}");
    assert_eq!(statuses(), prepared);
    assert!(!op.join("active-0.json").exists());
    stop(wrong);
    let added = start(2);

    let error = expand::run(&resume, |verb, index| {
        assert_eq!((verb, index), ("activate", 0));
        Err("lost cycle activation result".into())
    })
    .unwrap_err();
    assert!(error.to_string().contains("lost cycle activation result"));
    assert!(!op.join("active-0.json").exists());
    let split = statuses();
    let left: serde_json::Value = serde_json::from_str(&split[0]).unwrap();
    assert_eq!(fleet.check(0, &left, "active", 2), target);
    assert_eq!(split[1], prepared[1]);

    // The active leader can write to the new home while the prepared
    // follower still reads through both placements. The next activation
    // must accept that same pinned candidate even though it now has data.
    first.read(&large, Code::Ok).await;
    assert_eq!(b.action(&key).await.unwrap(), action);
    let fresh = payload(SIZE, 5, &before, &after);
    first.upload(&fresh, 5).await;
    second.read(&fresh, Code::Ok).await;
    drop((b, second));
    stop(follower);
    assert_empty(&spools[1]);
    let follower = edge(1);
    assert_eq!(follower.ready.address.port(), edge_ports[1]);
    let mut second = Stream::single(&follower, None).await;
    second.read(&fresh, Code::Ok).await;
    assert_eq!(statuses(), split);

    let verified = run(&resume).unwrap();
    assert_eq!(run(&resume).unwrap(), verified);
    let verified: serde_json::Value = serde_json::from_str(&verified).unwrap();
    assert_eq!(verified["phase"], "verified");
    assert_eq!(verified["head_sha256"], target);
    assert_eq!(verified["cas"], serde_json::json!(expected));
    let paths = [0, 1].map(|i| op.join(format!("verified-{i}.json")));
    let rows = statuses();
    for i in 0..2 {
        let row = serde_json::from_str(&rows[i]).unwrap();
        assert_eq!(fleet.check(i, &row, "active", 2), target);
        assert_eq!(fs::read_to_string(&paths[i]).unwrap(), rows[i]);
    }
    let active = Reports {
        paths,
        head: target,
    };
    for (service, i, old, new) in [
        (&spare, 3, Code::Ok, Code::NotFound),
        (&added, 2, Code::NotFound, Code::Ok),
    ] {
        let mut direct = Stream::single(service, None).await;
        direct.pin = Some(format!("cycle-v1.{}", pins[i]));
        direct.read(&large, old).await;
        direct.read(&fresh, new).await;
    }
    let (added, pod_action) = if let Some(uid) = pod_uid {
        // Use the other action shard so these proofs cannot evict the
        // original action from its one-record shard.
        let id = digest(&on_slot(1, |i| {
            format!("pod append action-{i}").into_bytes()
        }));
        let result = api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "new-owner".into(),
                digest: Some(fresh.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let b = Client::new(&follower);
        assert_eq!(a.update(&id, &result).await.unwrap(), result);
        assert_eq!(b.action(&id).await.unwrap(), result);
        let binding = dirs[2].join("pod-cycle.v1");
        let retained = fs::read(&binding).unwrap();
        lose(added).await;
        pod_refused(
            &mut pod_owner(
                &dirs[2],
                "10000000-0000-4000-8000-000000000002",
                &pins[2],
                0,
            ),
            "pod UID, cycle pin, quotas or store files changed",
        );
        let blank = root.store("blank-pod").unwrap();
        pod_refused(
            &mut pod_owner(&blank, uid, &pins[2], 0),
            "No such file or directory",
        );
        assert_empty(&blank);
        assert_eq!(fs::read(&binding).unwrap(), retained);
        assert_eq!(statuses(), rows);
        first.read(&fresh, Code::NotFound).await;
        second.read(&fresh, Code::NotFound).await;
        for client in [&a, &b] {
            let unavailable = client.action(&id).await.unwrap_err();
            assert_eq!(unavailable.code(), Code::NotFound);
            assert_eq!(
                unavailable.message(),
                "disposable action output unavailable"
            );
            assert_eq!(client.action(&key).await.unwrap(), action);
        }

        let reopened = start(2);
        let mut direct = Stream::single(&reopened, None).await;
        direct.pin = Some(format!("cycle-v1.{}", pins[2]));
        direct.read(&fresh, Code::Ok).await;
        assert_eq!(fs::read(&binding).unwrap(), retained);
        first.read(&fresh, Code::Ok).await;
        range(&mut second, &fresh, 5).await;
        for client in [&a, &b] {
            assert_eq!(client.action(&id).await.unwrap(), result);
        }
        (reopened, Some((id, result)))
    } else {
        (added, None)
    };
    drop((a, first, second));
    [leader, follower]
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
        if let Some((id, result)) = &pod_action {
            assert_eq!(&client.action(id).await.unwrap(), result);
        }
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
    timeout(
        Duration::from_secs(180),
        run(SIZE, 2, Some("10000000-0000-4000-8000-000000000001")),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "128 MiB pressure, mixed action proof, replacement and growth"]
async fn mixed_turnover_max() {
    timeout(Duration::from_secs(300), run(MAX_SIZE, 7, None))
        .await
        .unwrap();
}
