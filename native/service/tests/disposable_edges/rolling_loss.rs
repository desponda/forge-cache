//! A rolling fleet replaces one lost CAS slot without restarting its edges.
use super::*;
use serde_json::Value;
use std::fs;

fn hex(value: &str) -> &str {
    assert_eq!(value.len(), 64, "{value:?}");
    assert!(
        value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{value:?}"
    );
    value
}

fn id(cmd: &mut Command) -> String {
    let output = setup(cmd);
    let value = hex(output.strip_suffix('\n').expect("one LF-terminated ID"));
    assert!(value.bytes().any(|b| b != b'0'));
    value.to_owned()
}

fn receipt(stdout: &str, phase: &str, generation: u64, root_id: &str, fleet: &str) -> Value {
    let line = stdout.strip_suffix('\n').expect("one LF-terminated report");
    assert!(line.starts_with('{') && line.ends_with('}') && !line.contains(['\r', '\n']));
    let report: Value = serde_json::from_str(line).expect("one fleet report");
    assert_eq!(report["phase"], phase, "{report}");
    assert_eq!(report["generation"].as_u64(), Some(generation), "{report}");
    assert_eq!(report["root_id"], root_id, "{report}");
    assert_eq!(report["fleet_sha256"], fleet, "{report}");
    hex(report["head_sha256"].as_str().expect("fleet head"));
    report
}

fn refuses(cmd: &mut Command) {
    let result = process::output(cmd, START, 4096).expect("bounded refusal");
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{cmd:?}: {result:?}");
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_pins,
        action_pins,
        cas: [survivor, lost],
        actions,
        ..
    } = start_shards();
    let original_layout = fs::read(&layout).unwrap();
    let mut states = ["rolling-a", "rolling-b"].map(|name| root.path().join(name));
    let mut ids = states
        .each_ref()
        .map(|state| id(fleet_command("init", &layout, state).args(["--rolling", "2"])));
    assert_ne!(ids[0], ids[1]);
    if ids[1] < ids[0] {
        ids.swap(0, 1);
        states.swap(0, 1);
    }
    let roster = ids.join(",");
    let bound = states
        .each_ref()
        .map(|state| id(fleet_command("bind", &layout, state).arg(&roster)));
    assert_eq!(bound[0], bound[1]);
    let fleet = bound[0].as_str();
    let cli = |i: usize, verb: &str| fleet_command(verb, &layout, &states[i]);
    let report = |i: usize, text: &str, phase: &str, generation: u64| {
        receipt(text, phase, generation, &ids[i], fleet)
    };
    let paths =
        |suffix: &str| ["a", "b"].map(|edge| root.path().join(format!("{edge}-{suffix}.json")));
    let genesis_files = paths("genesis");
    let genesis = [0, 1].map(|i| {
        let text = setup(&mut cli(i, "status"));
        let parsed = report(i, &text, "active", 0);
        fs::write(&genesis_files[i], text).unwrap();
        parsed
    });
    let genesis_head = genesis[0]["head_sha256"].as_str().unwrap();
    assert_eq!(genesis[1]["head_sha256"], genesis_head);

    // Seed before the rolling edges need the affected owner. Their first
    // lookup after the stop then sees a fresh dial refusal.
    let blob = |slot, label| {
        Blob::new(&on_slot(slot, |n| {
            format!("rolling {label} {n}").into_bytes()
        }))
    };
    let kept = blob(0, "kept output");
    let removed = blob(1, "lost output");
    let healthy = blob(0, "prepared healthy upload");
    let blocked = blob(1, "refused prepared upload");
    let fresh = blob(1, "first active upload");
    let [kept_key, lost_key] = [(0, "kept"), (1, "lost")].map(|(slot, label)| {
        digest(&on_slot(slot, |n| {
            format!("rolling {label} action {n}").into_bytes()
        }))
    });
    let kept_result = action_result(&[&kept], None);
    let lost_result = action_result(&[&removed], None);
    let seeder = edge(&root, &layout);
    let seed = Client::new(&seeder);
    seed.put(&[&kept, &removed]).await;
    assert_eq!(
        seed.update(&kept_key, &kept_result).await.unwrap(),
        kept_result
    );
    assert_eq!(
        seed.update(&lost_key, &lost_result).await.unwrap(),
        lost_result
    );
    assert_eq!(seed.action(&lost_key).await.unwrap(), lost_result);
    drop(seed);
    stop(seeder);

    let [left_socket, right_socket, replacement_socket] = restart_ports::reserve().unwrap();
    let ports = [&left_socket, &right_socket].map(|socket| socket.local_addr().unwrap().port());
    let start = |i: usize| {
        let mut cmd = cli(i, "edge");
        cmd.arg(ports[i].to_string()).args(["--fleet", fleet]);
        let service = root.start(cmd, START).expect("rolling edge ready");
        assert_eq!(service.ready.address.port(), ports[i]);
        service
    };
    assert_eq!(restart_ports::release(left_socket), ports[0]);
    let left = start(0);
    assert_eq!(restart_ports::release(right_socket), ports[1]);
    let right = start(1);
    let [a, b] = [&left, &right].map(Client::new);
    for client in [&a, &b] {
        assert_eq!(client.action(&kept_key).await.unwrap(), kept_result);
    }
    let lost_port = lost.ready.address.port();
    lose(lost).await;
    for client in [&a, &b] {
        client
            .read(&[&kept, &removed], &[Code::Ok, Code::NotFound])
            .await;
        assert_eq!(client.action(&kept_key).await.unwrap(), kept_result);
        miss(client, &lost_key).await;
    }

    let candidate_dir = root.store("replacement").unwrap();
    let candidate_pin = prepare(&candidate_dir);
    assert!(
        cas_pins
            .iter()
            .chain(&action_pins)
            .all(|pin| pin != &candidate_pin)
    );
    let candidate_port = restart_ports::release(replacement_socket);
    assert_ne!(candidate_port, lost_port);
    let replacement = owner(&root, &candidate_dir, candidate_port);
    let candidate = format!("{candidate_port}={candidate_pin}");
    let replace = |i: usize, old: &str| {
        let mut cmd = cli(i, "replace");
        cmd.args([genesis_head, "1", old, &candidate])
            .args(&genesis_files);
        cmd
    };
    refuses(&mut replace(0, &cas_pins[0]));
    assert_eq!(
        report(0, &setup(&mut cli(0, "status")), "active", 0),
        genesis[0]
    );
    let prepared_files = paths("prepared");
    let prepared = [0, 1].map(|i| {
        let mut proposal = replace(i, &cas_pins[1]);
        if i != 0 {
            proposal.arg(&prepared_files[0]);
        }
        let text = setup(&mut proposal);
        let parsed = report(i, &text, "prepared", 1);
        fs::write(&prepared_files[i], text).unwrap();
        parsed
    });
    let head = prepared[0]["head_sha256"].as_str().unwrap();
    assert_ne!(head, genesis_head);
    assert_eq!(prepared[1]["head_sha256"], head);

    // A real report from the second root at the previous head cannot
    // authorize promotion, even though its fleet and root ID are correct.
    let activate = |i: usize| {
        let mut cmd = cli(i, "activate");
        cmd.arg(head);
        cmd
    };
    refuses(activate(0).args([&prepared_files[0], &genesis_files[1]]));
    assert_eq!(
        report(0, &setup(&mut cli(0, "status")), "prepared", 1),
        prepared[0]
    );
    a.write(&[&blocked], &[Code::Unavailable]).await.unwrap();
    b.write(&[&healthy, &blocked], &[Code::Ok, Code::Unavailable])
        .await
        .unwrap();
    assert_eq!(
        b.upload(&blocked).await.unwrap_err().code(),
        Code::Unavailable
    );
    a.read(&[&healthy], &[Code::Ok]).await;
    Client::new(&replacement)
        .read(&[&removed, &blocked], &[Code::NotFound; 2])
        .await;

    let active_files = paths("active");
    let left_text = setup(activate(0).args(&prepared_files));
    fs::write(&active_files[0], &left_text).unwrap();
    assert_eq!(report(0, &left_text, "active", 1)["head_sha256"], head);
    assert_eq!(
        report(1, &setup(&mut cli(1, "status")), "prepared", 1),
        prepared[1]
    );
    assert_eq!(a.upload(&fresh).await.unwrap(), fresh.data.len() as i64);
    b.read(&[&fresh], &[Code::Ok]).await;
    b.stream(&fresh, 0, 0, Code::Ok).await;
    assert_eq!(
        b.upload(&blocked).await.unwrap_err().code(),
        Code::Unavailable
    );
    assert_eq!(b.action(&kept_key).await.unwrap(), kept_result);
    miss(&b, &lost_key).await;

    let right_text = setup(activate(1).args([&active_files[0], &prepared_files[1]]));
    fs::write(&active_files[1], &right_text).unwrap();
    assert_eq!(report(1, &right_text, "active", 1)["head_sha256"], head);
    let verify = |i| setup(cli(i, "verify").arg(head).args(&active_files));
    for i in [0, 1] {
        assert_eq!(report(i, &verify(i), "active", 1)["head_sha256"], head);
    }
    // Refill the original digest without republishing its action record.
    b.put(&[&removed]).await;
    let verify_hits = async |client: &Client| {
        assert_eq!(client.action(&kept_key).await.unwrap(), kept_result);
        assert_eq!(client.action(&lost_key).await.unwrap(), lost_result);
        client
            .read(&[&kept, &healthy, &removed, &fresh], &[Code::Ok; 4])
            .await;
    };
    verify_hits(&a).await;
    verify_hits(&b).await;
    let payloads = [&kept, &healthy, &removed, &fresh, &blocked];
    let [ok, absent] = [Code::Ok, Code::NotFound];
    Client::new(&survivor)
        .read(&payloads, &[ok, ok, absent, absent, absent])
        .await;
    Client::new(&replacement)
        .read(&payloads, &[absent, absent, ok, ok, absent])
        .await;

    drop((a, b));
    stop(left);
    stop(right);
    let [left, right] = [0, 1].map(start);
    for (i, edge) in [&left, &right].into_iter().enumerate() {
        assert_eq!(
            report(i, &setup(&mut cli(i, "status")), "active", 1)["head_sha256"],
            head
        );
        verify_hits(&Client::new(edge)).await;
    }
    assert_eq!(fs::read(&layout).unwrap(), original_layout);
    let [ac_left, ac_right] = actions;
    for service in [left, right, survivor, replacement, ac_left, ac_right] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_fleet_replaces_one_lost_cas_owner_and_reopens() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("rolling CAS replacement deadline");
}
