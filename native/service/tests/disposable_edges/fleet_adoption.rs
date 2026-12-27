//! Exercise receipt-gated activation and routing while two live roots differ.
use super::*;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::fs;

fn line(output: &str) -> &str {
    let line = output
        .strip_suffix('\n')
        .expect("one terminated stdout line");
    assert!(!line.contains('\n'), "{output:?}");
    line
}

fn hex_id(output: &str) -> &str {
    let id = line(output);
    assert_hex(id);
    id
}

fn assert_hex(id: &str) {
    assert_eq!(id.len(), 64);
    assert!(id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert!(id.bytes().any(|b| b != b'0'));
}

fn report(cmd: &mut Command, receipt: Option<&Path>) -> Value {
    let output = setup(cmd);
    let value = serde_json::from_str(line(&output)).expect("one fleet status object");
    if let Some(path) = receipt {
        // Transfer the original stdout bytes, including the final LF.
        fs::write(path, output).unwrap();
    }
    value
}

fn refuse(cmd: &mut Command) {
    let result = process::output(cmd, START, 4096).expect("bounded fleet refusal");
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{cmd:?}: {result:?}");
}

fn moved_blob(label: &str, old_slot: u8, final_map: &placement_oracle::Placement) -> Blob {
    for nonce in 0..1024 {
        let data = format!("fleet {label} {nonce}");
        let key: [u8; 32] = Sha256::digest(data.as_bytes()).into();
        if key[0] & 1 == old_slot && final_map.route(&key) == 2 {
            return Blob::new(data.as_bytes());
        }
    }
    panic!("no moved digest for {label}");
}

async fn sole_copies(owners: &[Client; 3], rows: &[(&Blob, usize)]) {
    let blobs: Vec<_> = rows.iter().map(|&(blob, _)| blob).collect();
    for (owner, client) in owners.iter().enumerate() {
        let codes: Vec<_> = rows
            .iter()
            .map(|&(_, slot)| {
                if slot == owner {
                    Code::Ok
                } else {
                    Code::NotFound
                }
            })
            .collect();
        client.read(&blobs, &codes).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_activation_requires_every_root_and_preserves_mixed_routes() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("fleet adoption fixture deadline");
}

async fn exercise() {
    let Shards {
        root,
        layout: map,
        cas,
        actions,
        ..
    } = start_shards();
    let map_bytes = fs::read(&map).unwrap();
    let base_sha = format!("{:x}", Sha256::digest(&map_bytes));
    let roots = ["fleet-a", "fleet-b"].map(|name| root.path().join(name));
    let init = roots
        .each_ref()
        .map(|state| setup(fleet_command("init", &map, state).args(["--fleet", "2"])));
    let ids = init.each_ref().map(|output| hex_id(output));
    assert_ne!(ids[0], ids[1]);

    let bind = |index: usize, order: [usize; 2]| {
        setup(fleet_command("bind", &map, &roots[index]).arg(order.map(|i| ids[i]).join(",")))
    };
    let bound_a = bind(0, [0, 1]);
    let fleet = hex_id(&bound_a);
    assert_eq!(hex_id(&bind(1, [1, 0])), fleet);
    assert_eq!(hex_id(&bind(0, [1, 0])), fleet);

    let final_map = placement_oracle::Placement::initial(2)
        .unwrap()
        .append(1)
        .unwrap();
    let moved = final_map.bucket_counts()[2];
    let expected = |index: usize, phase: &str, stage: Option<&str>| {
        json!({
            "phase": phase,
            "base_sha256": base_sha,
            "stage_sha256": stage,
            "original_owners": 2,
            "target_owners": if stage.is_some() { 3 } else { 2 },
            "moved_buckets": if stage.is_some() { moved } else { 0 },
            "total_buckets": 65536,
            "root_id": ids[index],
            "fleet_sha256": fleet,
        })
    };
    let status = |index: usize| report(&mut fleet_command("status", &map, &roots[index]), None);
    assert_eq!(status(0), expected(0, "base", None));
    assert_eq!(status(1), expected(1, "base", None));

    let new_dir = root.store("cas-new").unwrap();
    let pin = prepare(&new_dir);
    let [socket] = restart_ports::reserve().unwrap();
    let port = restart_ports::release(socket);
    let candidate = owner(&root, &new_dir, port);
    let added = format!("{port}={pin}");
    let edges = roots.each_ref().map(|state| {
        let mut cmd = fleet_command("edge", &map, state);
        cmd.args(["0", "--fleet", fleet]);
        root.start(cmd, START).expect("fleet edge readiness")
    });
    let [a, b] = edges.each_ref().map(Client::new);
    let owners = [&cas[0], &cas[1], &candidate].map(Client::new);
    let old = moved_blob("old", 0, &final_map);
    let during_a = moved_blob("active A", 0, &final_map);
    let during_b = moved_blob("prepared B", 1, &final_map);
    let after_b = moved_blob("active B", 1, &final_map);
    a.put(&[&old]).await;
    b.read(&[&old], &[Code::Ok]).await;
    sole_copies(&owners, &[(&old, 0)]).await;

    let [prepared_a, prepared_b, active_a, active_b] =
        ["a.prepared", "b.prepared", "a.active", "b.active"].map(|name| root.path().join(name));
    let prepare = |index: usize, file: &Path| {
        report(
            fleet_command("prepare", &map, &roots[index]).arg(&added),
            Some(file),
        )
    };
    let plan_a = prepare(0, &prepared_a);
    let stage = plan_a["stage_sha256"].as_str().expect("stage digest");
    assert_hex(stage);
    assert_eq!(plan_a, expected(0, "prepared", Some(stage)));
    let activate = |index: usize| {
        let mut cmd = fleet_command("activate", &map, &roots[index]);
        cmd.arg(stage);
        cmd
    };

    refuse(activate(0).arg(&prepared_a));
    refuse(activate(0).args([&prepared_a, &prepared_a]));
    assert_eq!(status(0), plan_a);
    assert_eq!(status(1), expected(1, "base", None));
    assert_eq!(
        prepare(1, &prepared_b),
        expected(1, "prepared", Some(stage))
    );

    assert_eq!(
        report(
            activate(0).args([&prepared_b, &prepared_a]),
            Some(&active_a)
        ),
        expected(0, "active", Some(stage))
    );
    assert_eq!(status(1), expected(1, "prepared", Some(stage)));
    a.put(&[&during_a]).await;
    b.put(&[&during_b]).await;
    let mixed = [&old, &during_a, &during_b];
    for edge in [&a, &b] {
        edge.read(&mixed, &[Code::Ok; 3]).await;
    }
    sole_copies(&owners, &[(&old, 0), (&during_a, 2), (&during_b, 1)]).await;
    let action_key = digest(b"fleet mixed action");
    let action = action_result(&mixed, None);
    assert_eq!(b.update(&action_key, &action).await.unwrap(), action);
    assert_eq!(a.action(&action_key).await.unwrap(), action);

    let verify = |index: usize| {
        let mut cmd = fleet_command("verify", &map, &roots[index]);
        cmd.arg(stage);
        cmd
    };
    refuse(verify(0).args([&active_a, &prepared_b]));
    assert_eq!(
        report(activate(1).args([&active_a, &prepared_b]), Some(&active_b)),
        expected(1, "active", Some(stage))
    );
    for index in 0..2 {
        assert_eq!(
            report(verify(index).args([&active_b, &active_a]), None),
            expected(index, "active", Some(stage))
        );
    }
    b.put(&[&after_b]).await;
    a.read(&[&after_b], &[Code::Ok]).await;
    assert_eq!(b.action(&action_key).await.unwrap(), action);
    sole_copies(
        &owners,
        &[(&old, 0), (&during_a, 2), (&during_b, 1), (&after_b, 2)],
    )
    .await;
    assert_eq!(fs::read(map).unwrap(), map_bytes);

    drop((a, b, owners));
    edges
        .into_iter()
        .chain(actions)
        .chain(cas)
        .chain([candidate])
        .for_each(stop);
}
