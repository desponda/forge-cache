//! Finish a selected rollout whose candidate died, then replace that slot again.
use super::rolling_support::{Fleet, report};
use super::*;
use std::fs;

fn refuse(command: &mut Command) {
    let result = process::output(command, START, 4096).expect("bounded command refusal");
    assert_eq!(result.status.code(), Some(1), "{command:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{command:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{command:?}: {result:?}");
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_pins,
        cas: [survivor, lost],
        actions,
        ..
    } = start_shards();
    let layout_bytes = fs::read(&layout).unwrap();
    let roots = ["state-a", "state-b"].map(|name| root.path().join(name));
    let fleet = Fleet::enroll(&layout, roots);
    let cli = |i, verb| fleet.command(i, verb);
    let save = |i: usize, text: String, phase: &str, generation: u64, path: &Path| {
        fleet.save(i, &text, phase, generation, path)["head_sha256"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let status = |i, phase, generation| {
        let text = setup(&mut cli(i, "status"));
        fleet.check(i, &report(&text), phase, generation).to_owned()
    };
    let verify = |head: &str, active: &[PathBuf; 2], generation: u64| {
        for i in 0..2 {
            let text = setup(cli(i, "verify").arg(head).args(active));
            assert_eq!(fleet.check(i, &report(&text), "active", generation), head);
        }
    };
    let paths = |stage: &str| [0, 1].map(|i| root.path().join(format!("{stage}-{i}.json")));
    let genesis_paths = paths("genesis");
    let genesis = save(
        0,
        setup(&mut cli(0, "status")),
        "active",
        0,
        &genesis_paths[0],
    );
    assert_eq!(
        save(
            1,
            setup(&mut cli(1, "status")),
            "active",
            0,
            &genesis_paths[1]
        ),
        genesis
    );

    let blob = |slot, label| {
        Blob::new(&on_slot(slot, |n| {
            format!("fenced rollout {label} {n}").into_bytes()
        }))
    };
    let kept = blob(0, "healthy");
    let lost_blob = blob(1, "original");
    let during = blob(0, "healthy during fenced finish");
    let fresh = blob(1, "new replacement output");
    let kept_key = digest(b"fenced rollout healthy action");
    let kept_action = action_result(&[&kept], None);
    let seeder = edge(&root, &layout);
    let seed = Client::new(&seeder);
    seed.put(&[&kept, &lost_blob]).await;
    assert_eq!(
        seed.update(&kept_key, &kept_action).await.unwrap(),
        kept_action
    );
    drop(seed);
    stop(seeder);

    let [left_socket, right_socket, selected_socket, next_socket] =
        restart_ports::reserve().unwrap();
    let edges = [left_socket, right_socket]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| {
            let command = fleet.edge_command(i, restart_ports::release(socket));
            root.start(command, START).expect("rolling edge readiness")
        })
        .collect::<Vec<_>>();
    let a = Client::new(&edges[0]);
    let b = Client::new(&edges[1]);
    for client in [&a, &b] {
        assert_eq!(client.action(&kept_key).await.unwrap(), kept_action);
    }

    let lost_port = lost.ready.address.port();
    lose(lost).await;
    let dir = root.store("first-candidate").unwrap();
    let selected_pin = prepare(&dir);
    assert!(!cas_pins.contains(&selected_pin));
    let port = restart_ports::release(selected_socket);
    assert_ne!(port, lost_port);
    let selected = owner(&root, &dir, port);
    let candidate = format!("{port}={selected_pin}");
    let replace = |i: usize| {
        let mut command = cli(i, "replace");
        command
            .arg(&genesis)
            .arg("1")
            .arg(&cas_pins[1])
            .arg(&candidate)
            .args(&genesis_paths);
        command
    };

    // A follower cannot initiate. The recovery option cannot select a new target.
    refuse(&mut replace(1));
    refuse(replace(0).args(["--finish-fenced", &genesis]));
    for i in 0..2 {
        assert_eq!(status(i, "active", 0), genesis);
    }

    let prepared = paths("selected-prepared");
    let head = save(0, setup(&mut replace(0)), "prepared", 1, &prepared[0]);
    assert_ne!(head, genesis);
    let adopt = || {
        let mut command = replace(1);
        command.arg(&prepared[0]);
        command
    };
    // The exact leader report and exact target digest still cannot fence a
    // candidate accepting TCP connections. Only the leader is prepared.
    refuse(adopt().args(["--finish-fenced", &head]));
    assert_eq!(status(0, "prepared", 1), head);
    assert_eq!(status(1, "active", 0), genesis);

    lose(selected).await;
    refuse(&mut adopt());
    // Even a genuinely fenced port cannot let the follower bypass the
    // leader's prepared receipt.
    refuse(replace(1).args(["--finish-fenced", &head]));
    refuse(adopt().args(["--finish-fenced", &genesis]));
    assert_eq!(status(1, "active", 0), genesis);
    assert_eq!(
        save(
            1,
            setup(adopt().args(["--finish-fenced", &head])),
            "prepared",
            1,
            &prepared[1]
        ),
        head
    );

    let active = paths("selected-active");
    let activate = |i: usize| {
        let mut command = cli(i, "activate");
        command.arg(&head);
        command
    };
    refuse(activate(0).args(&prepared));
    refuse(
        activate(0)
            .args(&prepared)
            .args(["--finish-fenced", &genesis]),
    );
    assert_eq!(status(0, "prepared", 1), head);
    assert_eq!(
        save(
            0,
            setup(activate(0).args(&prepared).args(["--finish-fenced", &head])),
            "active",
            1,
            &active[0]
        ),
        head
    );
    refuse(activate(1).args([&active[0], &prepared[1]]));
    assert_eq!(status(1, "prepared", 1), head);
    assert_eq!(
        save(
            1,
            setup(
                activate(1)
                    .args([&active[0], &prepared[1]])
                    .args(["--finish-fenced", &head])
            ),
            "active",
            1,
            &active[1]
        ),
        head
    );
    verify(&head, &active, 1);
    a.put(&[&during]).await;
    for client in [&a, &b] {
        assert_eq!(client.action(&kept_key).await.unwrap(), kept_action);
        client
            .read(
                &[&kept, &during, &lost_blob],
                &[Code::Ok, Code::Ok, Code::NotFound],
            )
            .await;
    }

    let dir = root.store("second-candidate").unwrap();
    let next_pin = prepare(&dir);
    assert_ne!(next_pin, selected_pin);
    assert!(!cas_pins.contains(&next_pin));
    let next_port = restart_ports::release(next_socket);
    assert_ne!(next_port, port);
    assert_ne!(next_port, lost_port);
    let next = owner(&root, &dir, next_port);
    let candidate = format!("{next_port}={next_pin}");
    let second_prepared = paths("second-prepared");
    let replace_next = |i: usize| {
        let mut command = cli(i, "replace");
        command
            .arg(&head)
            .arg("1")
            .arg(&selected_pin)
            .arg(&candidate)
            .args(&active);
        command
    };
    let final_head = save(
        0,
        setup(&mut replace_next(0)),
        "prepared",
        2,
        &second_prepared[0],
    );
    assert_ne!(final_head, head);
    assert_eq!(
        save(
            1,
            setup(replace_next(1).arg(&second_prepared[0])),
            "prepared",
            2,
            &second_prepared[1]
        ),
        final_head
    );
    let final_active = paths("second-active");
    assert_eq!(
        save(
            0,
            setup(cli(0, "activate").arg(&final_head).args(&second_prepared)),
            "active",
            2,
            &final_active[0]
        ),
        final_head
    );
    assert_eq!(
        save(
            1,
            setup(
                cli(1, "activate")
                    .arg(&final_head)
                    .args([&final_active[0], &second_prepared[1]])
            ),
            "active",
            2,
            &final_active[1]
        ),
        final_head
    );
    verify(&final_head, &final_active, 2);
    assert_eq!(b.upload(&fresh).await.unwrap(), fresh.data.len() as i64);
    for client in [&a, &b] {
        assert_eq!(client.action(&kept_key).await.unwrap(), kept_action);
        client
            .read(
                &[&kept, &during, &fresh, &lost_blob],
                &[Code::Ok, Code::Ok, Code::Ok, Code::NotFound],
            )
            .await;
        client.stream(&fresh, 0, 0, Code::Ok).await;
    }
    let items = [&kept, &during, &fresh, &lost_blob];
    Client::new(&survivor)
        .read(
            &items,
            &[Code::Ok, Code::Ok, Code::NotFound, Code::NotFound],
        )
        .await;
    Client::new(&next)
        .read(
            &items,
            &[Code::NotFound, Code::NotFound, Code::Ok, Code::NotFound],
        )
        .await;
    assert_eq!(fs::read(&layout).unwrap(), layout_bytes);

    drop((a, b));
    for service in edges.into_iter().chain(actions).chain([survivor, next]) {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_fleet_finishes_only_the_exact_fenced_target() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("rolling fenced completion deadline");
}
