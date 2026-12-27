//! Public large ByteStream and action proofs through a fixed one-copy edge.
use super::{large_fixture::*, large_streams::*, *};

async fn exercise_large_transfer(size: usize) {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let bad_layout = root.path().join("wrong-pin.layout");
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let cas_dirs = ["large-a", "large-b"].map(|name| root.store(name).unwrap());
    let ac_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let cas_pins = cas_dirs.each_ref().map(|dir| prepare_large(dir));
    let ac_pins = ac_dirs.each_ref().map(|dir| prepare(dir));

    let [left, right, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let cas_ports = [&left, &right].map(|listener| listener.local_addr().unwrap().port());
    let ac_ports = [&ac_a, &ac_b].map(|listener| listener.local_addr().unwrap().port());
    let mut owners = [
        Some(large_owner(
            &root,
            &cas_dirs[0],
            restart_ports::release(left),
        )),
        Some(large_owner(
            &root,
            &cas_dirs[1],
            restart_ports::release(right),
        )),
    ];
    let reversed = [cas_pins[1].clone(), cas_pins[0].clone()];
    refused(
        command()
            .arg("disposable-large-layout")
            .arg(&bad_layout)
            .arg(member_list(cas_ports, &reversed))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    assert!(!bad_layout.exists(), "wrong-pin layout was published");
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(member_list(cas_ports, &cas_pins))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    for (port, dir) in ac_ports.into_iter().zip(&ac_dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let records = [
        authority(&root, &layout, restart_ports::release(ac_a), &ac_dirs[0]),
        authority(&root, &layout, restart_ports::release(ac_b), &ac_dirs[1]),
    ];

    let standard_dir = root.store("standard-authority").unwrap();
    refused(
        command()
            .arg("disposable-init")
            .arg(&standard_dir)
            .args(cas_ports.map(|port| port.to_string())),
    );
    assert_empty(&standard_dir);
    refused(&mut edge_command(&layout, None));

    let edge = root
        .start(edge_command(&layout, Some(&spool)), START)
        .unwrap();
    refused(&mut edge_command(&layout, Some(&spool)));
    let client = Client::new(&edge);
    let mut streams = Streams::new(&edge, None);
    let key = payload_digest(size);
    let slot = usize::from(u8::from_str_radix(&key.hash[..2], 16).unwrap() & 1);
    let healthy = 1 - slot;
    let control = Blob::new(&on_slot(healthy as u16, |n| {
        format!("survivor {n}").into_bytes()
    }));
    let action_key = digest(b"action depending on one large blob");
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large-output".into(),
            digest: Some(key.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    streams.status(&key, Code::NotFound).await;
    streams.range(&key, Code::NotFound).await;
    assert_eq!(
        client
            .update(&action_key, &action)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    miss(&client, &action_key).await;
    assert_eq!(streams.upload(&key).await.unwrap(), size as i64);
    streams.status(&key, Code::Ok).await;
    streams.range(&key, Code::Ok).await;
    assert_eq!(client.update(&action_key, &action).await.unwrap(), action);
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    client.put(&[&control]).await;
    assert_empty(&spool);

    // Prove exactly one pinned copy directly, avoiding any edge cache or
    // inferred mapping from the public upload response alone.
    let mut assigned = Streams::new(owners[slot].as_ref().unwrap(), Some(&cas_pins[slot]));
    assigned.range(&key, Code::Ok).await;
    let mut other = Streams::new(owners[healthy].as_ref().unwrap(), Some(&cas_pins[healthy]));
    other.status(&key, Code::NotFound).await;
    drop((assigned, other, client, streams));
    stop(edge);
    lose(owners[slot].take().unwrap()).await;

    // Fresh edge connections make the outage a genuine opening disconnect.
    let edge = root
        .start(edge_command(&layout, Some(&spool)), START)
        .unwrap();
    let client = Client::new(&edge);
    let mut streams = Streams::new(&edge, None);
    streams.status(&key, Code::NotFound).await;
    streams.range(&key, Code::NotFound).await;
    miss(&client, &action_key).await;
    let failure = streams
        .upload(&key)
        .await
        .expect_err("offline shard must not acknowledge");
    assert_eq!(failure.code(), Code::Unavailable, "{failure:?}");
    client.stream(&control, 0, 0, Code::Ok).await;
    let fresh = Blob::new(&on_slot(healthy as u16, |n| {
        format!("healthy write during outage {n}").into_bytes()
    }));
    client.put(&[&fresh]).await;
    client.stream(&fresh, 0, 0, Code::Ok).await;
    Streams::new(owners[healthy].as_ref().unwrap(), Some(&cas_pins[healthy]))
        .status(&key, Code::NotFound)
        .await;
    assert_empty(&spool);
    drop((client, streams));
    stop(edge);

    for service in records {
        stop(service);
    }
    let records: [Service; 2] =
        std::array::from_fn(|slot| authority(&root, &layout, ac_ports[slot], &ac_dirs[slot]));
    let reopened = large_owner(&root, &cas_dirs[slot], cas_ports[slot]);
    let edge = root
        .start(edge_command(&layout, Some(&spool)), START)
        .unwrap();
    let mut streams = Streams::new(&edge, None);
    streams.status(&key, Code::Ok).await;
    streams.range(&key, Code::Ok).await;
    assert_eq!(
        Client::new(&edge).action(&action_key).await.unwrap(),
        action
    );
    assert_empty(&spool);
    drop(streams);
    stop(edge);
    stop(reopened);
    stop(owners[healthy].take().unwrap());
    for service in records {
        stop(service);
    }
    assert_empty(&spool);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_large_transfer_preserves_one_copy_and_recovers() {
    timeout(
        Duration::from_secs(150),
        exercise_large_transfer(STANDARD_LIMIT + 1),
    )
    .await
    .expect("bounded large disposable fixture");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "full 128 MiB transfer and recovery rehearsal"]
async fn disposable_large_transfer_at_128_mib() {
    timeout(
        Duration::from_secs(210),
        exercise_large_transfer(LARGE_LIMIT),
    )
    .await
    .expect("bounded maximum-size disposable fixture");
}

mod handoff {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fixed_large_handoff_keeps_exact_closure_after_owner_loss() {
        timeout(
            Duration::from_secs(90),
            large_handoff::exercise(STANDARD_LIMIT + 37, false),
        )
        .await
        .expect("bounded fixed large handoff fixture");
    }
}
