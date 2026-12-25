use super::*;
use std::fs;
use wire_client::{action_result, digest};

#[allow(dead_code)]
#[path = "../telemetry/http.rs"]
mod metrics;

fn repair(root: &TestRoot, actions: &Path, blob: &Blob) -> Output {
    let id = digest(&blob.data);
    output(
        command(root)
            .arg("repair")
            .arg(actions)
            .arg(id.hash)
            .arg(id.size_bytes.to_string()),
    )
}

fn rebuild(root: &TestRoot, actions: &Path, port: u16, sources: [&Path; 2], dest: &Path) -> Output {
    output(
        command(root)
            .arg("rebuild")
            .arg(actions)
            .arg(port.to_string())
            .args(sources)
            .arg(dest),
    )
}

fn segment(path: &Path) -> Vec<u8> {
    let file = path.join("payload.v1.seg");
    assert!(file.metadata().unwrap().len() <= 8 << 20);
    fs::read(file).unwrap()
}

fn corrupt(path: &Path, prefixes: &[&[u8]]) -> Vec<u8> {
    let mut bytes = segment(path);
    for prefix in prefixes {
        let offset = bytes
            .windows(prefix.len())
            .position(|window| window == *prefix)
            .expect("independently located plaintext in stopped segment");
        bytes[offset] ^= 1;
    }
    fs::write(path.join("payload.v1.seg"), &bytes).unwrap();
    bytes
}

async fn retry_refusal(client: &Client, blob: &Blob) {
    if let Err(error) = client.write(&[blob], &[Code::Unavailable]).await {
        assert_eq!(error.code(), Code::Unavailable, "{error}");
    }
}

async fn assert_placement(owners: &[Option<Service>; 6], items: &[(&Blob, usize)], large: &Blob) {
    let small: Vec<_> = items.iter().map(|&(blob, _)| blob).collect();
    let mut requested = small.clone();
    requested.push(large);
    for (i, owner) in owners.iter().enumerate() {
        let group = i / 3;
        let mut missing = Vec::new();
        let mut codes = Vec::new();
        for &(blob, expected_group) in items {
            if group == expected_group {
                codes.push(Code::Ok);
            } else {
                codes.push(Code::NotFound);
                missing.push(blob);
            }
        }
        if group == 0 {
            missing.push(large);
        }
        let client = Client::new(owner.as_ref().unwrap());
        client.missing(&requested, &missing).await;
        client.read(&small, &codes).await;
        if group == 1 {
            client.stream(large, 0, 0, Code::Ok).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_clusters_distinguish_readable_from_fully_replicated() {
    run_case(strict_cluster()).await;
}

async fn strict_cluster() {
    let root = TestRoot::new().unwrap();
    let paths: [_; 6] = dirs(&root, "owner");
    let mut owners = paths
        .each_ref()
        .map(|path| Some(start(&root, root.owner(path, 0))));
    let [a, b, c, d, e, f] = owners.each_ref().map(|owner| port(owner.as_ref().unwrap()));
    let ports = [a, b, c, d, e, f];
    let groups = [[a, b, c], [d, e, f]];
    let actions = root.store("actions").unwrap();
    let mut route = router(&root, &actions, 0, &groups);
    let router_port = port(&route);
    let mut client = Client::new(&route);
    let [left, right, partial, absent, retry, delta] = [
        b"left".as_slice(),
        b"right",
        b"partial",
        b"missing",
        b"two",
        b"delta",
    ]
    .map(Blob::new);
    let large = Blob::artifact();
    for (item, group) in [
        (&left, 0),
        (&right, 1),
        (&partial, 0),
        (&absent, 1),
        (&retry, 1),
        (&delta, 1),
        (&large, 1),
    ] {
        assert_eq!(
            u8::from_str_radix(&digest(&item.data).hash[..2], 16).unwrap() % 2,
            group
        );
    }
    let direct =
        |index: usize, owners: &[Option<Service>; 6]| Client::new(owners[index].as_ref().unwrap());

    for i in 0..6 {
        direct(i, &owners).missing(&[&partial], &[&partial]).await;
    }
    for i in 0..2 {
        direct(i, &owners).put(&[&partial]).await;
    }
    client.missing(&[&partial], &[&partial]).await;
    client.read(&[&partial], &[Code::Ok]).await;
    assert_eq!(success(repair(&root, &actions, &partial)), "repaired=1\n");
    assert_eq!(success(repair(&root, &actions, &partial)), "repaired=0\n");
    for i in 0..3 {
        direct(i, &owners).read(&[&partial], &[Code::Ok]).await;
    }
    client.missing(&[&partial], &[]).await;
    refused(repair(&root, &actions, &absent), "repair without a source");
    for i in 3..6 {
        direct(i, &owners).read(&[&absent], &[Code::NotFound]).await;
    }

    let bad = absent.with_wrong_bytes();
    client
        .write(
            &[&right, &bad, &left, &right, &partial],
            &[
                Code::Ok,
                Code::InvalidArgument,
                Code::Ok,
                Code::Ok,
                Code::Ok,
            ],
        )
        .await
        .unwrap();
    client
        .read(
            &[&left, &absent, &right, &left, &partial],
            &[Code::Ok, Code::NotFound, Code::Ok, Code::Ok, Code::Ok],
        )
        .await;
    client.read_with_bad_digest(&right, &left).await;
    client
        .missing(&[&right, &absent, &left, &partial], &[&absent])
        .await;
    let action = digest(b"compile");
    let result = action_result(&[&left, &right], None);
    let overwrite = action_result(&[], Some(&right));
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    assert_eq!(client.action(&action).await.unwrap(), result);

    refusal(client.query(&large).await, Code::NotFound);
    assert_eq!(
        direct(3, &owners).upload(&large).await.unwrap(),
        large.data.len() as i64
    );
    refusal(client.query(&large).await, Code::NotFound);
    assert_eq!(
        client.upload(&large).await.unwrap(),
        large.data.len() as i64
    );
    client.complete(&large).await;
    for (offset, limit) in [(0, 0), (65533, 262151), (large.data.len() - 7, 64)] {
        client.stream(&large, offset, limit, Code::Ok).await;
    }
    let placed = [(&left, 0), (&right, 1), (&partial, 0), (&retry, 1)];
    assert_placement(&owners, &placed[..3], &large).await;

    stop(owners[3].take().unwrap());
    client.read(&[&right, &left, &right], &[Code::Ok; 3]).await;
    client.stream(&large, 65533, 262151, Code::Ok).await;
    assert_eq!(client.action(&action).await.unwrap(), result);
    refusal(client.find(&[&right]).await, Code::Unavailable);
    refusal(client.query(&large).await, Code::Unavailable);
    refusal(client.update(&action, &overwrite).await, Code::Unavailable);
    assert_eq!(client.action(&action).await.unwrap(), result);
    refusal(client.upload(&large).await, Code::Unavailable);
    retry_refusal(&client, &retry).await;
    owners[3] = Some(start(&root, root.owner(&paths[3], d)));
    direct(3, &owners)
        .missing(&[&right, &retry], &[&retry])
        .await;
    client.ready_for(&[&right, &retry], &[&retry]).await;
    client.put(&[&retry]).await;
    assert_placement(&owners, &placed, &large).await;

    stop(owners[5].take().unwrap());
    refusal(
        client.write(&[&delta], &[Code::Unavailable]).await,
        Code::Unavailable,
    );
    for i in 3..5 {
        direct(i, &owners).read(&[&delta], &[Code::Ok]).await;
    }
    owners[5] = Some(start(&root, root.owner(&paths[5], f)));
    direct(5, &owners).read(&[&delta], &[Code::NotFound]).await;
    client.ready_for(&[&right], &[]).await;
    client.read(&[&delta], &[Code::Ok]).await;
    client.missing(&[&delta], &[&delta]).await;
    refusal(
        client
            .update(&action, &action_result(&[], Some(&delta)))
            .await,
        Code::FailedPrecondition,
    );
    assert_eq!(client.action(&action).await.unwrap(), result);
    client.put(&[&delta]).await;
    client.missing(&[&delta], &[]).await;
    for i in 3..6 {
        direct(i, &owners).read(&[&delta], &[Code::Ok]).await;
    }

    // The replacement must recover distinct partial objects from both survivors.
    let [west, east, probe] = [b"withdrawn".as_slice(), b"east", b"new"].map(Blob::new);
    for item in [&west, &east, &probe] {
        let id = digest(&item.data);
        assert_eq!(u8::from_str_radix(&id.hash[..2], 16).unwrap() % 2, 1);
    }
    stop(owners[3].take().unwrap());
    stop(route);
    route = router(&root, &actions, router_port, &groups);
    client = Client::new(&route);
    client.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(client.action(&action).await.unwrap(), result);
    stop(route);

    let wrong = root.store("unrecognized-volume").unwrap();
    owners[3] = Some(start(&root, root.owner(&wrong, d)));
    route = router(&root, &actions, router_port, &groups);
    client = Client::new(&route);
    refusal(
        client.write(&[&probe], &[Code::Unavailable]).await,
        Code::Unavailable,
    );
    direct(3, &owners).read(&[&probe], &[Code::NotFound]).await;
    client.read(&[&right], &[Code::Ok]).await;
    client.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(client.action(&action).await.unwrap(), result);
    stop(owners[3].take().unwrap());
    stop(route);
    route = router(&root, &actions, router_port, &groups);
    client = Client::new(&route);
    client.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(client.action(&action).await.unwrap(), result);
    direct(4, &owners).put(&[&west]).await;
    direct(5, &owners).put(&[&east]).await;
    let replacement = root.store("replacement").unwrap();
    let sources = [&*paths[5], &*paths[4]];
    let membership = actions.join("members.v1");
    let original = fs::read(&membership).unwrap();
    stop(owners[4].take().unwrap());
    stop(owners[5].take().unwrap());
    refused(
        rebuild(
            &root,
            &actions,
            d,
            sources,
            &root.store("locked-actions").unwrap(),
        ),
        "locked action authority",
    );
    stop(route);
    owners[4] = Some(start(&root, root.owner(&paths[4], e)));
    refused(
        rebuild(
            &root,
            &actions,
            d,
            sources,
            &root.store("locked-source").unwrap(),
        ),
        "locked survivor",
    );
    stop(owners[4].take().unwrap());
    refused(
        rebuild(
            &root,
            &actions,
            d,
            [&paths[3], &paths[5]],
            &root.store("wrong-source").unwrap(),
        ),
        "wrong survivor",
    );
    assert_eq!(fs::read(&membership).unwrap(), original);
    for i in 3..6 {
        owners[i] = Some(start(&root, root.owner(&paths[i], ports[i])));
    }
    route = router(&root, &actions, router_port, &groups);
    client = Client::new(&route);
    client
        .missing(&[&right, &west, &east], &[&west, &east])
        .await;
    assert_eq!(client.action(&action).await.unwrap(), result);
    stop(route);
    for member in &mut owners[3..] {
        stop(member.take().unwrap());
    }
    assert_eq!(
        success(rebuild(&root, &actions, d, sources, &replacement)),
        "generation=2 rebuilt=6\n"
    );

    owners[3] = Some(start(&root, root.owner(&paths[3], d)));
    for i in 4..6 {
        owners[i] = Some(start(&root, root.owner(&paths[i], ports[i])));
    }
    route = router(&root, &actions, router_port, &groups);
    client = Client::new(&route);
    refusal(
        client.write(&[&probe], &[Code::Unavailable]).await,
        Code::Unavailable,
    );
    direct(3, &owners).read(&[&probe], &[Code::NotFound]).await;
    client.read(&[&right], &[Code::Ok]).await;
    client.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(client.action(&action).await.unwrap(), result);
    stop(owners[3].take().unwrap());
    stop(route);

    owners[3] = Some(start(&root, root.owner(&replacement, d)));
    direct(3, &owners)
        .read(&[&right, &retry, &delta, &west, &east], &[Code::Ok; 5])
        .await;
    direct(3, &owners).stream(&large, 0, 0, Code::Ok).await;
    route = router(&root, &actions, router_port, &groups);
    client = Client::new(&route);
    client
        .missing(&[&right, &west, &east], &[&west, &east])
        .await;
    client.put(&[&west, &east, &probe]).await;
    client.missing(&[&west, &east, &probe], &[]).await;
    for i in 3..6 {
        direct(i, &owners)
            .read(&[&west, &east, &probe], &[Code::Ok; 3])
            .await;
        stop(owners[i].take().unwrap());
        let path = if i == 3 { &replacement } else { &paths[i] };
        let damaged = corrupt(path, &[&right.data, &large.data[..64]]);
        owners[i] = Some(start(&root, root.owner(path, ports[i])));
        direct(i, &owners).read(&[&right], &[Code::DataLoss]).await;
        direct(i, &owners)
            .stream(&large, 0, 0, Code::DataLoss)
            .await;
        client.ready_for(&[&retry], &[]).await;
        if i != 4 {
            refused(repair(&root, &actions, &right), "corrupt small replica");
            refused(repair(&root, &actions, &large), "corrupt streamed replica");
            assert!(
                segment(path) == damaged,
                "repair modified a corrupt replica"
            );
        }
        if i < 5 {
            client.read(&[&left, &right], &[Code::Ok; 2]).await;
            client.stream(&large, 0, 0, Code::Ok).await;
            assert_eq!(client.action(&action).await.unwrap(), result);
        }
    }
    client
        .read(&[&right, &left], &[Code::DataLoss, Code::Ok])
        .await;
    refusal(client.action(&action).await, Code::DataLoss);
    client.stream(&large, 512, 32, Code::DataLoss).await;
    stop(route);
    for owner in owners.into_iter().flatten() {
        stop(owner);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_stream_status_requires_repair_debt_even_with_two_acks() {
    run_case(two_ack_recovery()).await;
}

async fn two_ack_recovery() {
    let root = TestRoot::new().unwrap();
    let paths: [_; 3] = dirs(&root, "owner");
    let mut owners = paths
        .each_ref()
        .map(|path| Some(start(&root, root.owner(path, 0))));
    let ports = owners.each_ref().map(|owner| port(owner.as_ref().unwrap()));
    let actions = root.store("actions").unwrap();
    let start_router = |port| {
        let mut cmd = root.router(&actions, port, &[ports]);
        cmd.env("FORGE_MIRROR_ACKS", "2");
        start(&root, cmd)
    };
    let mut route = start_router(0);
    let router_port = port(&route);
    let client = Client::new(&route);
    let left = Blob::new(b"left");
    let right = Blob::new(b"right");
    let large = Blob::artifact();
    let retry = Blob::new(b"two");
    let committed = [&left, &right, &large];
    let key = digest(b"streamed action");
    let action = action_result(&committed, None);

    stop(owners[0].take().unwrap());
    client.put(&[&left, &right, &left]).await;
    for owner in owners[1..].iter().flatten() {
        let direct = Client::new(owner);
        assert_eq!(
            direct.upload(&large).await.unwrap(),
            large.data.len() as i64
        );
        direct.complete(&large).await;
        direct.stream(&large, 0, 0, Code::Ok).await;
    }
    refusal(client.query(&large).await, Code::NotFound);
    assert_eq!(
        client.upload(&large).await.unwrap(),
        large.data.len() as i64
    );
    client.complete(&large).await;
    client.missing(&committed, &[]).await;
    assert_eq!(client.update(&key, &action).await.unwrap(), action);
    assert_eq!(client.action(&key).await.unwrap(), action);
    for owner in owners[1..].iter().flatten() {
        Client::new(owner)
            .read(&[&left, &right], &[Code::Ok; 2])
            .await;
    }

    stop(owners[1].take().unwrap());
    retry_refusal(&client, &retry).await;
    refusal(client.upload(&large).await, Code::Unavailable);
    refusal(client.query(&large).await, Code::Unavailable);
    refusal(client.find(&committed).await, Code::Unavailable);
    client.read(&[&left, &right], &[Code::Ok; 2]).await;
    client.stream(&large, 0, 0, Code::Ok).await;

    // No routed request drives recovery before the returning owner is verified.
    stop(route);
    owners[1] = Some(start(&root, root.owner(&paths[1], ports[1])));
    route = start_router(router_port);
    owners[0] = Some(start(&root, root.owner(&paths[0], ports[0])));
    let returned = Client::new(owners[0].as_ref().unwrap());
    let committed_ids = committed.map(|item| digest(&item.data));
    let until = tokio::time::Instant::now() + Duration::from_secs(30);
    tokio::time::timeout_at(until, async {
        loop {
            let missing = returned.find(&committed).await.unwrap();
            if missing.is_empty() {
                break;
            }
            // A partial reply may contain only a subset, in request order.
            let mut ids = committed_ids.iter();
            assert!(
                missing.iter().all(|id| ids.any(|expected| expected == id)),
                "{missing:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("automatic repair deadline");
    returned.read(&[&left, &right], &[Code::Ok; 2]).await;
    returned.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(Client::new(&route).action(&key).await.unwrap(), action);
    stop(route);
    for owner in owners.into_iter().flatten() {
        stop(owner);
    }
}

async fn counts(owners: &[Option<Service>; 3], name: &str) -> [u64; 3] {
    let dashboards = owners
        .each_ref()
        .map(|owner| owner.as_ref().unwrap().ready.inventory.unwrap());
    let (a, b, c) = tokio::join!(
        metrics::scrape(dashboards[0]),
        metrics::scrape(dashboards[1]),
        metrics::scrape(dashboards[2])
    );
    [a, b, c].map(|body| {
        body.lines()
            .find_map(|line| {
                let (key, value) = line.split_once(' ')?;
                (key == name).then(|| value.parse().unwrap())
            })
            .unwrap_or_else(|| panic!("missing counter {name}"))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mirror_reads_rotate_one_owner_per_request_and_preserve_corruption() {
    run_case(rotation()).await;
}

async fn rotation() {
    let root = TestRoot::new().unwrap();
    let paths: [_; 3] = dirs(&root, "owner");
    let mut owners = paths.each_ref().map(|path| {
        let mut cmd = root.owner(path, 0);
        cmd.env("FORGE_INVENTORY_PORT", "0");
        Some(start(&root, cmd))
    });
    let ports = owners.each_ref().map(|owner| port(owner.as_ref().unwrap()));
    let route = router(&root, &root.store("actions").unwrap(), 0, &[ports]);
    let client = Client::new(&route);
    let full = Blob::new(b"replicated");
    let lone = Blob::new(b"only on owner three");
    client.put(&[&full]).await;
    for (streaming, counter) in [
        (
            false,
            "forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"}",
        ),
        (true, "forge_cache_bytestream_reads_total{role=\"origin\"}"),
    ] {
        let mut previous = counts(&owners, counter).await;
        let mut order = [0; 6];
        for slot in &mut order {
            if streaming {
                client.stream(&full, 0, 0, Code::Ok).await;
            } else {
                client.read(&[&full], &[Code::Ok]).await;
            }
            let current = counts(&owners, counter).await;
            let delta =
                std::array::from_fn::<_, 3, _>(|i| current[i].checked_sub(previous[i]).unwrap());
            *slot = delta
                .iter()
                .position(|count| *count == 1)
                .expect("exactly one owner read");
            assert_eq!(delta.iter().sum::<u64>(), 1);
            previous = current;
        }
        assert_eq!(order[..3], order[3..]);
        order[..3].sort_unstable();
        assert_eq!(order[..3], [0, 1, 2]);
    }

    Client::new(owners[2].as_ref().unwrap()).put(&[&lone]).await;
    stop(owners[0].take().unwrap());
    for _ in 0..3 {
        client.read(&[&lone], &[Code::Ok]).await;
        client.stream(&lone, 0, 0, Code::Ok).await;
    }
    owners[0] = Some(start(&root, root.owner(&paths[0], ports[0])));
    stop(owners[2].take().unwrap());
    corrupt(&paths[2], &[&lone.data]);
    owners[2] = Some(start(&root, root.owner(&paths[2], ports[2])));
    client.ready_for(&[&full], &[]).await;
    for _ in 0..3 {
        client.read(&[&lone], &[Code::DataLoss]).await;
        client.stream(&lone, 0, 0, Code::DataLoss).await;
    }
    stop(route);
    for owner in owners.into_iter().flatten() {
        stop(owner);
    }
}
