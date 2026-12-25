use super::*;

fn lookup_path(hash: &str) -> String {
    format!("/api/lookup?hash={hash}")
}

fn group(hash: &str) -> usize {
    // Fresh two-group placement alternates buckets. The first byte is the
    // low byte of the little-endian bucket, and so determines its parity.
    usize::from(u8::from_str_radix(&hash[..2], 16).unwrap() & 1)
}

async fn exact(address: SocketAddrV4, hash: &str, size: Option<i64>, copies: [Option<bool>; 3]) {
    let available = copies.map(|copy| copy.is_some());
    let response = get_json(address, &lookup_path(hash)).await;
    assert_eq!(
        response,
        json!({
            "generation": 1,
            "group": group(hash),
            "groups": 2,
            "hash": hash,
            "size": size,
            "copies": copies,
            "available": available,
            "complete": available.into_iter().all(|member| member),
        }),
        "{hash}"
    );
}

async fn lookup_html(address: SocketAddrV4, hash: &str, excluded: &[&Blob]) {
    let url = format!("/lookup?hash={hash}");
    let response = http::request(address, Method::GET, &url, &[]).await;
    assert_eq!(response.status, 200, "{url}: {}", response.body);
    assert!(
        response.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/html"),
        "{url}"
    );
    assert_eq!(response.headers["cache-control"], "no-store");
    assert!(response.body.contains(&hash[..12]), "{url}: hash missing");
    for blob in excluded {
        assert!(
            !response.body.contains(&blob.digest.hash[..12]),
            "{url}: leaked adjacent digest {}",
            blob.digest.hash
        );
    }
}

async fn assert_no_payload_reads(owners: &[[Service; 3]; 2]) {
    for owner in owners.iter().flatten() {
        let text = http::scrape(owner.ready.inventory.unwrap()).await;
        for family in [
            r#"forge_cache_batch_read_blobs_calls_total{outcome="ok"}"#,
            r#"forge_cache_batch_read_blobs_calls_total{outcome="error"}"#,
            r#"forge_cache_bytestream_reads_total{role="origin"}"#,
        ] {
            let expected = format!("{family} 0");
            assert_eq!(
                text.lines()
                    .filter(|line| line.starts_with(family))
                    .collect::<Vec<_>>(),
                [expected.as_str()],
                "lookup performed a payload read on {}",
                owner.ready.address,
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_lookup_is_exact_and_reports_unknown_copies() {
    timeout(Duration::from_secs(45), exercise_lookup())
        .await
        .expect("dashboard lookup topology deadline");
}

async fn exercise_lookup() {
    let root = TestRoot::new().unwrap();
    let mut owners: [[Service; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|slot| {
            let path = root.store(&format!("lookup-owner-{group}-{slot}")).unwrap();
            let mut command = root.owner(&path, 0);
            command
                .env("FORGE_PREFILL_SOURCE", "1")
                .env("FORGE_INVENTORY_PORT", "0")
                .env("TOKIO_WORKER_THREADS", "2");
            root.start(command, START)
                .expect("start lookup inventory owner")
        })
    });
    let ports = owners
        .each_ref()
        .map(|owners| owners.each_ref().map(|owner| owner.ready.address.port()));
    let path = root.store("lookup-router").unwrap();
    let mut command = root.router(&path, 0, &ports);
    command
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut router = root.start(command, START).expect("start lookup router");
    let address = router.ready.inventory.unwrap();
    let client = Client::connect_once(router.ready.address).await;

    let healthy_blob = Blob::new("healthy shard", b"lookup healthy shard 1");
    assert_eq!(group(&healthy_blob.digest.hash), 0);
    let mut candidates: Vec<_> = (0..512)
        .map(|index| Blob::new("lookup fixture", format!("lookup bytes {index}").as_bytes()))
        .filter(|blob| group(&blob.digest.hash) == 1)
        .collect();
    candidates.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    // More rows than a standard owner page precede the target. The next
    // hashes include an absent key and rows visible only on particular owners.
    let [target, unknown, hidden, neighbor, wrong_group] = &candidates[129..134] else {
        unreachable!()
    };
    for (slot, owner) in owners[1].iter().enumerate() {
        let direct = Client::connect(owner.ready.address).await;
        let mut seed: Vec<_> = candidates[..129].iter().collect();
        seed.push(neighbor);
        if slot < 2 {
            seed.push(target);
        }
        if slot == 1 {
            seed.push(hidden);
        }
        rpc(direct.put_batch(&seed)).await.unwrap();
    }
    for owner in &owners[0] {
        let direct = Client::connect(owner.ready.address).await;
        rpc(direct.put_batch(&[wrong_group])).await.unwrap();
    }
    rpc(client.put_batch(&[&healthy_blob])).await.unwrap();

    let hash = &target.digest.hash;
    let size = Some(target.digest.size_bytes);
    exact(address, hash, size, [Some(true), Some(true), Some(false)]).await;
    exact(
        address,
        &hidden.digest.hash,
        Some(hidden.digest.size_bytes),
        [Some(false), Some(true), Some(false)],
    )
    .await;
    for absent in [
        &unknown.digest.hash,
        &wrong_group.digest.hash,
        &"0".repeat(64),
        &"f".repeat(64),
    ] {
        exact(address, absent, None, [Some(false); 3]).await;
    }
    lookup_html(address, hash, &[hidden, neighbor, wrong_group]).await;
    for query in [
        String::new(),
        format!("hash={}", "A".repeat(64)),
        format!("hash={}", "0".repeat(63)),
        format!("hash={hash}&hash={hash}"),
    ] {
        let response =
            http::request(address, Method::GET, &format!("/api/lookup?{query}"), &[]).await;
        assert_eq!(response.status, 400, "invalid query {query}");
    }
    assert_no_payload_reads(&owners).await;

    stop(&mut owners[1][1]);
    exact(address, hash, size, [Some(true), None, Some(false)]).await;
    exact(
        address,
        &hidden.digest.hash,
        None,
        [Some(false), None, Some(false)],
    )
    .await;
    stop(&mut owners[1][0]);
    stop(&mut owners[1][2]);
    for path in [
        lookup_path(&wrong_group.digest.hash),
        format!("/lookup?hash={hash}"),
    ] {
        let unavailable = http::request(address, Method::GET, &path, &[]).await;
        assert_eq!(unavailable.status, 503, "{path}: {}", unavailable.body);
        if path.starts_with("/api/") {
            assert!(
                unavailable.body.is_empty(),
                "unanswered lookup exposed copy evidence"
            );
        }
    }

    // The other shard remains available to both the dashboard and REAPI.
    exact(
        address,
        &healthy_blob.digest.hash,
        Some(healthy_blob.digest.size_bytes),
        [Some(true); 3],
    )
    .await;
    client.verify_batch(&[(&healthy_blob, true)]).await;
    http::scrape(address).await;
    drop(client);
    stop(&mut router);
    for owner in &mut owners[0] {
        stop(owner);
    }
}
