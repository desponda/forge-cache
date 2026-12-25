use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_capacity_reports_pinned_quota_and_partial_owner_loss() {
    timeout(Duration::from_secs(60), exercise())
        .await
        .expect("capacity dashboard fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let mut owners: [[Service; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|slot| {
            let path = root.store(&format!("owner-{group}-{slot}")).unwrap();
            let mut command = root.owner(&path, 0);
            command
                .env("TOKIO_WORKER_THREADS", "2")
                .env("FORGE_PREFILL_SOURCE", "1")
                .env("FORGE_MAX_BYTES", ((group + 1) * 1024).to_string())
                .env("FORGE_MAX_OBJECTS", "8")
                .env("FORGE_MAX_PARTS", "16");
            root.start(command, START)
                .expect("start capacity fixture owner")
        })
    });
    let ports = owners
        .each_ref()
        .map(|group| group.each_ref().map(|owner| owner.ready.address.port()));
    let mut disabled = root.router(&root.store("without-dashboard").unwrap(), 0, &ports);
    disabled
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut disabled = root.start(disabled, START).unwrap();
    for path in ["/capacity", "/api/capacity"] {
        let reply = http::request(disabled.ready.inventory.unwrap(), Method::GET, path, &[]).await;
        assert_eq!(reply.status, 404, "{path}");
    }
    stop(&mut disabled);

    let mut enabled = root.router(&root.store("dashboard").unwrap(), 0, &ports);
    enabled
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    let mut router = root
        .start(enabled, START)
        .expect("start capacity dashboard");
    let address = router.ready.inventory.unwrap();
    let overview = http::request(address, Method::GET, "/", &[]).await;
    assert_eq!(overview.status, 200);
    assert!(overview.body.contains("href=\"/capacity\""));
    assert!(!overview.body.contains("Group quota headroom"));
    for (method, path, code) in [
        (Method::GET, "/api/capacity?group=0", 400),
        (Method::GET, "/capacity?", 400),
        (Method::POST, "/api/capacity", 405),
    ] {
        let reply = http::request(address, method, path, &[]).await;
        assert_eq!(reply.status, code, "{path}");
        assert!(reply.body.is_empty());
    }

    let cold = get_json(address, "/api/capacity").await;
    assert_eq!(cold["generation"], 1);
    assert_eq!(cold["complete"], true);
    assert_eq!(cold["groups"].as_array().unwrap().len(), 2);
    assert_eq!(
        cold["groups"][0]["quota_headroom"],
        json!({"bytes":"1024", "objects":"8", "parts":"16"})
    );

    let blob = Blob::new("capacity owner-only fixture", b"owner-only payload");
    let client = Client::connect(owners[0][1].ready.address).await;
    rpc(client.put_batch(&[&blob])).await.unwrap();
    let other = Blob::new(
        "second capacity shard",
        b"different size in the second shard",
    );
    let second_client = Client::connect(owners[1][0].ready.address).await;
    rpc(second_client.put_batch(&[&other])).await.unwrap();
    let page = get_json(address, "/api/capacity").await;
    assert_eq!(page["generation"], 1);
    assert_eq!(page["complete"], true);
    let groups = page["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2);
    let group = &groups[0];
    assert_eq!(group["group"], 0);
    let rows = group["owners"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    let usage = blob.data.len();
    for (slot, row) in rows.iter().enumerate() {
        assert_eq!(row["slot"], slot);
        assert_eq!(row["status"], "ok");
        let used = if slot == 1 { usage } else { 0 };
        assert_eq!(
            row["capacity"]["bytes"],
            json!({
                "limit": "1024", "used": used.to_string(), "remaining": (1024-used).to_string()
            })
        );
        assert_eq!(
            row["capacity"].get("indexed_chunk_bytes"),
            Some(&Value::Null)
        );
        assert_eq!(row["capacity"]["payload_file_bytes"], used.to_string());
    }
    assert_eq!(
        group["quota_headroom"],
        json!({
            "bytes": (1024-usage).to_string(), "objects": "7", "parts": "15"
        })
    );
    let second_group = &groups[1];
    assert_eq!(second_group["group"], 1);
    assert_eq!(
        cold["groups"][1]["quota_headroom"],
        json!({
            "bytes": "2048", "objects": "8", "parts": "16"
        })
    );
    assert_eq!(
        second_group["quota_headroom"],
        json!({
            "bytes": (2048 - other.data.len()).to_string(), "objects": "7", "parts": "15"
        })
    );
    let second_rows = second_group["owners"].as_array().unwrap();
    assert_eq!(second_rows.len(), 3);
    for (slot, row) in second_rows.iter().enumerate() {
        assert_eq!(row["slot"], slot);
        assert_eq!(row["status"], "ok");
        let used = if slot == 0 { other.data.len() } else { 0 };
        assert_eq!(
            row["capacity"]["bytes"],
            json!({
                "limit": "2048", "used": used.to_string(), "remaining": (2048-used).to_string()
            })
        );
        assert_eq!(row["capacity"]["payload_file_bytes"], used.to_string());
    }
    let html = http::request(address, Method::GET, "/capacity", &[]).await;
    assert_eq!(html.status, 200);
    assert!(html.body.contains("href=\"/api/capacity\""));
    assert!(html.body.contains("Group quota headroom"));
    assert!(html.body.contains(&format!("{usage} / 1024")));
    assert!(!html.body.contains(&blob.digest.hash));

    stop(&mut owners[0][2]);
    let partial = get_json(address, "/api/capacity").await;
    assert_eq!(partial["generation"], 1);
    assert_eq!(partial["complete"], false);
    assert_eq!(partial["groups"].as_array().unwrap().len(), 2);
    // A later, healthy group cannot replace the failed group or promote the
    // whole snapshot to complete. The second group's independent sample stays.
    let observed_second = &partial["groups"][1];
    assert_eq!(observed_second["group"], 1);
    assert_eq!(
        observed_second["quota_headroom"],
        second_group["quota_headroom"]
    );
    let observed_rows = observed_second["owners"].as_array().unwrap();
    assert_eq!(observed_rows.len(), 3);
    for (slot, row) in observed_rows.iter().enumerate() {
        assert_eq!(row["slot"], slot);
        assert_eq!(row["status"], "ok");
        assert_eq!(
            row["capacity"]["bytes"],
            second_rows[slot]["capacity"]["bytes"]
        );
    }
    assert_eq!(
        partial["groups"][0].get("quota_headroom"),
        Some(&Value::Null)
    );
    let partial_rows = partial["groups"][0]["owners"].as_array().unwrap();
    assert_eq!(partial_rows.len(), 3);
    for slot in [0, 1] {
        assert_eq!(partial_rows[slot]["status"], "ok");
        assert_eq!(
            partial_rows[slot]["capacity"]["bytes"],
            rows[slot]["capacity"]["bytes"]
        );
    }
    assert_eq!(partial_rows[2]["slot"], 2);
    assert!(matches!(
        partial_rows[2]["status"].as_str(),
        Some("transport_error" | "rpc_error" | "timeout")
    ));
    assert_eq!(partial_rows[2].get("capacity"), Some(&Value::Null));
    let html = http::request(address, Method::GET, "/capacity", &[]).await;
    assert_eq!(html.status, 200);
    assert!(html.body.contains("Partial observation"));
    assert!(html.body.contains("Group quota headroom is unknown."));
    assert!(html.body.contains("Shard 1"));
    assert!(html.body.contains(&format!("{} / 2048", other.data.len())));

    client.verify_batch(&[(&blob, true)]).await;
    second_client
        .verify_batch(&[(&other, true), (&blob, false)])
        .await;
    Client::connect(owners[0][0].ready.address)
        .await
        .verify_batch(&[(&blob, false)])
        .await;
    stop(&mut router);
    let [first, second] = &mut owners;
    for owner in first[..2].iter_mut().chain(second) {
        stop(owner);
    }
}
