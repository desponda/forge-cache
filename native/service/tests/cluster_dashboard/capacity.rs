use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_capacity_reports_pinned_quota_and_partial_owner_loss() {
    timeout(Duration::from_secs(40), exercise())
        .await
        .expect("capacity dashboard fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let mut owners: [Service; 3] = std::array::from_fn(|slot| {
        let path = root.store(&format!("owner-{slot}")).unwrap();
        let mut command = root.owner(&path, 0);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("FORGE_MAX_BYTES", "1024")
            .env("FORGE_MAX_OBJECTS", "8")
            .env("FORGE_MAX_PARTS", "16");
        root.start(command, START)
            .expect("start capacity fixture owner")
    });
    let ports = [owners.each_ref().map(|owner| owner.ready.address.port())];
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
    assert_eq!(cold["complete"], true);
    assert_eq!(
        cold["groups"][0]["quota_headroom"],
        json!({"bytes":"1024", "objects":"8", "parts":"16"})
    );

    let blob = Blob::new("capacity owner-only fixture", b"owner-only payload");
    let client = Client::connect(owners[1].ready.address).await;
    rpc(client.put_batch(&[&blob])).await.unwrap();
    let page = get_json(address, "/api/capacity").await;
    assert_eq!(page["generation"], 1);
    assert_eq!(page["complete"], true);
    let groups = page["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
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
    }
    assert_eq!(
        group["quota_headroom"],
        json!({
            "bytes": (1024-usage).to_string(), "objects": "7", "parts": "15"
        })
    );
    let html = http::request(address, Method::GET, "/capacity", &[]).await;
    assert_eq!(html.status, 200);
    assert!(html.body.contains("href=\"/api/capacity\""));
    assert!(html.body.contains("Group quota headroom"));
    assert!(html.body.contains(&format!("{usage} / 1024")));
    assert!(!html.body.contains(&blob.digest.hash));

    stop(&mut owners[2]);
    let partial = get_json(address, "/api/capacity").await;
    assert_eq!(partial["generation"], 1);
    assert_eq!(partial["complete"], false);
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

    client.verify_batch(&[(&blob, true)]).await;
    Client::connect(owners[0].ready.address)
        .await
        .verify_batch(&[(&blob, false)])
        .await;
    stop(&mut router);
    for owner in &mut owners[..2] {
        stop(owner);
    }
}
