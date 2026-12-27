//! Disposable edge RAM can serve resident bytes even when their owner is down.
use super::*;

fn cached_edge(root: &TestRoot, layout: &Path) -> Service {
    let mut start = command();
    start
        .arg("disposable-edge")
        .arg(layout)
        .arg("0")
        .env("FORGE_FRONTEND_RAM_BYTES", "65536")
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
        .env("FORGE_FRONTEND_RAM_COALESCE", "1");
    root.start(start, START)
        .expect("RAM-enabled disposable edge")
}

fn placed(slot: u16, label: &str) -> Blob {
    Blob::new(&on_slot(slot, |nonce| {
        format!("disposable edge {label} on shard {slot}, nonce {nonce}").into_bytes()
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_edge_ram_serves_resident_reads_during_owner_loss() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("disposable edge RAM fixture deadline");
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas: [lost, surviving],
        actions,
        ..
    } = start_shards();
    let batch_fill = placed(0, "completed by batch");
    let stream_fill = placed(0, "completed by stream");
    let duplicate = placed(0, "duplicate positions in one batch");
    let partial = placed(0, "partial reads only");
    let write_only = placed(0, "repeated writes only");
    let status_only = placed(0, "upload status only");
    let healthy = placed(1, "healthy owner");
    // Both actions use the same live action shard, but depend on different
    // CAS shards. Seed with a separate edge to isolate the read admissions.
    let seed = edge(&root, &layout);
    let writer = Client::new(&seed);
    writer
        .put(&[
            &batch_fill,
            &stream_fill,
            &duplicate,
            &partial,
            &status_only,
            &healthy,
        ])
        .await;
    let affected_key = digest(&on_slot(0, |n| format!("affected action {n}").into_bytes()));
    let healthy_key = digest(&on_slot(0, |n| format!("healthy action {n}").into_bytes()));
    let affected_action = action_result(&[&batch_fill], None);
    let healthy_action = action_result(&[&healthy], None);
    for (key, expected) in [
        (&affected_key, &affected_action),
        (&healthy_key, &healthy_action),
    ] {
        assert_eq!(
            writer.update(key, expected).await.as_ref().unwrap(),
            expected
        );
        assert_eq!(writer.action(key).await.as_ref().unwrap(), expected);
    }
    drop(writer);
    stop(seed);

    let hot = cached_edge(&root, &layout);
    let warm = Client::new(&hot);
    for _ in 0..2 {
        warm.put(&[&write_only]).await;
        warm.complete(&status_only).await;
    }

    // Each hot key gets exactly two verified observations via different
    // APIs. The other requests must leave their bytes unadmitted.
    warm.stream(&batch_fill, 0, 0, Code::Ok).await;
    warm.read(
        &[&batch_fill, &stream_fill, &duplicate, &duplicate],
        &[Code::Ok; 4],
    )
    .await;
    warm.stream(&stream_fill, 0, 0, Code::Ok).await;
    for _ in 0..2 {
        warm.stream(&partial, 17, 19, Code::Ok).await;
    }
    Client::new(&surviving)
        .read(
            &[&batch_fill, &stream_fill, &healthy],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;
    drop(warm);
    lose(lost).await;

    // A new client can use its edge's resident bytes. Resolve any retiring
    // upstream connection before asserting exact outage statuses.
    let warm = Client::new(&hot);
    warm.stream(&batch_fill, 17, 19, Code::Ok).await;
    warm.stream(&stream_fill, 0, 0, Code::Ok).await;
    warm.ready_for(&[&batch_fill, &healthy], &[&batch_fill])
        .await;
    warm.read(
        &[
            &duplicate,
            &healthy,
            &stream_fill,
            &partial,
            &batch_fill,
            &write_only,
            &status_only,
        ],
        &[
            Code::NotFound,
            Code::Ok,
            Code::Ok,
            Code::NotFound,
            Code::Ok,
            Code::NotFound,
            Code::NotFound,
        ],
    )
    .await;
    warm.stream(&partial, 17, 19, Code::NotFound).await;
    warm.missing(
        &[&batch_fill, &stream_fill, &healthy],
        &[&batch_fill, &stream_fill],
    )
    .await;
    assert_eq!(
        warm.query(&batch_fill).await.unwrap_err().code(),
        Code::NotFound
    );
    miss(&warm, &affected_key).await;
    assert_eq!(
        warm.update(&affected_key, &affected_action)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    warm.write(&[&batch_fill], &[Code::Unavailable])
        .await
        .unwrap();
    assert_eq!(warm.action(&healthy_key).await.unwrap(), healthy_action);
    warm.read(&[&batch_fill, &stream_fill], &[Code::Ok; 2])
        .await;

    let cold = cached_edge(&root, &layout);
    let client = Client::new(&cold);
    client.stream(&batch_fill, 17, 19, Code::NotFound).await;
    client
        .read(&[&stream_fill, &healthy], &[Code::NotFound, Code::Ok])
        .await;
    assert_eq!(client.action(&healthy_key).await.unwrap(), healthy_action);

    drop((warm, client));
    for service in [cold, hot, surviving].into_iter().chain(actions) {
        stop(service);
    }
}
