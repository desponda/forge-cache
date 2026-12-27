//! Refused action mutations must leave no durable record even when the
//! missing dependency can still be downloaded from edge RAM.
use super::*;

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_dirs,
        action_dirs,
        cas_ports,
        action_ports,
        cas: [lost, survivor],
        actions: [authority_zero, authority_one],
        ..
    } = start_shards();
    let mut start = command();
    start
        .arg("disposable-edge")
        .arg(&layout)
        .arg("0")
        .env("FORGE_FRONTEND_RAM_BYTES", "65536")
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit");
    let hot = root.start(start, START).expect("RAM-enabled edge");
    let client = Client::new(&hot);
    let resident = Blob::new(&on_slot(0, |n| {
        format!("resident dependency {n}").into_bytes()
    }));
    let healthy = Blob::new(&on_slot(1, |n| {
        format!("surviving dependency {n}").into_bytes()
    }));
    let [existing, fresh] = ["existing", "fresh"]
        .map(|label| digest(&on_slot(0, |n| format!("{label} action {n}").into_bytes())));
    let original = action_result(&[&healthy], None);
    let replacement = action_result(&[&resident], None);

    client.put(&[&resident, &healthy]).await;
    assert_eq!(client.update(&existing, &original).await.unwrap(), original);
    miss(&client, &fresh).await;
    for _ in 0..2 {
        client.stream(&resident, 0, 0, Code::Ok).await;
    }
    lose(lost).await;
    client.ready_for(&[&resident], &[&resident]).await;
    client.stream(&resident, 0, 0, Code::Ok).await;
    for key in [&existing, &fresh] {
        assert_eq!(
            client.update(key, &replacement).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    assert_eq!(client.action(&existing).await.unwrap(), original);

    drop(client);
    stop(hot);
    stop(authority_zero);

    // Recover the exact data before querying again. An erroneously saved
    // record can now pass dependency verification, exposing the mutation.
    let recovered = owner(&root, &cas_dirs[0], cas_ports[0]);
    let authority_zero = authority(&root, &layout, action_ports[0], &action_dirs[0]);
    let cold = edge(&root, &layout);
    let client = Client::new(&cold);
    client.stream(&resident, 0, 0, Code::Ok).await;
    assert_eq!(client.action(&existing).await.unwrap(), original);
    miss(&client, &fresh).await;

    drop(client);
    for service in [cold, authority_zero, authority_one, recovered, survivor] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_hot_edge_action_mutations_leave_no_durable_record() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("RAM owner-loss publication fixture deadline");
}
