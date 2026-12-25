use super::*;
use std::{
    fs::{self, File},
    io::Read,
};
use tokio::time::{sleep, timeout_at};

fn shard(item: &Blob) -> usize {
    usize::from(u8::from_str_radix(&item.digest.hash[..2], 16).unwrap() % 2)
}

fn on_shard(label: &str, group: usize) -> Blob {
    (0..64)
        .map(|salt| Blob::new(format!("{label}-{salt}").into_bytes()))
        .find(|item| shard(item) == group)
        .expect("fixture could not form a digest for the group")
}

fn payload(dir: &Path, expected: &[u8]) {
    let path = dir.join("payload.v1.seg");
    assert_eq!(fs::metadata(&path).unwrap().len(), expected.len() as u64);
    let mut actual = Vec::new();
    File::open(path)
        .unwrap()
        .take((expected.len() + 1) as u64)
        .read_to_end(&mut actual)
        .unwrap();
    assert!(actual == expected, "unexpected segment bytes");
}

fn cli(
    operation: &[&str],
    path: &Path,
    time: Duration,
    deadline: Instant,
    output_limit: usize,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(path)
        .args(operation)
        .arg(path);
    limits(&mut command, 8 << 20);
    process::output_child_until(&mut command, time, deadline, output_limit)
        .expect("bounded pressure-case maintenance command")
}

fn debt_for(items: &[&Blob]) -> serde_json::Value {
    let bytes: usize = items.iter().map(|item| item.bytes.len()).sum();
    json!({"version": 1, "generation": "1", "capacity": 65536,
    "entries": items.len(), "logical_bytes": bytes, "groups": [
        {"group": 0, "entries": 0, "logical_bytes": 0},
        {"group": 1, "entries": items.len(), "logical_bytes": bytes},
    ]})
}

async fn expect_debt(actions: &Path, wanted: &[&Blob], draining: &[&Blob], case: Instant) {
    let deadline = case.min(Instant::now() + Duration::from_secs(6));
    let target = debt_for(wanted);
    loop {
        let output = cli(
            &["repair-status"],
            actions,
            Duration::from_millis(2500),
            deadline,
            8192,
        );
        if output.status.success() {
            assert!(output.stderr.is_empty(), "{output:?}");
            let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            if draining.is_empty() || report["entries"] == target["entries"] {
                assert_eq!(report, target);
                return;
            }
            assert_eq!(report, debt_for(draining));
        } else {
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            assert!(output.stdout.is_empty(), "{output:?}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(
                [
                    "repair status busy",
                    "action store busy or unavailable",
                    "cannot contact the live action authority"
                ]
                .iter()
                .any(|allowed| stderr.contains(allowed)),
                "unexpected repair-status failure: {stderr}"
            );
        }
        assert!(
            Instant::now() < deadline,
            "repair status did not reach {target}"
        );
        sleep(Duration::from_millis(125)).await;
    }
}

async fn wait_for_missing(client: &Client, items: &[&Blob], expected: &[&Blob], description: &str) {
    let expected: Vec<_> = expected.iter().map(|blob| blob.digest.clone()).collect();
    let initial: Vec<_> = if expected.is_empty() {
        items.iter().map(|blob| blob.digest.clone()).collect()
    } else {
        Vec::new()
    };
    let deadline = Instant::now() + Duration::from_secs(18);
    timeout_at(deadline.into(), async {
        loop {
            match client.find(items).await {
                Ok(missing) if missing == expected => return,
                Ok(missing) => assert_eq!(
                    missing, initial,
                    "{description}: unexpected presence response"
                ),
                Err(error)
                    if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) => {}
                Err(error) => panic!("{description}: {error}"),
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"));
}

fn refused<T: std::fmt::Debug>(reply: std::result::Result<T, tonic::Status>, fault: Fault) {
    let error = reply.expect_err("router acknowledged a rejected write");
    assert_eq!(error.code(), fault.status(), "{error}");
}

async fn initial_pressure(router: &Client, fault: Fault, denied: &[Blob; 2], healthy: &[Blob]) {
    if fault == Fault::Quota {
        router
            .put(
                &[&denied[0], &healthy[1]],
                &[Code::ResourceExhausted, Code::Ok],
            )
            .await
            .unwrap();
    } else {
        let deny = [&denied[0]];
        let admit = [&healthy[1]];
        let (bad, good) = tokio::join!(
            router.put(&deny, &[Code::Ok]),
            router.put(&admit, &[Code::Ok])
        );
        refused(bad, fault);
        good.unwrap();
    }
    let (bad, good) = tokio::join!(router.upload(&denied[1]), router.upload(&healthy[2]));
    refused(bad, fault);
    good.unwrap();
    // Receipt of a sibling copy must not convert the repeated refusal to OK.
    if fault == Fault::Quota {
        router
            .put(&[&denied[0]], &[Code::ResourceExhausted])
            .await
            .unwrap();
    } else {
        refused(router.put(&[&denied[0]], &[Code::Ok]).await, fault);
    }
}

async fn disconnected_quota_pressure(
    router: &Client,
    first: &Client,
    failed: &Client,
    prefix: &Blob,
    denied: &[Blob; 2],
    healthy: &[Blob],
) {
    router
        .put(
            &[&denied[0], &healthy[3]],
            &[Code::ResourceExhausted, Code::Ok],
        )
        .await
        .unwrap();
    let (bad, good) = tokio::join!(router.upload(&denied[1]), router.upload(&healthy[4]));
    refused(bad, Fault::Quota);
    good.unwrap();
    first.all(&[prefix, &denied[0], &denied[1]]).await;
    failed
        .read(
            &[prefix, &denied[0], &denied[1]],
            &[Code::Ok, Code::NotFound, Code::NotFound],
        )
        .await;
    router
        .missing(&[prefix, &denied[0], &denied[1]], &[&denied[0], &denied[1]])
        .await;
}

pub(super) async fn exercise(fault: Fault, deadline: Instant) {
    let root = TestRoot::new().unwrap();
    let dirs: [_; 6] = std::array::from_fn(|i| root.store(&format!("owner{i}")).unwrap());
    let actions = root.store("actions").unwrap();
    let [p0, p1, p2, first, mut middle, failed] = std::array::from_fn(|i| {
        Peer::owner(&root, &dirs[i], 0, (i == 5).then_some(fault), deadline)
    });
    let other = [p0, p1, p2];
    let layout = [
        other.each_ref().map(Peer::port),
        [first.port(), middle.port(), failed.port()],
    ];
    let mut router = Peer::router(&root, &actions, 0, &layout, deadline);

    let prefix = Blob::new(
        (1..=9)
            .flat_map(|byte| std::iter::repeat_n(byte, CHUNK))
            .collect(),
    );
    let denied = [20, 22].map(|byte| Blob::new(vec![byte; CHUNK]));
    let denied_refs = denied.each_ref();
    assert_eq!(
        [shard(&prefix), shard(&denied[0]), shard(&denied[1])],
        [1; 3]
    );
    assert_eq!(prefix.bytes.len(), PREFIX);
    let healthy = ["seed", "batch", "stream", "mixed-batch", "mixed-stream"]
        .map(|label| on_shard(&format!("independent-{label}"), 0));
    let mixed = ["batch", "stream"].map(|label| on_shard(&format!("combined-refusal-{label}"), 1));
    let offline = on_shard("transport-control", 1);
    let healthy_writes: Vec<_> = healthy
        .iter()
        .take(if fault == Fault::Quota { 5 } else { 3 })
        .collect();
    let mut refused_items = denied_refs.to_vec();
    if fault == Fault::Quota {
        refused_items.extend(mixed.iter());
    }
    let affected: Vec<_> = std::iter::once(&prefix)
        .chain(refused_items.iter().copied())
        .collect();
    let seeded = [&prefix, &healthy[0]];
    let pre_fault = [&prefix, &denied[0], &denied[1]];

    router.rpc.put(&seeded, &[Code::Ok; 2]).await.unwrap();
    for (i, peer) in other.iter().chain([&first, &middle, &failed]).enumerate() {
        peer.rpc
            .read(
                &seeded,
                &seeded.map(|item| {
                    if shard(item) == i / 3 {
                        Code::Ok
                    } else {
                        Code::NotFound
                    }
                }),
            )
            .await;
    }
    payload(&dirs[5], &prefix.bytes);

    initial_pressure(&router.rpc, fault, &denied, &healthy).await;
    for peer in [&first, &middle] {
        peer.rpc.all(&pre_fault).await;
    }
    failed
        .rpc
        .read(&pre_fault, &[Code::Ok, Code::NotFound, Code::NotFound])
        .await;
    router.rpc.missing(&pre_fault, &denied_refs).await;
    let partial = [&prefix.bytes[..], &denied[0].bytes[..CHUNK / 2]].concat();
    let stored = if fault == Fault::FileSize {
        &partial
    } else {
        &prefix.bytes
    };
    payload(&dirs[5], stored);

    if fault == Fault::Quota {
        let port = middle.crash(deadline);
        disconnected_quota_pressure(
            &router.rpc,
            &first.rpc,
            &failed.rpc,
            &prefix,
            &mixed,
            &healthy,
        )
        .await;
        payload(&dirs[5], &prefix.bytes);
        expect_debt(&actions, &[], &[], deadline).await;
        middle = Peer::owner(&root, &dirs[4], port, None, deadline);
        middle
            .rpc
            .read(
                &affected,
                &[Code::Ok, Code::Ok, Code::Ok, Code::NotFound, Code::NotFound],
            )
            .await;
        let port = router.crash(deadline);
        router = Peer::router(&root, &actions, port, &layout, deadline);
        router.rpc.missing(&affected, &refused_items).await;
    } else {
        expect_debt(&actions, &[], &[], deadline).await;
    }
    for peer in &other {
        peer.rpc.all(&healthy_writes).await;
    }
    let healthy_read: Vec<_> = std::iter::once(&prefix)
        .chain(healthy_writes.iter().copied())
        .collect();
    router.rpc.all(&healthy_read).await;

    let port = failed.crash(deadline);
    for item in &refused_items {
        rpc::expect_code(router.rpc.query(item).await, Code::NotFound).unwrap();
    }
    router.rpc.upload(&offline).await.unwrap();
    router.rpc.complete(&offline).await;
    expect_debt(&actions, &[&offline], &[], deadline).await;

    if fault == Fault::FileSize {
        let output = cli(
            &["maintenance", "trim"],
            &dirs[5],
            Duration::from_secs(8),
            deadline,
            4096,
        );
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            "reclaimed_bytes=131072"
        );
        payload(&dirs[5], &prefix.bytes);
    }
    let recovered = Peer::owner(&root, &dirs[5], port, None, deadline);
    let recovered_status: Vec<_> = std::iter::once(Code::Ok)
        .chain(refused_items.iter().map(|_| Code::NotFound))
        .collect();
    recovered.rpc.read(&affected, &recovered_status).await;
    wait_for_missing(
        &router.rpc,
        &denied_refs,
        &denied_refs,
        "router contact with the reopened owner",
    )
    .await;
    if fault == Fault::Quota {
        middle
            .rpc
            .read(&mixed.each_ref(), &[Code::NotFound; 2])
            .await;
    }
    router.rpc.put(&[&denied[0]], &[Code::Ok]).await.unwrap();
    router.rpc.upload(&denied[1]).await.unwrap();
    if fault == Fault::Quota {
        router.rpc.put(&[&mixed[0]], &[Code::Ok]).await.unwrap();
        router.rpc.upload(&mixed[1]).await.unwrap();
    }
    for peer in [&first, &middle, &recovered] {
        peer.rpc.all(&affected).await;
    }
    let router_read: Vec<_> = affected.iter().chain(&healthy_writes).copied().collect();
    router.rpc.all(&router_read).await;
    for item in &refused_items {
        router.rpc.complete(item).await;
    }
    wait_for_missing(
        &recovered.rpc,
        &[&offline],
        &[],
        "repair of the acknowledged transport control",
    )
    .await;
    for peer in [&first, &middle, &recovered] {
        peer.rpc.all(&[&offline]).await;
    }
    expect_debt(&actions, &[], &[&offline], deadline).await;

    let cleanup = Instant::now() + STOP;
    std::thread::scope(|scope| {
        for peer in other.into_iter().chain([first, middle, recovered, router]) {
            scope.spawn(move || peer.crash(cleanup));
        }
    });
    println!(
        "{}",
        json!({"fault": fault.name(), "refused": fault.status() as i32,
        "deniedObjects": denied.len(), "mixedDeniedObjects": refused_items.len() - denied.len(),
        "unaffectedObjects": healthy_writes.len(), "verifiedCopiesAfterRetry": 3, "repairDebtDrained": true,
        "reclaimedTailBytes": stored.len() - PREFIX, "acknowledgedTransportControl": true })
    );
}
