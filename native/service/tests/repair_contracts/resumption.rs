use super::*;
use tokio::time::Instant;
use wire::build::bazel::remote::execution::v2::OutputFile;

#[tokio::test]
async fn strict_restart_resumes_frozen_debt_and_preserves_one_owner_reads() {
    timeout(Duration::from_secs(75), exercise())
        .await
        .expect("repair resumption verdict deadline");
}

async fn exercise() {
    let root = Fixture::new(Duration::from_secs(75));
    let actions = root.store("actions");
    let mut owners: Vec<_> = (0..3).map(|slot| Node::owner(&root, slot, false)).collect();
    let mut authority = router(
        &root,
        &actions,
        &owners,
        Ports::Fresh { inventory: false },
        true,
    );
    let mut client = Client::connect(&authority).await;
    let placement =
        || ["placement.v1", "members.v1"].map(|file| fs::read(actions.join(file)).unwrap());
    let original = placement();

    let mut blobs = vec![Blob::new(b"replicated before the outage")];
    blobs.extend((0..18).map(|i| Blob::new(vec![i as u8 + 1; 1024 + 17 * i])));
    let sizes: Vec<_> = blobs[1..].iter().map(|blob| blob.data.len()).collect();
    let pending = (sizes.len(), sizes.iter().sum::<usize>());
    let empty = status_report(&[(0, 0)]);
    let action = Blob::new(b"repair resumption result").digest;
    let result = ActionResult {
        output_files: [&blobs[1], blobs.last().unwrap()]
            .into_iter()
            .enumerate()
            .map(|(i, blob)| OutputFile {
                path: format!("{i}.o"),
                digest: Some(blob.digest.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };

    expect_report(&actions, empty.clone(), false, true).await;
    client.put(&blobs[..1]).await;
    for owner in &owners {
        Client::connect(owner).await.verify(&blobs[..1], true).await;
    }
    owners[0].crash();
    let segment = owners[0].dir.join("payload.v1.seg");
    assert_eq!(fs::read(&segment).unwrap(), blobs[0].data);
    for blob in &blobs[1..] {
        client.put(std::slice::from_ref(blob)).await;
    }
    client.write_action(&action, &result).await;
    for owner in &owners[1..] {
        Client::connect(owner).await.verify(&blobs, true).await;
    }
    expect_report(&actions, status_report(&[pending]), false, false).await;

    authority.crash();
    cli::fails(&actions, cli::ABSENT).await;
    authority = router(&root, &actions, &owners, Ports::Restart(&authority), false);
    client = Client::connect(&authority).await;
    expect_report(&actions, status_report(&[pending]), false, true).await;
    assert_eq!(placement(), original);
    client.strict_presence(&blobs, false).await;

    owners[1].crash();
    client.verify(&blobs, true).await;
    client.read_action(&action, &result).await;
    expect_report(&actions, status_report(&[pending]), false, false).await;
    owners[1].rejoin(&root);
    Client::connect(&owners[1]).await.verify(&blobs, true).await;
    assert_eq!(fs::read(&segment).unwrap(), blobs[0].data);

    owners[0].rejoin(&root);
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut previous = pending;
    loop {
        let sample = tokio::time::timeout_at(deadline, observe(&actions, false))
            .await
            .expect("repair did not drain in 20 seconds");
        let entries = sample["entries"].as_u64().unwrap() as usize;
        let bytes = sample["logical_bytes"].as_u64().unwrap() as usize;
        assert!(
            entries <= previous.0 && bytes <= previous.1,
            "{previous:?} -> {sample}"
        );
        let min: usize = sizes[..entries].iter().sum();
        let max: usize = sizes[sizes.len() - entries..].iter().sum();
        assert!((min..=max).contains(&bytes), "{sample}");
        assert_eq!(sample, status_report(&[(entries, bytes)]));
        if entries == previous.0 {
            assert_eq!(bytes, previous.1, "{sample}");
        } else {
            assert!(bytes < previous.1, "{sample}");
        }
        if entries == 0 {
            assert_eq!(sample, empty);
            break;
        }
        previous = (entries, bytes);
        sleep(SAMPLE).await;
    }
    for owner in &owners {
        Client::connect(owner).await.verify(&blobs, true).await;
    }
    client.strict_presence(&blobs, true).await;
    client.verify(&blobs, true).await;
    client.read_action(&action, &result).await;
    assert_eq!(placement(), original);
}
