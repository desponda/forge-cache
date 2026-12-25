use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux loopback pre-rename publication fault drill"]
async fn replacement_recovery_discards_prepared_successor_if_rename_never_happened() {
    let seed = Blob::new(b"acknowledged before the first replacement attempt");
    let (lab, mut router, vacancy, envelope) = Lab::begin(&[&seed]).await;
    drop(vacancy);
    let candidate = owner(&lab.root, &lab.candidate, lab.ports[RETIRED], true);

    // A directory at the staging filename makes the real membership
    // publisher fail before the successor rename. The prepare and the
    // verified copy should already be durable at that point.
    let staging = lab.actions.join("members.pending");
    fs::create_dir(&staging).unwrap();
    refused(lab.operation().run("resume"));
    let exit = router
        .wait(Duration::from_secs(5))
        .expect("authority stops on publication failure");
    assert!(exit.status.code().is_some_and(|code| code != 0), "{exit:?}");
    Client::new(&candidate).read(&[&seed], &[Code::Ok]).await;
    let prepared = lab.masked(&envelope, &[]);
    assert_eq!(prepared.phase, ReplacementPhase::Prepared);
    fs::remove_dir(staging).unwrap();

    let router = lab.restart();
    let new = Blob::new(b"acknowledged after discarding the unpublished prepare");
    let client = Client::new(&router);
    client.put(&[&new]).await;
    client.complete(&new).await;
    client.read(&[&seed, &new], &[Code::Ok; 2]).await;
    Client::new(&candidate)
        .read(&[&seed, &new], &[Code::Ok, Code::NotFound])
        .await;
    assert_survivors(&lab, &[&seed, &new]).await;
    crash(router);
    let active = lab.masked(&envelope, &[&new]);
    assert_eq!(active.intent, prepared.intent);
    assert_eq!(active.phase, ReplacementPhase::Abandoned);
    stop(candidate);
    for survivor in lab.survivors {
        stop(survivor);
    }
}
