//! Client cancellation must release both scratch-free duplicate reservations.

use super::*;

async fn recover_slot(
    writes: &mut Writes,
    client: &Client,
    name: &str,
    size: usize,
    prefix_frames: usize,
    (pid, dir): (u32, &Path),
    expected: &[u64],
) -> mpsc::Sender<WriteRequest> {
    timeout(START, async {
        loop {
            let gate = stage_upload(writes, client.clone(), name.to_owned(), size, prefix_frames);
            tokio::select! {
                () = wait_scratch(pid, dir, expected) => return gate,
                completed = writes.join_next() => {
                    let (reported_size, reply) = completed.unwrap().unwrap();
                    assert_eq!(reported_size, size);
                    let error = reply.expect_err("a staged prefix cannot earn an acknowledgement");
                    assert_eq!(error.code(), Code::ResourceExhausted);
                    assert_eq!(error.message(), "upload staging busy");
                }
            }
            // Client task cancellation and owner cleanup run independently.
            // Retry only observed admission refusals, within the outer deadline.
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled duplicate did not return its reservation")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_large_repeats_release_both_staging_slots() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("repeat-cancel").unwrap().canonicalize().unwrap();
    let segment = dir.join("payload.v1.seg");
    let resource = blob(LARGE, BYTE);
    let duplicate = |attempt: &str| format!("uploads/{attempt}/{resource}");
    let (service, pid) = owner(&root, &dir, false, QUOTA);
    let address = service.ready.address.into();
    let mut client = connect(address).await;
    upload(&mut client, duplicate("seed"), LARGE, BYTE).await;
    wait_scratch(pid, &dir, &[]).await;
    let committed_end = segment.metadata().unwrap().len();
    assert!(committed_end > 0);

    let mut duplicates = JoinSet::new();
    let first = hold(
        &mut duplicates,
        address,
        duplicate("cancel-a"),
        PREFIX_FRAMES,
    )
    .await;
    let second = hold(
        &mut duplicates,
        address,
        duplicate("cancel-b"),
        PREFIX_FRAMES,
    )
    .await;
    let extra = tokio_stream::iter(frames(duplicate("extra"), LARGE, BYTE).take(1))
        .chain(tokio_stream::pending());
    let refused = timeout(START, client.write(request(extra)))
        .await
        .expect("third staged write must fail with its body open")
        .unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(refused.message(), "upload staging busy");
    assert!(scratch(pid, &dir).unwrap().is_empty());
    assert!(duplicates.try_join_next().is_none());

    // Keep both body senders alive across the abort so neither request can
    // complete with a clean EOF from its producer.
    duplicates.abort_all();
    timeout(START, async {
        for _ in 0..2 {
            assert!(
                duplicates
                    .join_next()
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
        }
    })
    .await
    .expect("both client writes must cancel");
    drop((first, second));

    // Distinct misses make the two regained slots observable through their
    // scratch descriptors. Hold the first while claiming the second.
    let sizes = [LARGE + 1, LARGE + 2];
    let resources = sizes.map(|size| blob(size, BYTE));
    let names = resources
        .each_ref()
        .map(|name| format!("uploads/probe/{name}"));
    let mut left = Writes::new();
    let mut right = Writes::new();
    let left_gate = recover_slot(
        &mut left,
        &client,
        &names[0],
        sizes[0],
        1,
        (pid, &dir),
        &[FRAME as u64],
    )
    .await;
    let right_gate = recover_slot(
        &mut right,
        &client,
        &names[1],
        sizes[1],
        2,
        (pid, &dir),
        &[FRAME as u64, 2 * FRAME as u64],
    )
    .await;
    assert_eq!(segment.metadata().unwrap().len(), committed_end);
    drop((left_gate, right_gate));
    timeout(RPC, async {
        for (writes, size) in [(&mut left, sizes[0]), (&mut right, sizes[1])] {
            let (observed, reply) = writes.join_next().await.unwrap().unwrap();
            assert_eq!(observed, size);
            assert_eq!(reply.unwrap_err().code(), Code::InvalidArgument);
        }
    })
    .await
    .expect("unfinished probes must terminate");
    wait_scratch(pid, &dir, &[]).await;
    for (name, resource) in names.iter().zip(&resources) {
        missing(&mut client, name, resource).await;
    }
    verify(&mut client, &resource, LARGE, BYTE).await;
    assert_eq!(segment.metadata().unwrap().len(), committed_end);
    drop(client);
    stop(service);

    let (service, _) = owner(&root, &dir, true, QUOTA);
    let mut client = connect(service.ready.address.into()).await;
    query(&mut client, &duplicate("seed"), Some(LARGE)).await;
    verify(&mut client, &resource, LARGE, BYTE).await;
    for (name, resource) in names.iter().zip(&resources) {
        missing(&mut client, name, resource).await;
    }
    assert_eq!(segment.metadata().unwrap().len(), committed_end);
    drop(client);
    stop(service);
}
