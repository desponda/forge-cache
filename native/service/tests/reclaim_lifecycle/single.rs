use super::{
    fixture::{Action, Reclaim, Topology, audit_owner, payload, put, read, refuse, stop, success},
    rpc::{Blob, Client},
};
use std::fs;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_page_reclaim_preserves_current_copies_and_fences_unsafe_sources() {
    let _trial = super::LIFECYCLE.lock().await;
    let active = Blob::new(b"left".to_vec());
    let mut moved = ["beta", "partial"].map(|bytes| Blob::new(bytes.as_bytes().to_vec()));
    moved.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    let [first, second] = moved.each_ref();
    let items = [&active, first, second];
    let action = Action::new(b"link-after-reclaim", &items, None, 0);
    let f = Topology::grow(2, &items, &action, 2).await;
    let req = Reclaim {
        victims: 2,
        ..Reclaim::new(&f)
    };
    let stable = f.configs();
    let old_segment = payload(&f.paths[0]);
    for (request, reason) in [
        (
            Reclaim {
                victims: 999_999_999,
                ..req
            },
            "budget must be",
        ),
        (
            Reclaim {
                generation: 1,
                ..req
            },
            "generation changed",
        ),
    ] {
        refuse(f.run(request.command("apply")), &[reason]);
    }
    let mut swapped = f.paths.clone();
    swapped.swap(0, 1);
    refuse(
        f.run(req.command_with_paths("apply", &swapped)),
        &["identity mismatch"],
    );
    let mut small = req.command("apply");
    small.env("FORGE_MAX_BYTES", "1");
    refuse(f.run(small), &["cas capacity exceeded"]);

    let mut owners = f.owners(|_| None);
    let router = f.router();
    refuse(
        f.run(req.command("apply")),
        &["lock", "blocked", "unavailable"],
    );
    stop(router);
    let held = owners.pop().unwrap();
    for owner in owners {
        stop(owner);
    }
    refuse(
        f.run(req.command("apply")),
        &[&format!("owner {}:", f.ports[8])],
    );
    stop(held);

    let cursor = Reclaim { victims: 1, ..req }.report(
        "preview",
        1 + usize::from(active.digest.hash < first.digest.hash),
        &[first],
        None,
        Some(first),
    );
    let wrong_source = Reclaim {
        source: 1,
        cursor: &cursor,
        ..req
    };
    refuse(
        f.run(wrong_source.command("apply")),
        &["different membership or source"],
    );
    Reclaim {
        cursor: &cursor,
        ..req
    }
    .report(
        "preview",
        1 + usize::from(active.digest.hash > first.digest.hash),
        &[second],
        None,
        None,
    );

    let target_segment = f.paths[8].join(super::fixture::SEGMENT);
    let original = payload(&f.paths[8]);
    let mut damaged = original.clone();
    let offset = damaged
        .windows(first.bytes.len())
        .position(|bytes| bytes == first.bytes)
        .unwrap();
    damaged[offset] ^= 1;
    fs::write(&target_segment, damaged).unwrap();
    let first_failure = format!(
        "current replica 9 for {} failed verification",
        first.digest.hash
    );
    refuse(f.run(req.command("apply")), &[&first_failure]);
    audit_owner(&f, 0, &items, &items).await;
    fs::write(&target_segment, original).unwrap();

    let mut evict = f.maintenance("evict", 8);
    evict.arg(&second.digest.hash);
    success(f.run(evict));
    let second_failure = format!("current replica 9 for {} has no copy", second.digest.hash);
    refuse(f.run(req.command("apply")), &[&second_failure]);
    audit_owner(&f, 0, &items, &[&active, second]).await;
    let target = f.owner(8, None);
    let client = Client::connect(&target).await.unwrap();
    put(&client, &[second]).await;
    drop(client);
    stop(target);
    req.report("apply", 2, &[second], None, None);
    req.report("apply", 1, &[], None, None);
    assert_eq!(payload(&f.paths[0]), old_segment);

    let interrupted = Reclaim { source: 2, ..req };
    let before = payload(&f.paths[2]);
    #[cfg(debug_assertions)]
    {
        super::fixture::pause(
            &f,
            2,
            interrupted.command("apply"),
            &first.digest.hash,
            || {
                refuse(
                    f.run(interrupted.command("preview")),
                    &["lock", "wouldblock", "temporarily unavailable"],
                );
            },
        );
        audit_owner(&f, 2, &items, &[&active, second]).await;
        interrupted.report("apply", 2, &[second], None, None);
    }
    #[cfg(not(debug_assertions))]
    interrupted.report("apply", 3, &[first, second], None, None);

    interrupted.report("apply", 1, &[], None, None);
    assert_eq!(payload(&f.paths[2]), before);
    assert_eq!(f.configs(), stable);

    let expected: [&[&Blob]; 9] = [
        &[&active],
        &items,
        &[&active],
        &[],
        &[],
        &[],
        &[first, second],
        &[first, second],
        &[first, second],
    ];
    let owners = f.owners(|_| Some("FORGE_PREFILL_SOURCE"));
    for (owner, hits) in owners.iter().zip(expected) {
        read(&Client::connect(owner).await.unwrap(), &items, hits).await;
    }
    let router = f.router();
    let mut reconcile = f.command("reconcile");
    reconcile.arg(&f.actions).args(["2", "0", "128", "start"]);
    assert_eq!(
        success(f.run(reconcile)),
        format!(
            "scanned=3 verified=1 repaired=0 logical_bytes={} next_cursor=done\n",
            active.bytes.len()
        ),
    );
    for (owner, hits) in owners[..3].iter().zip(&expected[..3]) {
        read(&Client::connect(owner).await.unwrap(), &items, hits).await;
    }
    let client = Client::connect(&router).await.unwrap();
    read(&client, &items, &items).await;
    action.verify(&client).await;
    drop(client);
    stop(router);

    let client = Client::connect(&owners[1]).await.unwrap();
    action.publish(&client).await;
    drop(client);
    for owner in owners {
        stop(owner);
    }
    refuse(
        f.run(Reclaim { source: 1, ..req }.command("apply")),
        &["source must be dedicated cas"],
    );
    let owner = f.owner(1, None);
    let client = Client::connect(&owner).await.unwrap();
    read(&client, &items, &items).await;
    action.verify(&client).await;
    drop(client);
    stop(owner);
}
