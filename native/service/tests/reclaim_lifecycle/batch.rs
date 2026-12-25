use super::{
    fixture::{
        Action, Reclaim, Topology, audit_owner, cohort, payload, put, read, refuse, stop, success,
    },
    rpc::{Blob, Client},
};
use std::{
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Command, Stdio},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_reclaim_bounds_pages_and_keeps_commits_when_late_verification_or_reporting_fails() {
    let _trial = super::LIFECYCLE.lock().await;
    let [early, stayed, late] = cohort([10, 118, 2]);
    let early: Vec<_> = early.iter().collect();
    let stayed: Vec<_> = stayed.iter().collect();
    let late: Vec<_> = late.iter().collect();
    let items = [&early[..], &stayed, &late].concat();
    let moved = [&early[..], &late].concat();
    let action = Action::new(
        b"reclaim-batch-fixture",
        &[early[0], stayed[0], late[1]],
        None,
        0,
    );
    let f = Topology::grow(1, &items, &action, 12).await;
    let req = Reclaim::new(&f);
    let batch = Reclaim {
        victims: 64,
        pages: Some(2),
        ..req
    };
    let configs = f.configs();
    let source_before = [0, 1].map(|i| payload(&f.paths[i]));

    for victims in [0, 65] {
        refuse(
            f.run(Reclaim { victims, ..batch }.command("apply")),
            &["victim budget"],
        );
    }
    for pages in [0, 17] {
        refuse(
            f.run(
                Reclaim {
                    pages: Some(pages),
                    ..batch
                }
                .command("apply"),
            ),
            &["page budget"],
        );
    }
    let held = f.owner(5, None);
    refuse(
        f.run(
            Reclaim {
                pages: Some(16),
                ..batch
            }
            .command("apply"),
        ),
        &[&format!("owner {}:", f.ports[5])],
    );
    stop(held);

    let boundary = stayed.last().copied();
    let legacy = req.report("preview", 8, &early[..8], None, Some(early[7]));
    Reclaim {
        cursor: &legacy,
        ..batch
    }
    .report(
        "preview",
        122,
        &[&early[8..], &late].concat(),
        Some(1),
        None,
    );
    Reclaim {
        victims: 1,
        pages: Some(16),
        ..batch
    }
    .report("preview", 1, &early[..1], Some(1), Some(early[0]));
    let page = Reclaim {
        pages: Some(1),
        ..batch
    };
    let cursor = page.report("preview", 128, &early, Some(1), boundary);
    refuse(
        f.run(
            Reclaim {
                source: 1,
                cursor: &cursor,
                ..page
            }
            .command("preview"),
        ),
        &["different membership or source"],
    );
    Reclaim {
        cursor: &cursor,
        ..page
    }
    .report("preview", 2, &late, Some(1), None);
    batch.report("preview", 130, &moved, Some(2), None);
    audit_owner(&f, 0, &items, &items).await;

    let mut evict = f.maintenance("evict", 5);
    evict.arg(&late[1].digest.hash);
    success(f.run(evict));
    let diagnostic = format!("current replica 6 for {}", late[1].digest.hash);
    refuse(f.run(batch.command("apply")), &[&diagnostic]);
    audit_owner(&f, 0, &items, &[&stayed[..], &late[1..]].concat()).await;
    let target = f.owner(5, None);
    let client = Client::connect(&target).await.unwrap();
    put(&client, &late[1..]).await;
    drop(client);
    stop(target);

    batch.report("apply", 119, &late[1..], Some(1), None);
    batch.report("apply", 118, &[], Some(1), None);
    let second = Reclaim { source: 1, ..page };
    let apply_cursor = second.report("apply", 128, &early, Some(1), boundary);
    Reclaim {
        cursor: &apply_cursor,
        ..second
    }
    .report("apply", 2, &late, Some(1), None);
    for pages in [None, Some(2)] {
        let request = Reclaim {
            source: 2,
            victims: 1,
            pages,
            ..req
        };
        broken_report(&f, request.command("apply"));
    }
    assert_eq!([0, 1].map(|i| payload(&f.paths[i])), source_before);
    assert_eq!(f.configs(), configs);

    let owners = f.owners(|_| None);
    let expected: [&[&Blob]; 6] = [&stayed, &stayed, &items[2..], &moved, &moved, &moved];
    for (owner, hits) in owners.iter().zip(expected) {
        read(&Client::connect(owner).await.unwrap(), &items, hits).await;
    }
    let router = f.router();
    let client = Client::connect(&router).await.unwrap();
    read(&client, &items, &items).await;
    action.verify(&client).await;
    drop(client);
    stop(router);
    for owner in owners {
        stop(owner);
    }
}

fn broken_report(f: &Topology, direct: Command) {
    // The retained supervisor captures stderr. Redirect only the exec'd
    // child's stdout to a local stream whose peer is already closed, so
    // report writes fail deterministically even if the child runs at once.
    let (output, reader) = UnixStream::pair().unwrap();
    drop(reader);
    let mut launcher = Command::new("/bin/sh");
    launcher
        .env_clear()
        .envs(
            direct
                .get_envs()
                .filter_map(|(name, value)| value.map(|value| (name, value))),
        )
        .current_dir(&f.root.0)
        .args(["-c", "exec \"$@\" >&0", "broken-reclaim-report"])
        .arg(direct.get_program())
        .args(direct.get_args())
        .stdin(Stdio::from(OwnedFd::from(output)));
    let result = f.run(launcher);
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(result.stdout.is_empty(), "{result:?}");
    let stderr = String::from_utf8(result.stderr)
        .unwrap()
        .to_ascii_lowercase();
    assert!(stderr.contains("apply committed 1 removal"), "{stderr}");
    assert!(stderr.contains("retry from the input cursor"), "{stderr}");
}
