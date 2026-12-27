//! The two-ack authority must roll back the live write bridge on target loss.
use super::*;
use crate::restart_ports::{release, reserve};

// Keep the entire loss witness below the copy Gate's four-second timeout.
// Its synthetic Unavailable must never be the event that aborts this growth.
const HELD_COPY_WINDOW: Duration = Duration::from_secs(3);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_new_owner_aborts_growth_and_keeps_the_original_write_quorum_live() {
    let root = TestRoot::new().unwrap();
    let [lost_listener, source_listeners @ ..] =
        reserve::<4>().expect("reserve ports for the original owners and lost target");
    let authority = root.store("authority").unwrap();
    let current = Placement::initial(1).unwrap();
    let next = current.append(WEIGHT).unwrap();
    let (seed, [at_loss, _, _, after_publish], [stream, _, _]) = corpus(&next);
    assert!(seed.iter().any(|blob| blob.moves));
    assert!(at_loss[0].moves && !at_loss[1].moves && stream.moves);

    let source_paths =
        std::array::from_fn::<_, 3, _>(|slot| root.store(&format!("old-{slot}")).unwrap());
    let mut listeners = source_listeners.into_iter();
    let mut sources = source_paths
        .each_ref()
        .map(|path| owner(&root, path, release(listeners.next().unwrap())));
    let source_ports = sources.each_ref().map(|source| source.ready.address.port());

    let mut lost = owner(
        &root,
        &root.store("lost-target").unwrap(),
        release(lost_listener),
    );
    let lost_port = lost.ready.address.port();
    let second = owner(&root, &root.store("second-target").unwrap(), 0);
    let third = owner(&root, &root.store("third-target").unwrap(), 0);
    let gate = Gate::start(third.ready.address).await;
    let target_ports = [lost_port, second.ready.address.port(), gate.port];
    let groups = [source_ports, target_ports];
    let mut command = root.router(&authority, 0, &groups[..1]);
    command.env("FORGE_MIRROR_ACKS", "2");
    let live = root.start(command, START).expect("start two-ack authority");
    let foreground = channel(live.ready.address);
    let members = authority.join("members.v1");
    let old_members = fs::read(&members).unwrap();
    inspect(&authority, 1, &groups[..1], &current).await;
    write(&foreground, &seed).await;

    let (arrival, release) = gate.arm();
    let mut failed = grow(&authority, 1, target_ports);
    let started = tokio::time::Instant::now();
    timeout(HELD_COPY_WINDOW, async {
        let kind = tokio::select! {
            exit = failed.wait() => panic!("two-ack growth exited before copy dispatch: {exit:?}"),
            signal = arrival => signal.expect("receive the held target write"),
        };
        assert_eq!(kind, WriteKind::Stream, "expected the initial copy write");
        assert_eq!(fs::read(&members).unwrap(), old_members);

        // The first new owner has already accepted the copy up to the third
        // owner's gate. It is the first unreachable recipient of the new
        // moving key. Neither the copy nor this write can race a cutover.
        let exit = lost.crash(Duration::from_secs(1)).expect("reap new owner");
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        assert!(
            failed.poll().unwrap().is_none(),
            "growth ended before the triggering batch"
        );
        assert!(!release.is_closed(), "the copy gate stopped waiting");

        // The moving item sorts before the seeded copy. The same request
        // also includes a stationary item and must preserve both replies.
        write(&foreground, &at_loss).await;
        let exit = status(&mut failed).await;
        assert_eq!(exit.code(), Some(1), "growth must refuse after target loss");
        assert_eq!(fs::read(&members).unwrap(), old_members);
    })
    .await
    .expect("write and roll back growth before the fixture copy gate expires");
    assert!(started.elapsed() < HELD_COPY_WINDOW);
    // A cancelled server call may already have dropped the receiver. Supply
    // a successful release if it has not, with no synthetic gate failure.
    let _ = release.send(());

    // Keep that original authority and client alive while the target is down.
    // A new moving ByteStream write must use only the original placement.
    write_stream(&foreground, &stream).await;
    let original: Vec<_> = seed
        .iter()
        .chain(&at_loss)
        .chain([&stream])
        .map(|blob| (blob, true))
        .collect();
    read(&foreground, &original).await;
    inspect(&authority, 1, &groups[..1], &current).await;
    assert_eq!(fs::read(&members).unwrap(), old_members);
    for target in [&second, &third] {
        read(&channel(target.ready.address), &[(&stream, false)]).await;
    }

    // Reopen each original member on its own volume. Check every old and
    // newly acknowledged key directly, without relying on router fallback.
    for (source, path) in sources.iter_mut().zip(&source_paths) {
        let address = source.ready.address;
        read(&channel(address), &original).await;
        let exit = source.terminate(START).expect("stop original owner");
        assert!(exit.status.success(), "{exit:?}");
        *source = owner(&root, path, address.port());
        read(&channel(source.ready.address), &original).await;
    }
    read(&foreground, &original).await;

    // Retry at the original generation with a fresh identity on the lost
    // port. This authority has never stopped and holds the same action store.
    let replacement = owner(&root, &root.store("replacement").unwrap(), lost_port);
    let empty: Vec<_> = original.iter().map(|&(blob, _)| (blob, false)).collect();
    read(&channel(replacement.ready.address), &empty).await;
    let mut retry = grow(&authority, 1, target_ports);
    timeout(MIGRATION, retry.wait())
        .await
        .expect("retry migration deadline")
        .expect("retry must commit with the replacement owner");
    assert_ne!(fs::read(&members).unwrap(), old_members);
    inspect(&authority, 2, &groups, &next).await;

    write(&foreground, &after_publish).await;
    let objects: Vec<_> = original
        .iter()
        .map(|&(blob, _)| blob)
        .chain(&after_publish)
        .collect();
    let expected: Vec<_> = objects.iter().map(|&blob| (blob, true)).collect();
    read(&foreground, &expected).await;
    let staged: Vec<_> = objects.iter().map(|&blob| (blob, blob.moves)).collect();
    for target in [&replacement, &second, &third] {
        read(&channel(target.ready.address), &staged).await;
    }
    for source in &sources {
        let rows = [(&after_publish[0], false), (&after_publish[1], true)];
        read(&channel(source.ready.address), &rows).await;
    }

    stop(live);
    sources
        .into_iter()
        .chain([replacement, second, third])
        .for_each(stop);
}
