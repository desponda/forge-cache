//! Preserve copies dispatched before client cancellation through growth retry.
use super::{
    Blob, ByteStreamClient, Channel, Gate, MIGRATION, Placement, RPC, START, Service, TestRoot,
    WEIGHT, WriteKind, WriteRequest, channel, cli, copy_dispatched, corpus, grow, inspect, owner,
    read, refusal, router, stop, write,
};
use crate::restart_ports::{release, reserve};
use std::{fs, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use tokio::{sync::oneshot, time::timeout};
use tonic::Status;

const HELD_WINDOW: Duration = Duration::from_secs(3);

fn live_edge(root: &TestRoot, path: &Path, port: u16, authority_port: u16) -> Service {
    let mut command = cli(path, "cluster-live-edge");
    command
        .arg(port.to_string())
        .arg(authority_port.to_string());
    let edge = root.start(command, START).expect("start strict live edge");
    if port != 0 {
        assert_eq!(edge.ready.address.port(), port);
    }
    edge
}

fn kill(service: &mut Service, role: &str) {
    let exit = service
        .crash(Duration::from_secs(1))
        .unwrap_or_else(|e| panic!("reap {role}: {e}"));
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

async fn upload(client: &Channel, blob: &Blob) -> Result<i64, Status> {
    let split = blob.bytes.len() / 2;
    let frames = [
        WriteRequest {
            resource_name: format!(
                "uploads/edge-cancel/blobs/{}/{}",
                blob.digest.hash, blob.digest.size_bytes
            ),
            data: blob.bytes[..split].to_vec(),
            ..Default::default()
        },
        WriteRequest {
            write_offset: split as i64,
            finish_write: true,
            data: blob.bytes[split..].to_vec(),
            ..Default::default()
        },
    ];
    ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter(frames))
        .await
        .map(|reply| reply.into_inner().committed_size)
}

async fn copy_after_client_cancel(
    path: &Path,
    edge: &Channel,
    authority: &Channel,
    (source, owners): (&Gate, &[Service; 3]),
    target: &Gate,
    target_ports: [u16; 3],
    [cancelled, bridge_probe]: [&Blob; 2],
) -> (super::Process, oneshot::Sender<()>) {
    let (old_arrival, release_old) = source.arm();
    let mut old = Box::pin(upload(edge, cancelled));
    tokio::select! {
        arrival = timeout(RPC, old_arrival) => {
            assert_eq!(arrival.expect("old edge upload dispatch deadline").unwrap(), WriteKind::Stream);
        }
        reply = &mut old => panic!("old edge upload ended before the source gate: {reply:?}"),
    }
    let before = source.inventory_calls();
    let (bridge_arrival, release_bridge) = target.arm();
    let mut admin = grow(path, 1, target_ports);
    let (done, mut stop_probe) = oneshot::channel();
    let probe = async {
        loop {
            write(authority, std::slice::from_ref(bridge_probe)).await;
            if stop_probe.try_recv().is_ok() {
                break;
            }
        }
    };
    tokio::pin!(probe);
    let release_copy = timeout(HELD_WINDOW, async {
        tokio::select! {
            arrival = bridge_arrival => {
                assert_eq!(arrival.expect("staging witness"), WriteKind::Batch,
                    "copy passed an old-only request still held on the edge");
            }
            reply = &mut old => panic!("old edge upload ended before cancellation: {reply:?}"),
            result = admin.wait() => panic!("growth stopped before the bridge: {result:?}"),
            () = &mut probe => panic!("bridge probe ended before target dispatch"),
        }
        done.send(()).unwrap();
        release_bridge.send(()).expect("release bridge witness");
        probe.await;
        assert_eq!(
            source.inventory_calls(),
            before,
            "source inventory opened before the old edge request drained"
        );

        // The serial upload already committed on the first two owners.
        // Observe those exact copies while the third write is still held.
        let [first, second, third] = owners
            .each_ref()
            .map(|member| channel(member.ready.address));
        let present = [(cancelled, true)];
        let absent = [(cancelled, false)];
        tokio::join!(
            read(&first, &present),
            read(&second, &present),
            read(&third, &absent),
        );
        assert!(
            !release_old.is_closed(),
            "the final source write escaped its gate"
        );

        let (copy_arrival, release_copy) = target.arm();
        drop(old);
        // An already dispatched owner call may finish. The recovery oracle
        // is the exact bytes preserved through migration, regardless of
        // whether cancellation reaches the third owner before completion.
        let _ = release_old.send(());
        copy_dispatched(&mut admin, copy_arrival).await;
        assert!(source.inventory_calls() > before);
        release_copy
    })
    .await
    .expect("drain the cancelled request before the fixture gate expires");
    (admin, release_copy)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_cancelled_upload_preserves_dispatched_copies_through_growth_retry() {
    let root = TestRoot::new().unwrap();
    let path = root.store("edge-cancel-authority").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (seed, [retry, _, _, _], [cancelled, bridge, _]) = corpus(&expanded);
    let retry = &retry[0];
    assert!(retry.moves && cancelled.moves && bridge.moves);
    for prior in seed
        .iter()
        .filter(|blob| blob.moves)
        .chain([&cancelled, &bridge])
    {
        assert!(retry.digest.hash < prior.digest.hash);
    }
    let [authority_port, edge_listener] =
        reserve::<2>().expect("reserve authority and edge restart ports");
    let sources = std::array::from_fn::<_, 3, _>(|slot| {
        owner(&root, &root.store(&format!("source-{slot}")).unwrap(), 0)
    });
    let targets = std::array::from_fn::<_, 3, _>(|slot| {
        owner(&root, &root.store(&format!("target-{slot}")).unwrap(), 0)
    });
    let old_gate = Gate::start(sources[2].ready.address).await;
    let new_gate = Gate::start(targets[2].ready.address).await;
    let mut old_ports = sources.each_ref().map(|member| member.ready.address.port());
    let mut new_ports = targets.each_ref().map(|member| member.ready.address.port());
    old_ports[2] = old_gate.port;
    new_ports[2] = new_gate.port;
    let layout = [old_ports, new_ports];

    let mut live = router(&root, &path, release(authority_port), &layout[..1]);
    let port = live.ready.address.port();
    let authority = channel(live.ready.address);
    let mut edge = live_edge(&root, &path, release(edge_listener), port);
    let edge_port = edge.ready.address.port();
    let client = channel(edge.ready.address);
    write(&client, &seed).await;
    let members = path.join("members.v1");
    let before = fs::read(&members).unwrap();

    let (failed, release_copy) = copy_after_client_cancel(
        &path,
        &client,
        &authority,
        (&old_gate, &sources),
        &new_gate,
        new_ports,
        [&cancelled, &bridge],
    )
    .await;
    assert!(!release_copy.is_closed());
    assert_eq!(fs::read(&members).unwrap(), before);
    kill(&mut live, "authority during copy");
    // Once the authority has been reaped, discard the held copy. Its third
    // destination stays missing, ensuring the retry has observable work.
    drop(release_copy);
    timeout(START, refusal(failed))
        .await
        .expect("growth must fail on authority loss");
    inspect(&path, 1, &layout[..1], &initial).await;
    assert_eq!(fs::read(&members).unwrap(), before);

    // This same edge already knows the old map and all owners remain live.
    // It must still fail closed on writes while the strict authority is down.
    let _ = upload(&client, retry)
        .await
        .expect_err("authority-less edge acknowledged a moving write");
    for source in &sources {
        read(&channel(source.ready.address), &[(retry, false)]).await;
    }
    for target in &targets {
        read(&channel(target.ready.address), &[(retry, false)]).await;
    }

    let restored = router(&root, &path, port, &layout[..1]);
    kill(&mut edge, "old edge before starting retry");
    let (copy_arrival, release_copy) = new_gate.arm();
    let mut growth = grow(&path, 1, new_ports);
    copy_dispatched(&mut growth, copy_arrival).await;
    let edge_path = path.clone();
    let (replacement, fresh) = timeout(HELD_WINDOW, async {
        let replacement = tokio::task::spawn_blocking(move || {
            live_edge(&root, &edge_path, edge_port, port)
        })
        .await
        .expect("restart edge process");
        let fresh = channel(replacement.ready.address);

        // The copy is still held, so the new admission has to use the active
        // bridge. Observe its distinct write to the *same* target proxy.
        let (arrival, release_write) = new_gate.arm();
        let retry_write = upload(&fresh, retry);
        tokio::pin!(retry_write);
        tokio::select! {
            arrival = arrival => assert_eq!(arrival.expect("bridge write to new triple"), WriteKind::Stream),
            result = &mut retry_write => panic!("moving retry ended before reaching its third target: {result:?}"),
            result = growth.wait() => panic!("copy exited before edge retry: {result:?}"),
        }
        let not_committed = async {
            for source in &sources {
                read(&channel(source.ready.address), &[(retry, false)]).await;
            }
            read(&channel(targets[2].ready.address), &[(retry, false)]).await;
        };
        tokio::select! {
            result = &mut retry_write => panic!("moving retry ended while target write was blocked: {result:?}"),
            () = not_committed => {}
        }
        release_write.send(()).expect("release foreground bridge write");
        assert_eq!(retry_write.await.expect("acknowledge retry"), retry.digest.size_bytes);
        assert_eq!(fs::read(&members).unwrap(), before);
        // Hold on to the live replacement through cutover and readback.
        (replacement, fresh.clone())
    })
    .await
    .expect("restart edge and acknowledge on both triples while the retry copy is held");
    release_copy
        .send(())
        .expect("complete held copy after edge acknowledgement");
    timeout(MIGRATION, growth.wait())
        .await
        .unwrap()
        .expect("commit retried expansion");
    inspect(&path, 2, &layout, &expanded).await;
    for member in &sources {
        read(&channel(member.ready.address), &[(retry, true)]).await;
    }
    let expected: Vec<_> = seed
        .iter()
        .chain([&bridge, &cancelled, retry])
        .map(|blob| (blob, true))
        .collect();
    read(&fresh, &expected).await;
    let staged: Vec<_> = seed
        .iter()
        .chain([&bridge, &cancelled, retry])
        .map(|blob| (blob, blob.moves))
        .collect();
    for target in &targets {
        read(&channel(target.ready.address), &staged).await;
    }

    drop(fresh);
    stop(replacement);
    stop(restored);
    sources.into_iter().chain(targets).for_each(stop);
}
