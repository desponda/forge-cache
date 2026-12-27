#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Real loopback owners and a strict router serving through weighted growth.

// The bounded frontend child and TestRoot each own their fixture directories.
#[allow(clippy::duplicate_mod)]
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "live_growth/crash_ledger.rs"]
mod crash_ledger;
#[path = "live_growth/edge_cancel.rs"]
mod edge_cancel;
#[path = "live_growth/edge_identity.rs"]
mod edge_identity;
#[path = "live_growth/edge_policy.rs"]
mod edge_policy;
#[path = "live_growth/follow.rs"]
mod follow;
#[path = "live_growth/frontend.rs"]
mod frontend;
#[path = "live_growth/gate.rs"]
mod gate;
#[path = "live_growth/loss.rs"]
mod loss;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod oracle;
#[allow(dead_code)]
#[path = "../examples/growth-load/process.rs"]
mod process;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use crate::restart_ports::{release, reserve};
use gate::{Gate, WriteKind};
use oracle::Placement;
use process::{POLL, Process};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File, TryLockError},
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, ExitStatus},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};
use tonic::transport::{Channel, Endpoint};
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
        GetActionResultRequest, UpdateActionResultRequest, action_cache_client::ActionCacheClient,
        batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
};

const START: Duration = Duration::from_secs(5);
const RPC: Duration = Duration::from_secs(3);
const MIGRATION: Duration = Duration::from_secs(30);
const WEIGHT: u16 = 2;

struct Blob {
    digest: Digest,
    bytes: Vec<u8>,
    moves: bool,
}

fn corpus(model: &Placement) -> ([Blob; 8], [[Blob; 2]; 4], [Blob; 3]) {
    let mut moving = Vec::new();
    let mut staying = Vec::new();
    for nonce in 0..128_u32 {
        let mut bytes = vec![0x39; 4096];
        bytes[..4].copy_from_slice(&nonce.to_le_bytes());
        let key: [u8; 32] = Sha256::digest(&bytes).into();
        let moves = model.route(&key) == 1;
        let blob = Blob {
            digest: Digest {
                hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                size_bytes: bytes.len() as i64,
            },
            bytes,
            moves,
        };
        if moves {
            moving.push(blob);
        } else {
            staying.push(blob);
        }
    }
    moving.sort_unstable_by(|a, b| b.digest.hash.cmp(&a.digest.hash));
    staying.reverse();
    let mut pair = || [moving.pop().unwrap(), staying.pop().unwrap()];
    // Reserve the lowest moving digests for writes during copy. They can fall
    // behind a source cursor that has already returned the seed inventory.
    let during_success = pair();
    let during_interrupt = pair();
    let during_failure = pair();
    let after = pair();
    let [[a, b], [c, d], [e, f], [g, h]] = std::array::from_fn(|_| pair());
    (
        [a, b, c, d, e, f, g, h],
        [during_failure, during_interrupt, during_success, after],
        std::array::from_fn(|_| moving.pop().unwrap()),
    )
}

fn owner(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut command = root.owner(path, port);
    command.env("FORGE_PREFILL_SOURCE", "1");
    let service = root.start(command, START).expect("start standard owner");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn router(root: &TestRoot, path: &Path, port: u16, groups: &[[u16; 3]]) -> Service {
    let mut command = root.router(path, port, groups);
    command.env("FORGE_MIRROR_ACKS", "3");
    let service = root.start(command, START).expect("start strict authority");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop service cleanly");
    assert!(exit.status.success(), "{exit:?}");
}

fn channel(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy()
}

async fn write(client: &Channel, blobs: &[Blob]) {
    let result = ContentAddressableStorageClient::new(client.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: blobs
                .iter()
                .map(|blob| batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.bytes.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
        .await
        .expect("strict routed writes")
        .into_inner();
    assert_eq!(result.responses.len(), blobs.len());
    for (reply, blob) in result.responses.iter().zip(blobs) {
        assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            reply.status.as_ref().map_or(0, |status| status.code),
            0,
            "{reply:?}"
        );
    }
}

async fn write_stream(client: &Channel, blob: &Blob) {
    let mid = blob.bytes.len() / 2;
    let parts = [
        WriteRequest {
            resource_name: format!(
                "uploads/live-fixture/blobs/{}/{}",
                blob.digest.hash, blob.digest.size_bytes
            ),
            data: blob.bytes[..mid].to_vec(),
            ..Default::default()
        },
        WriteRequest {
            write_offset: mid as i64,
            finish_write: true,
            data: blob.bytes[mid..].to_vec(),
            ..Default::default()
        },
    ];
    let committed = ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter(parts))
        .await
        .expect("acknowledge two-frame ByteStream write")
        .into_inner();
    assert_eq!(committed.committed_size, blob.digest.size_bytes);
}

async fn read(client: &Channel, blobs: &[(&Blob, bool)]) {
    let result = ContentAddressableStorageClient::new(client.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: blobs.iter().map(|(blob, _)| blob.digest.clone()).collect(),
            ..Default::default()
        })
        .await
        .expect("read fixture objects")
        .into_inner();
    assert_eq!(result.responses.len(), blobs.len());
    for (reply, (blob, present)) in result.responses.iter().zip(blobs) {
        assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
        assert_eq!(reply.compressor, 0);
        let code = reply.status.as_ref().map_or(0, |status| status.code);
        if *present {
            assert_eq!(code, 0, "{reply:?}");
            assert_eq!(reply.data.as_ref(), blob.bytes.as_slice());
        } else {
            assert_eq!(code, tonic::Code::NotFound as i32, "{reply:?}");
            assert!(reply.data.is_empty());
        }
    }
}

async fn action_at(client: &Channel, key: &Digest, action: &ActionResult) {
    let actual = ActionCacheClient::new(client.clone())
        .get_action_result(GetActionResultRequest {
            action_digest: Some(key.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("find existing action")
        .into_inner();
    assert_eq!(&actual, action);
}

fn cli(authority: &Path, operation: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg(operation).arg(authority);
    command
}

fn grow(authority: &Path, generation: u64, ports: [u16; 3]) -> Process {
    let [a, b, c] = ports;
    let mut command = cli(authority, "grow-live");
    command
        .arg(generation.to_string())
        .arg(WEIGHT.to_string())
        .arg(format!("{a},{b},{c}"));
    Process::start(&mut command, authority).expect("spawn grow-live")
}

async fn status(child: &mut Process) -> ExitStatus {
    loop {
        if let Some(status) = child.poll().expect("poll fixture command") {
            return status;
        }
        // Polling observes process exit. It never orders a migration event.
        sleep(POLL).await;
    }
}

async fn refusal(mut child: Process) {
    let status = timeout(MIGRATION, status(&mut child))
        .await
        .expect("command must exit after refusal");
    assert_eq!(
        status.code(),
        Some(1),
        "command returned {status}: {:?}",
        child.report(status)
    );
}

async fn copy_dispatched(child: &mut Process, arrived: oneshot::Receiver<WriteKind>) {
    tokio::select! {
        exit = child.wait() => panic!("grow-live exited before target copy dispatch: {exit:?}"),
        signal = timeout(START, arrived) => {
            signal.expect("target copy dispatch deadline").expect("copy gate dropped before dispatch");
        },
    }
}

async fn wait_for_placement_unlock(file: &File) {
    loop {
        match file.try_lock_shared() {
            Ok(()) => return,
            Err(TryLockError::WouldBlock) => sleep(POLL).await,
            Err(error) => panic!("could not observe placement lock: {error}"),
        }
    }
}

async fn cancel_after_draining_upload(
    authority: &Path,
    target_ports: [u16; 3],
    foreground: &Channel,
    source_gate: &Gate,
    target_gate: &Gate,
    old_upload: &Blob,
    bridge_probe: &Blob,
) {
    let (arrived, release_old) = source_gate.arm();
    let old = write_stream(foreground, old_upload);
    tokio::pin!(old);
    tokio::select! {
        signal = timeout(RPC, arrived) => assert_eq!(
            signal.expect("old-only upload dispatch deadline").unwrap(),
            WriteKind::Stream
        ),
        () = &mut old => panic!("old-only upload returned before releasing its source write"),
    }

    let initial_inventory_calls = source_gate.inventory_calls();
    let (arrived, release_probe) = target_gate.arm();
    let mut growth = grow(authority, 1, target_ports);
    let (done, mut stop) = oneshot::channel();
    let probe = async {
        // One idempotent moving write at a time. Its next RPC will use staging
        // after the route changes, which is witnessed at the destination.
        loop {
            write(foreground, std::slice::from_ref(bridge_probe)).await;
            if stop.try_recv().is_ok() {
                return;
            }
        }
    };
    tokio::pin!(probe);
    tokio::select! {
        signal = timeout(Duration::from_secs(2), arrived) => assert_eq!(
            signal.expect("destination did not see a staged write while the old upload was held").unwrap(),
            WriteKind::Batch,
            "migration copied data before the old-only upload drained"
        ),
        () = &mut old => panic!("old-only upload returned while its source write was held"),
        () = &mut probe => panic!("staging probe ended before reaching the destination"),
        result = growth.wait() => panic!("growth ended before the staging witness: {result:?}"),
    }
    done.send(()).unwrap();
    release_probe
        .send(())
        .expect("release the staged foreground write");
    timeout(RPC, &mut probe)
        .await
        .expect("staged write acknowledgement");
    assert_eq!(
        source_gate.inventory_calls(),
        initial_inventory_calls,
        "migration scanned a source while its old-only upload was held"
    );
    let (copy_arrived, release_copy) = target_gate.arm();
    // The gate times out after four seconds. Bound the entire drain/abort
    // interval below that so an expired copy cannot account for the rollback.
    timeout(RPC, async {
        release_old
            .send(())
            .expect("old-only upload must still be held");
        old.await;
        copy_dispatched(&mut growth, copy_arrived).await;

        assert!(
            !release_copy.is_closed(),
            "copy gate must be held at CLI kill"
        );
        let placement = File::open(authority.join("placement.v1")).unwrap();
        assert!(matches!(
            placement.try_lock_shared(),
            Err(TryLockError::WouldBlock)
        ));
        assert!(
            growth.poll().unwrap().is_none(),
            "grow-live exited before cancellation"
        );
        assert!(
            Command::new("/bin/kill")
                .env_clear()
                .args(["-KILL", &growth.pid().to_string()])
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(status(&mut growth).await.signal(), Some(9));
        wait_for_placement_unlock(&placement).await;
        drop(release_copy);
    })
    .await
    .expect("drain old upload and observe CLI cancellation before the copy gate expires");
}

async fn inspect(authority: &Path, generation: u64, ports: &[[u16; 3]], expected: &Placement) {
    let report = timeout(
        START,
        Process::start(&mut cli(authority, "inspect-cluster"), authority)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .expect("inspect committed membership");
    let mut lines = report.lines();
    assert_eq!(lines.next().unwrap(), format!("generation={generation}"));
    for (group, ([a, b, c], (weight, buckets))) in ports
        .iter()
        .zip(expected.weights().iter().zip(expected.bucket_counts()))
        .enumerate()
    {
        assert_eq!(
            lines.next().unwrap(),
            format!("group={group} ports={a},{b},{c} weight={weight} buckets={buckets}")
        );
    }
    assert!(lines.next().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_growth_fences_edges_and_preserves_commits_through_owner_and_authority_loss() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (
        seed,
        [during_failure, during_interrupt, during_success, after],
        [old_upload, bridge_probe, after_cancel],
    ) = corpus(&expanded);
    let [
        first_listener,
        second_listener,
        third_listener,
        router_listener,
    ] = reserve::<4>().unwrap();
    let sources = std::array::from_fn::<_, 3, _>(|i| {
        owner(&root, &root.store(&format!("source-{i}")).unwrap(), 0)
    });
    let source_gate = Gate::start(sources[0].ready.address).await;
    let mut source_ports = sources.each_ref().map(|member| member.ready.address.port());
    source_ports[0] = source_gate.port;
    let first_store = root.store("target-0").unwrap();
    let mut first_target = owner(&root, &first_store, release(first_listener));
    let first_address = first_target.ready.address;
    let second_store = root.store("target-1").unwrap();
    let third_store = root.store("target-2").unwrap();
    let second_target = owner(&root, &second_store, release(second_listener));
    let third_target = owner(&root, &third_store, release(third_listener));
    let gate = Gate::start(first_address).await;
    let target_ports = [
        second_target.ready.address.port(),
        third_target.ready.address.port(),
        gate.port,
    ];
    let groups = [source_ports, target_ports];

    let mut live_router = router(&root, &authority, release(router_listener), &groups[..1]);
    let port = live_router.ready.address.port();
    let foreground = channel(live_router.ready.address);
    write(&foreground, &seed).await;
    let action_name = b"live-growth action";
    let action_key = Digest {
        hash: format!("{:x}", Sha256::digest(action_name)),
        size_bytes: action_name.len() as i64,
    };
    let action = ActionResult {
        stdout_digest: Some(seed[0].digest.clone()),
        stderr_digest: Some(seed[1].digest.clone()),
        exit_code: 3,
        ..Default::default()
    };
    assert_eq!(
        ActionCacheClient::new(foreground.clone())
            .update_action_result(UpdateActionResultRequest {
                action_digest: Some(action_key.clone()),
                action_result: Some(action.clone()),
                digest_function: 1,
                ..Default::default()
            })
            .await
            .expect("publish action across moving and staying objects")
            .into_inner(),
        action
    );
    let members = authority.join("members.v1");
    let old = fs::read(&members).unwrap();

    let (arrived, release) = gate.arm();
    let mut failed = grow(&authority, 1, target_ports);
    copy_dispatched(&mut failed, arrived).await;
    let exit = first_target
        .crash(Duration::from_secs(2))
        .expect("lose real target during copy");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    release.send(()).expect("release interrupted target write");
    refusal(failed).await;
    assert_eq!(fs::read(&members).unwrap(), old);
    inspect(&authority, 1, &groups[..1], &initial).await;
    // Restore the lost destination first, so an attached edge is the only
    // incompatibility when attempting the same migration.
    first_target = owner(&root, &first_store, first_address.port());
    let mut edge_command = cli(&authority, "cluster-edge");
    edge_command.arg("0").arg(port.to_string());
    let edge = root.start(edge_command, START).expect("attach strict edge");
    let edge_channel = channel(edge.ready.address);
    action_at(&edge_channel, &action_key, &action).await;
    timeout(START, refusal(grow(&authority, 1, target_ports)))
        .await
        .expect("live growth must refuse while an edge is attached");
    assert_eq!(fs::read(&members).unwrap(), old);
    let foreground_reads = [(&seed[0], true), (&seed[1], true)];
    // This moving write is new even if an earlier attempt populated staging.
    tokio::join!(
        read(&edge_channel, &foreground_reads),
        write(&foreground, &during_failure)
    );
    stop(edge);

    let (arrived, release) = gate.arm();
    let mut interrupted = grow(&authority, 1, target_ports);
    copy_dispatched(&mut interrupted, arrived).await;
    write(&foreground, &during_interrupt).await;
    assert_eq!(fs::read(&members).unwrap(), old);
    assert!(
        !release.is_closed(),
        "target copy must still be blocked at authority kill"
    );
    assert!(
        interrupted.poll().unwrap().is_none(),
        "grow-live exited before authority kill"
    );
    let exit = live_router
        .crash(Duration::from_secs(2))
        .expect("kill serving authority");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    // The authority may have cancelled the gated RPC as it died. In either
    // case discard the release, so no test reply completes the interrupted copy.
    drop(release);
    refusal(interrupted).await;
    assert_eq!(fs::read(&members).unwrap(), old);
    inspect(&authority, 1, &groups[..1], &initial).await;
    let interrupted_rows = [(&during_interrupt[0], true), (&during_interrupt[1], true)];
    for member in &sources {
        read(&channel(member.ready.address), &interrupted_rows).await;
    }
    let live_router = router(&root, &authority, port, &groups[..1]);
    let foreground = channel(live_router.ready.address);
    read(&foreground, &interrupted_rows).await;
    action_at(&foreground, &action_key, &action).await;

    cancel_after_draining_upload(
        &authority,
        target_ports,
        &foreground,
        &source_gate,
        &gate,
        &old_upload,
        &bridge_probe,
    )
    .await;
    assert_eq!(fs::read(&members).unwrap(), old);
    inspect(&authority, 1, &groups[..1], &initial).await;
    action_at(&foreground, &action_key, &action).await;
    read(&foreground, &[(&old_upload, true), (&bridge_probe, true)]).await;
    write_stream(&foreground, &after_cancel).await;
    for owner in [&first_target, &second_target, &third_target] {
        read(&channel(owner.ready.address), &[(&after_cancel, false)]).await;
    }

    let (arrived, release) = gate.arm();
    let mut growth = grow(&authority, 1, target_ports);
    copy_dispatched(&mut growth, arrived).await;
    // The destination has a pending write and cannot acknowledge it until
    // both operations on the original router have completed.
    tokio::join!(
        read(&foreground, &foreground_reads),
        write_stream(&foreground, &during_success[0]),
        write(&foreground, &during_success[1..])
    );
    assert_eq!(
        fs::read(&members).unwrap(),
        old,
        "membership changed before the held copy"
    );
    // This output sorts after the held copy. A successful concurrent
    // action update must already have its dependencies on the new owners.
    let staged_key = Digest {
        hash: format!("{:x}", Sha256::digest(b"staged action")),
        size_bytes: 13,
    };
    let staged_action = ActionResult {
        stdout_digest: Some(seed[6].digest.clone()),
        ..Default::default()
    };
    ActionCacheClient::new(foreground.clone())
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(staged_key.clone()),
            action_result: Some(staged_action.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("publish action during migration");
    for target in [&first_target, &second_target, &third_target] {
        read(&channel(target.ready.address), &[(&seed[6], true)]).await;
    }
    release
        .send(())
        .expect("release target write after concurrent traffic");
    timeout(MIGRATION, growth.wait())
        .await
        .expect("live cutover deadline")
        .expect("grow-live must succeed after target recovers");
    let committed = fs::read(&members).unwrap();
    assert_ne!(
        committed, old,
        "grow-live exited without publishing membership"
    );
    inspect(&authority, 2, &groups, &expanded).await;
    action_at(&foreground, &action_key, &action).await;
    read(&foreground, &[(&during_success[0], true)]).await;
    write(&foreground, &after).await;

    // Distinct, reachable targets ensure the requested stale generation is
    // the incompatibility, rather than duplicate member ports or unreachable peers.
    let fresh = std::array::from_fn::<_, 3, _>(|i| {
        owner(&root, &root.store(&format!("fresh-{i}")).unwrap(), 0)
    });
    let fresh_ports = fresh.each_ref().map(|member| member.ready.address.port());
    let all = seed
        .iter()
        .chain(&during_failure)
        .chain(&during_interrupt)
        .chain(&during_success)
        .chain(&after)
        .chain([&old_upload, &bridge_probe, &after_cancel]);
    refusal(grow(&authority, 1, fresh_ports)).await;
    assert_eq!(fs::read(&members).unwrap(), committed);
    inspect(&authority, 2, &groups, &expanded).await;
    let absent: Vec<_> = all.clone().map(|blob| (blob, false)).collect();
    for member in &fresh {
        read(&channel(member.ready.address), &absent).await;
    }
    fresh.into_iter().for_each(stop);

    stop(live_router);
    let targets = [first_target, second_target, third_target];
    let backing_ports = targets.each_ref().map(|member| member.ready.address.port());
    targets.into_iter().for_each(stop);
    let targets = [&first_store, &second_store, &third_store]
        .into_iter()
        .zip(backing_ports)
        .map(|(path, port)| owner(&root, path, port))
        .collect::<Vec<_>>();
    let reopened = router(&root, &authority, port, &groups);
    let expected: Vec<_> = all.clone().map(|blob| (blob, true)).collect();
    let destination_rows: Vec<_> = all.map(|blob| (blob, blob.moves)).collect();
    let reopened_channel = channel(reopened.ready.address);
    read(&reopened_channel, &expected).await;
    action_at(&reopened_channel, &action_key, &action).await;
    action_at(&reopened_channel, &staged_key, &staged_action).await;
    for member in &targets {
        read(&channel(member.ready.address), &destination_rows).await;
    }
    for member in &sources {
        // This object was first admitted after the switch.
        read(
            &channel(member.ready.address),
            &[(&after[0], false), (&after[1], true)],
        )
        .await;
    }

    stop(reopened);
    sources.into_iter().chain(targets).for_each(stop);
}
