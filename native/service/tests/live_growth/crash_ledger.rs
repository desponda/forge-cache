//! Loss of a two-ack authority before cutover, with an external receipt ledger.
#[path = "crash_ledger/quorum_overlap.rs"]
mod quorum_overlap;

use super::{
    Blob, Digest, Gate, MIGRATION, Placement, RPC, START, Service, TestRoot, WEIGHT, WriteKind,
    channel, corpus, grow, inspect, owner, read, refusal, stop, write, write_stream,
};
use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::process::ExitStatusExt,
    path::Path,
    time::Duration,
};
use tokio::time::timeout;

const BLOB_BYTES: usize = 4096;
const RECORD_BYTES: usize = 32 + BLOB_BYTES;

// Record the acknowledged identity and the exact submitted bytes. This file
// belongs to the client fixture and is outside the authority and owner stores.
fn record(ledger: &mut File, blobs: &[Blob]) {
    for blob in blobs {
        assert_eq!(blob.bytes.len(), BLOB_BYTES);
        let digest = Sha256::digest(&blob.bytes);
        assert_eq!(blob.digest.hash, format!("{digest:x}"));
        assert_eq!(blob.digest.size_bytes, BLOB_BYTES as i64);
        ledger.write_all(&digest).unwrap();
        ledger.write_all(&blob.bytes).unwrap();
    }
    ledger.sync_all().unwrap();
}

fn receipts(path: &Path, count: usize, placement: &Placement) -> Vec<Blob> {
    let mut bytes = Vec::new();
    let expected_len = count * RECORD_BYTES;
    File::open(path)
        .unwrap()
        .take((expected_len + 1) as u64)
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes.len(), expected_len, "complete acknowledgement ledger");
    let mut seen = BTreeSet::new();
    bytes
        .as_chunks::<RECORD_BYTES>()
        .0
        .iter()
        .map(|record| {
            let (key, expected_bytes) = record.split_at(32);
            let key: [u8; 32] = key.try_into().unwrap();
            assert_eq!(key, <[u8; 32]>::from(Sha256::digest(expected_bytes)));
            assert!(seen.insert(key), "duplicate acknowledgement in ledger");
            Blob {
                digest: Digest {
                    hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                    size_bytes: BLOB_BYTES as i64,
                },
                bytes: expected_bytes.to_vec(),
                moves: placement.route(&key) == 1,
            }
        })
        .collect()
}

fn authority(root: &TestRoot, path: &Path, ports: [u16; 3], reopen: bool) -> Service {
    // Keep the acknowledgement policy fixed. Reopen enforces the existing
    // store and its committed receipt, including after an unclean stop.
    let mut command = root.router(path, 0, &[ports]);
    command.env("FORGE_MIRROR_ACKS", "2");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("start two-ack authority")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_ack_crash_during_copy_preserves_every_ledger_entry_on_final_owners() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (seed, [_, during_batch, [during_stream, _], _], [_, _, after_crash]) = corpus(&expanded);
    assert!(seed[0].moves);
    for blob in [&during_batch[0], &during_stream] {
        assert!(blob.moves && blob.digest.hash < seed[0].digest.hash);
    }
    assert!(!during_batch[1].moves);
    let sources =
        std::array::from_fn::<_, 3, _>(|index| root.store(&format!("source-{index}")).unwrap());
    let targets =
        std::array::from_fn::<_, 3, _>(|index| root.store(&format!("target-{index}")).unwrap());
    let source_owners = sources.each_ref().map(|dir| owner(&root, dir, 0));
    let target_owners = targets.each_ref().map(|dir| owner(&root, dir, 0));
    let gate = Gate::start(target_owners[2].ready.address).await;
    let source_ports = source_owners
        .each_ref()
        .map(|member| member.ready.address.port());
    let target_ports = [
        target_owners[0].ready.address.port(),
        target_owners[1].ready.address.port(),
        gate.port,
    ];
    let mut router = authority(&root, &actions, source_ports, false);
    let client = channel(router.ready.address);
    let ledger_path = root.path().join("acknowledgements");
    let mut ledger = File::create_new(&ledger_path).unwrap();
    File::open(root.path()).unwrap().sync_all().unwrap();
    write(&client, &seed).await;
    record(&mut ledger, &seed);

    let members = actions.join("members.v1");
    let original = fs::read(&members).unwrap();
    let (arrived, release) = gate.arm();
    let mut interrupted = grow(&actions, 1, target_ports);
    tokio::select! {
        exit = interrupted.wait() => panic!("growth exited before the copy gate: {exit:?}"),
        kind = timeout(START, arrived) => {
            assert_eq!(kind.unwrap().unwrap(), WriteKind::Stream, "expected a background copy");
        }
    }
    timeout(RPC, async {
        write(&client, &during_batch).await;
        record(&mut ledger, &during_batch);
        write_stream(&client, &during_stream).await;
        record(&mut ledger, std::slice::from_ref(&during_stream));
    })
    .await
    .expect("record both acknowledged requests before releasing the copy");
    assert_eq!(fs::read(&members).unwrap(), original);
    assert!(
        !release.is_closed(),
        "copy gate no longer held at the fault"
    );
    assert!(
        interrupted.poll().unwrap().is_none(),
        "growth exited before the fault"
    );
    let exit = router
        .crash(Duration::from_secs(2))
        .expect("kill authority during copy");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    drop(release);
    drop(ledger);
    drop(client);
    refusal(interrupted).await;

    assert_eq!(fs::read(&members).unwrap(), original);
    inspect(&actions, 1, &[source_ports], &initial).await;
    // The third owner was gated after the first two copies. A retry should
    // encounter that partially copied object without relying on it for reads.
    for (index, target) in target_owners.iter().enumerate() {
        read(
            &channel(target.ready.address),
            &[
                (&seed[0], index != 2),
                (&during_batch[0], true),
                (&during_batch[1], false),
                (&during_stream, true),
            ],
        )
        .await;
    }
    let reopened = authority(&root, &actions, source_ports, true);
    let client = channel(reopened.ready.address);
    let before_retry = receipts(&ledger_path, 11, &expanded);
    let expected: Vec<_> = before_retry.iter().map(|blob| (blob, true)).collect();
    read(&client, &expected).await;

    // This moving key is acknowledged by generation 1 after strict reopen.
    // It must use the old layout until a new append actually starts.
    assert!(after_crash.moves);
    write_stream(&client, &after_crash).await;
    let mut ledger = OpenOptions::new().append(true).open(&ledger_path).unwrap();
    record(&mut ledger, std::slice::from_ref(&after_crash));
    drop(ledger);
    for target in &target_owners {
        read(&channel(target.ready.address), &[(&after_crash, false)]).await;
    }
    drop((seed, during_batch, during_stream, after_crash));

    let mut retry = grow(&actions, 1, target_ports);
    timeout(MIGRATION, retry.wait())
        .await
        .expect("retry append deadline")
        .expect("publish the retried append");
    inspect(&actions, 2, &[source_ports, target_ports], &expanded).await;
    let acknowledged = receipts(&ledger_path, 12, &expanded);
    let expected: Vec<_> = acknowledged.iter().map(|blob| (blob, true)).collect();
    read(&client, &expected).await;

    drop(client);
    stop(reopened);
    source_owners
        .into_iter()
        .chain(target_owners)
        .for_each(stop);
    // Read each original volume directly after process shutdown. A routed
    // hit, a warm read buffer or another replica cannot satisfy this audit.
    for (destination, paths) in [(false, sources), (true, targets)] {
        for path in paths {
            let store = Store::open_existing(&path, 16 << 20, 1024, 4096).unwrap();
            for blob in &acknowledged {
                let key: [u8; 32] = Sha256::digest(&blob.bytes).into();
                let bytes = store.get(key, BLOB_BYTES as u64).unwrap();
                let expected = (!destination || blob.moves).then_some(blob.bytes.as_slice());
                assert_eq!(
                    bytes.as_deref(),
                    expected,
                    "{}: {}",
                    path.display(),
                    blob.digest.hash
                );
            }
        }
    }
}
