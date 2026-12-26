//! Abort a staged local replacement, then lose the restore report across an
//! authority crash. Check the recovered generation and actual replica bytes.
//! The fault is process loss after an observed rename on a single host.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

#[path = "replace_live_abort/harness.rs"]
mod harness;

use forge_service::store::{ReplacementIntent, ReplacementPhase, Store};
use harness::{Lab, crash, pin, port, reopen_store, reserve, stop};
use sha2::{Digest, Sha256};
use std::{fs, path::Path, time::Duration};
use support::Service;
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const RPC: Duration = Duration::from_secs(8);
const BUDGET: Duration = Duration::from_secs(120);
const GENERATION: u64 = 1;
const RETIRED: usize = 1;
const MAGIC: &[u8] = b"forge-members-v1\0";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_abort_recovers_after_restore_publication_without_an_operator_reply() {
    let lab = Lab::new(BUDGET);
    tokio::time::timeout(BUDGET, exercise(&lab))
        .await
        .expect("replacement recovery fixture exceeded its shared budget");
}

async fn exercise(lab: &Lab) {
    let actions = lab.root.store("authority").unwrap();
    let paths = ["left", "predecessor", "right"].map(|name| lab.root.store(name).unwrap());
    let [left, original, right] = paths.each_ref().map(|path| lab.owner(path, 0, false));
    let ports = [&left, &original, &right].map(port);
    let retired_port = ports[RETIRED];
    let bootstrap = lab.authority(&actions, 0, ports, false);
    let authority_port = port(&bootstrap);
    let seed = Blob::new(b"durable on the original triple before replacement");
    Client::new(&bootstrap).put(&[&seed]).await;
    for owner in [&left, &original, &right] {
        Client::new(owner).read(&[&seed], &[Code::Ok]).await;
    }
    let layout_file = actions.join("placement.v1");
    let members_file = actions.join("members.v1");
    let layout = fs::read(&layout_file).unwrap();
    let predecessor = fs::read(&members_file).unwrap();
    let original_id = predecessor_pin(&predecessor);
    pin(&original, original_id).await;
    let receipt = (GENERATION, hash(&predecessor));
    stop(bootstrap);

    let candidate_path = lab.root.store("candidate").unwrap();
    let candidate_id = Store::open(&candidate_path, 16 << 20, 1024, 4096)
        .unwrap()
        .ensure_member_id()
        .unwrap();
    assert_ne!(candidate_id, original_id);

    // Begin on a running strict authority and leave the retired port closed
    // until the command acknowledges the mask and drain.
    let authority = lab.authority(&actions, authority_port, ports, true);
    let client = Client::new(&authority);
    crash(original);
    let vacant = reserve(retired_port);
    lab.success(lab.replace(&actions, "begin", 1, retired_port, candidate_id));
    let envelope = fs::read(&members_file).unwrap();
    assert_ne!(envelope, predecessor);
    assert_eq!(fs::read(&layout_file).unwrap(), layout);

    drop(vacant);
    let candidate = lab.owner(&candidate_path, retired_port, true);
    pin(&candidate, candidate_id).await;
    let during = Blob::new(b"acknowledged by the two survivors while the slot is masked");
    assert_eq!(
        client.upload(&during).await.unwrap(),
        during.data.len() as i64
    );
    client.complete(&during).await;
    let key = digest(b"action key for the abandoned replacement");
    let action = action_result(&[&seed, &during], Some(&seed));
    assert_eq!(client.update(&key, &action).await.unwrap(), action);

    // The live abort acknowledges abandonment, while the candidate still
    // occupies the original port. That identity cannot restore the route.
    lab.success(lab.replace(&actions, "abort", 1, retired_port, candidate_id));
    lab.refused(lab.replace(&actions, "restore", 1, retired_port, candidate_id));
    assert_eq!(fs::read(&members_file).unwrap(), envelope);
    assert_eq!(client.action(&key).await.unwrap(), action);
    for owner in [&left, &right] {
        Client::new(owner)
            .read(&[&seed, &during], &[Code::Ok; 2])
            .await;
    }
    Client::new(&candidate)
        .missing(&[&seed, &during], &[&seed, &during])
        .await;
    stop(candidate);

    let original = lab.owner(&paths[RETIRED], retired_port, true);
    pin(&original, original_id).await;
    Client::new(&original)
        .read(&[&seed, &during], &[Code::Ok, Code::NotFound])
        .await;
    let restore = lab.replace(&actions, "restore", 1, retired_port, candidate_id);
    drop(client);
    // A full private pipe withholds every byte of the restore receipt.
    // Crash only after the atomic rename is visible. The index may still
    // have the restore handoff or may already contain the terminal receipt.
    lab.crash_with_report_blocked(restore, authority, &members_file, &predecessor)
        .await;
    assert_eq!(fs::read(&layout_file).unwrap(), layout);
    let (attempt, owed) = after_crash(&actions, receipt, retired_port, candidate_id, &during);
    assert_eq!(attempt.plan.members[RETIRED], original_id);
    if !owed {
        Client::new(&original).read(&[&during], &[Code::Ok]).await;
    }

    let authority = lab.authority(&actions, authority_port, ports, true);
    let client = Client::new(&authority);
    lab.success(lab.replace(&actions, "restore", 1, retired_port, candidate_id));
    assert_eq!(fs::read(&members_file).unwrap(), predecessor);
    client.read(&[&seed, &during], &[Code::Ok; 2]).await;
    client.stream(&during, 2, 17, Code::Ok).await;
    assert_eq!(client.action(&key).await.unwrap(), action);

    // Make the port genuinely eligible for a fresh attempt so the candidate
    // ledger is the discriminating refusal. Preflight also checks both pins.
    stop(original);
    let vacant = reserve(retired_port);
    lab.preflight(&actions, authority_port, retired_port);
    lab.refused(lab.replace(&actions, "begin", 2, retired_port, candidate_id));
    assert_eq!(fs::read(&members_file).unwrap(), predecessor);
    drop(vacant);
    let original = lab.owner(&paths[RETIRED], retired_port, true);
    pin(&original, original_id).await;

    // With the left survivor gone, the original pin must now participate in
    // every successful two-ack write. Direct readback proves it received this
    // fresh key after the restore, rather than serving pre-existing data.
    crash(left);
    let _left_vacancy = reserve(ports[0]);
    let fresh = Blob::new(b"fresh write requiring restored original and right owner");
    retry_put(&client, &fresh).await;
    client.complete(&fresh).await;
    for owner in [&original, &right] {
        Client::new(owner).read(&[&fresh], &[Code::Ok]).await;
    }
    assert_eq!(client.action(&key).await.unwrap(), action);
    stop(authority);

    let store = reopen_store(&actions);
    let state = store.replacement_state().unwrap();
    assert!(state.active.is_none());
    assert_eq!(state.last.unwrap().intent, attempt);
    assert_eq!(state.last.unwrap().phase, ReplacementPhase::Aborted);
    assert_eq!(store.placement_receipt().unwrap(), Some(receipt));
    let error = store
        .check_replacement_start(ReplacementIntent { id: 2, ..attempt })
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "replacement candidate was already used");
    assert!(
        store
            .repair_pending(hash(&fresh.data), fresh.data.len() as u64)
            .unwrap()
    );
    assert_eq!(fs::read(&members_file).unwrap(), predecessor);
    assert_eq!(fs::read(&layout_file).unwrap(), layout);
    stop(original);
    stop(right);
}

fn predecessor_pin(bytes: &[u8]) -> [u8; 32] {
    let pins = MAGIC.len() + 8;
    assert_eq!(bytes.len(), pins + 3 * 32 + 32);
    assert_eq!(&bytes[..MAGIC.len()], MAGIC);
    assert_eq!(&bytes[MAGIC.len()..pins], &GENERATION.to_le_bytes());
    bytes[pins + RETIRED * 32..pins + (RETIRED + 1) * 32]
        .try_into()
        .unwrap()
}

fn after_crash(
    actions: &Path,
    receipt: (u64, [u8; 32]),
    port: u16,
    candidate: [u8; 32],
    payload: &Blob,
) -> (ReplacementIntent, bool) {
    let store = reopen_store(actions);
    assert_eq!(store.placement_receipt().unwrap(), Some(receipt));
    let state = store.replacement_state().unwrap();
    let record = match (state.active, state.last) {
        (Some(record), None) if record.phase == ReplacementPhase::Restoring => record,
        (None, Some(record)) if record.phase == ReplacementPhase::Aborted => record,
        other => panic!("canonical predecessor has no durable restore decision: {other:?}"),
    };
    let intent = record.intent;
    assert_eq!(intent.id, 1);
    assert_eq!(intent.plan.current, receipt);
    assert_eq!(intent.plan.next.0, GENERATION + 1);
    assert_eq!(intent.plan.group, 0);
    assert_eq!(usize::from(intent.plan.slot), RETIRED);
    assert_eq!(intent.plan.port, port);
    assert_eq!(intent.plan.candidate, candidate);
    let owed = store
        .repair_pending(hash(&payload.data), payload.data.len() as u64)
        .unwrap();
    if record.phase == ReplacementPhase::Restoring {
        assert!(owed, "restore handoff lost the masked write's debt");
    }
    (intent, owed)
}

async fn retry_put(client: &Client, blob: &Blob) {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            match client.write(&[blob], &[Code::Ok]).await {
                Ok(()) => return,
                Err(error) if error.code() == Code::Unavailable => {
                    // The original endpoint may be between reconnects. Retry
                    // the same immutable key and require a real acknowledgement.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("write with restored original pin failed: {error}"),
            }
        }
    })
    .await
    .expect("restored original did not resume writes");
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
