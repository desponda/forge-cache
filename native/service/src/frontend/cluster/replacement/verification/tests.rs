use super::*;
use crate::{
    Cache, Store, api,
    cas_dir::Dir,
    frontend::cluster::{Authority, connect_owner_masked, rotation},
    incoming::member_header,
};
use prost::Message;
use sha2::{Digest, Sha256, digest::Output};
use std::time::Duration;

use super::super::copy::tests::{CANDIDATE, Lab};

const PAYLOAD: &[u8] = b"replacement verification debt payload";

fn ticket() -> (Key, u64) {
    (Sha256::digest(PAYLOAD).into(), PAYLOAD.len() as u64)
}

fn routes(lab: &Lab, dir: &Dir, action: bool) -> (Cluster, Cluster) {
    let mut store = Store::open(&dir.0, 4096, 32, 32).unwrap();
    store.queue_repairs(&[ticket()]).unwrap();
    if action {
        let (key, size) = ticket();
        let bytes = api::ActionResult {
            stdout_digest: Some(api::Digest {
                hash: format!("{:x}", Output::<Sha256>::from(key)),
                size_bytes: size as i64,
            }),
            ..Default::default()
        }
        .encode_to_vec();
        store.put_action([42; 32], 1, &bytes).unwrap();
    }
    let [left, right, candidate] = lab.peers.clone();
    let masked = crate::frontend::Frontend {
        owner: connect_owner_masked(lab.plan.port, true).unwrap(),
        replica: Some(member_header(&lab.plan.members[1])),
        ..candidate.clone()
    };
    let target = Cluster {
        spool: None,
        staging: None,
        ledger_generation: None,
        shards: Arc::new(vec![[left.clone(), candidate, right.clone()]]),
        actions: Authority::Local(Cache::new(store)),
        debt: None,
        tolerate_one: false,
        early_fallback: false,
        local_verify: false,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(rotation::Rotation::new(1)),
        placement: Arc::new(Placement::initial(1).unwrap()),
        metrics: None,
    };
    let source = Cluster {
        shards: Arc::new(vec![[left, masked, right]]),
        tolerate_one: true,
        ..target.clone()
    };
    (source, target)
}

async fn check(lab: &Lab, source: &Cluster, target: &Cluster) -> Result<Verification> {
    verify(
        source,
        target,
        &lab.plan,
        &[],
        Instant::now() + Duration::from_secs(8),
    )
    .await
}

fn assert_debt_preserved(source: &Cluster) {
    let backend = source.local_actions().unwrap();
    let debt = audit::read(&backend.store, |store| {
        store.pending_repairs(None).map_err(storage_error)
    })
    .unwrap();
    assert_eq!(debt, [ticket()]);
}

#[tokio::test]
async fn replacement_verification_rejects_debt_without_any_copy() {
    let lab = Lab::start([&[], &[], &[]], 4096, CANDIDATE).await;
    let dir = Dir::new();
    let (source, target) = routes(&lab, &dir, false);
    let error = check(&lab, &source, &target).await.unwrap_err();
    let status = error.downcast_ref::<Status>().unwrap();
    assert_eq!(status.code(), Code::DataLoss);
    assert!(status.message().contains("replacement debt"));
    assert_debt_preserved(&source);
    assert!((0..3).all(|slot| lab.payload(slot).is_empty()));
    lab.finish().await;
}

#[tokio::test]
async fn replacement_verification_preserves_headroom_and_retries_debt_on_release() {
    // Neither survivor lists it. Only the separately checked debt key can
    // discover that the independently pinned candidate still has a copy.
    let lab = Lab::start([&[], &[], &[PAYLOAD]], 4096, CANDIDATE).await;
    let dir = Dir::new();
    let (source, target) = routes(&lab, &dir, false);
    let slots = &lab.peers[0].transfers;
    let held = slots
        .try_acquire_many((slots.available_permits() - 1) as u32)
        .unwrap();
    let error = check(&lab, &source, &target).await.unwrap_err();
    let status = error.downcast_ref::<Status>().unwrap();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert!(status.message().contains("replacement debt"));
    assert_eq!(slots.available_permits(), 1);
    assert!(lab.payload(0).is_empty() && lab.payload(1).is_empty());
    assert_debt_preserved(&source);
    drop(held);

    let verdict = check(&lab, &source, &target).await.unwrap();
    assert_eq!(
        verdict,
        Verification {
            debt: 1,
            debt_copies: 2,
            ..Verification::default()
        }
    );
    assert!((0..3).all(|slot| lab.payload(slot) == PAYLOAD));
    assert_debt_preserved(&source);
    lab.finish().await;
}

#[tokio::test]
async fn replacement_verification_repairs_union_before_auditing_the_action() {
    let lab = Lab::start([&[PAYLOAD], &[], &[]], 4096, CANDIDATE).await;
    let dir = Dir::new();
    let (source, target) = routes(&lab, &dir, true);
    assert_eq!(
        check(&lab, &source, &target).await.unwrap(),
        Verification {
            scanned: 1,
            objects: 1,
            candidate_copies: 1,
            candidate_bytes: PAYLOAD.len() as u64,
            survivor_copies: 1,
            debt: 1,
            debt_copies: 0,
            actions: 1,
        }
    );
    assert!((0..3).all(|slot| lab.payload(slot) == PAYLOAD));
    assert_debt_preserved(&source);
    lab.finish().await;
}
