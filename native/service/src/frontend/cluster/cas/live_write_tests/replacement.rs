use super::*;
use crate::{
    api::action_cache_server::ActionCache,
    frontend::cluster::{connect_owner_masked, live::Bridge},
};
use forge_service::store::{ReplacementIntent, ReplacementPlan};

const WAIT: Duration = Duration::from_secs(3);
const CANDIDATE: usize = 3;
const SURVIVORS: [usize; 2] = [0, 2];

async fn replacement(
    faults: [Fault; 3],
    upload_gate: Option<Arc<Notify>>,
) -> (Fixture, Arc<Bridge>) {
    let mut servers = JoinSet::new();
    let mut ports = [0; 3];
    let visits = Arc::new(Mutex::new(Vec::new()));
    let proof = Arc::new(Mutex::new([Proof::Complete; 2]));
    for (slot, (port, fault)) in ports.iter_mut().zip(faults).enumerate() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let member = if slot == 1 { CANDIDATE } else { slot };
        let identity = crate::incoming::member_header(&[member as u8 + 1; 32]);
        let fake = Owner {
            member,
            identity: identity.to_str().unwrap().parse().unwrap(),
            visits: visits.clone(),
            fault,
            proof: proof.clone(),
            upload_gate: upload_gate.clone(),
        };
        servers.spawn(async move {
            Server::builder()
                .layer(crate::incoming::AdmissionLayer::new(Some(identity)))
                .add_service(ContentAddressableStorageServer::new(fake.clone()))
                .add_service(ByteStreamServer::new(fake))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    let intent = ReplacementIntent {
        id: 1,
        plan: ReplacementPlan {
            current: (1, [0x11; 32]),
            next: (2, [0x22; 32]),
            group: 0,
            slot: 1,
            port: ports[1],
            members: [[1; 32], [2; 32], [3; 32]],
            candidate: [4; 32],
        },
    };
    let dir = crate::cas_dir::Dir::new();
    let mut store = crate::Store::open(&dir.0, 1 << 20, 32, 64).unwrap();
    store
        .accept_placement(intent.plan.current.0, intent.plan.current.1)
        .unwrap();
    store.begin_replacement(intent).unwrap();
    let mut successor = connect(vec![ports]).unwrap();
    for (peer, pin) in successor[0].iter_mut().zip([[1; 32], [4; 32], [3; 32]]) {
        peer.replica = Some(crate::incoming::member_header(&pin));
    }
    let mut masked = successor.clone();
    masked[0][1].owner = connect_owner_masked(ports[1], true).unwrap();
    masked[0][1].replica = Some(crate::incoming::member_header(&[2; 32]));
    let mut router = Cluster {
        spool: None,
        shards: Arc::new(masked),
        actions: Authority::Local(crate::Cache::new(store)),
        staging: None,
        ledger_generation: None,
        debt: None,
        tolerate_one: true,
        early_fallback: false,
        local_verify: false,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(rotation::Rotation::new(1)),
        placement: Arc::new(Placement::initial(1).unwrap()),
        metrics: None,
    };
    let target = Cluster {
        shards: Arc::new(successor),
        ..router.clone()
    };
    let bridge = Bridge::replacement(&router, target, intent).unwrap();
    router.staging = Some(bridge.clone());
    (
        Fixture {
            servers,
            visits,
            proof,
            router,
            _action_dir: Some(dir),
        },
        bridge,
    )
}

#[tokio::test]
async fn behind_cursor_writes_stage_at_same_slot_and_status_stays_masked() {
    // The new payload sorts before the already-passed key. Both digests
    // stay in group zero, so the growth moved-key predicate would miss it.
    let cursor = <[u8; 32]>::from(Sha256::digest(STAYS));
    let late = [MOVES, REJECTED].map(|data| <[u8; 32]>::from(Sha256::digest(data)));
    assert!(late.into_iter().all(|digest| digest < cursor));
    let (mut fixture, _) = replacement([Fault::None; 3], None).await;
    let ack = fixture.batch(vec![put(MOVES), put(MOVES)]).await.unwrap();
    assert_eq!(ack.len(), 2);
    assert!(
        ack.iter()
            .all(|item| code(item.status.as_ref()) == Code::Ok)
    );
    fixture.check_visits(
        [CANDIDATE, SURVIVORS[0], SURVIVORS[1]]
            .map(|member| Visit::Batch(member, vec![put(MOVES), put(MOVES)]))
            .into(),
    );
    fixture.check_debt(&[MOVES]);

    let mut client = fixture.bytestream().await;
    let frame = upload_frame(REJECTED);
    let reply = tokio::time::timeout(WAIT, client.write(tokio_stream::iter([frame.clone()])))
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, REJECTED.len() as i64);
    fixture.check_visits(
        [CANDIDATE, SURVIVORS[0], SURVIVORS[1]]
            .map(|member| Visit::Upload(member, frame.clone()))
            .into(),
    );
    fixture.check_debt(&[MOVES, REJECTED]);

    let result = tokio::time::timeout(
        WAIT,
        client.query_write_status(QueryWriteStatusRequest {
            resource_name: frame.resource_name.clone(),
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    assert!(result.complete);
    assert_eq!(result.committed_size, REJECTED.len() as i64);
    fixture.check_visits(
        SURVIVORS
            .map(|member| Visit::Status(member, frame.resource_name.clone()))
            .into(),
    );

    let digest = put(MOVES).digest.unwrap();
    assert!(
        fixture
            .missing(std::slice::from_ref(&digest))
            .await
            .unwrap()
            .is_empty()
    );
    fixture
        .finish(
            SURVIVORS
                .map(|member| Visit::Lookup(member, vec![digest.clone()]))
                .into(),
        )
        .await;
}

#[tokio::test]
async fn candidate_or_second_slot_failure_never_falls_back_or_records_debt() {
    for (faults, visits) in [
        ([Fault::None, Fault::FailRpc, Fault::None], &[CANDIDATE][..]),
        (
            [Fault::None, Fault::None, Fault::FailRpc],
            &[CANDIDATE, 0, 2][..],
        ),
    ] {
        let (mut fixture, bridge) = replacement(faults, None).await;
        let failure = fixture.batch(vec![put(MOVES)]).await.unwrap_err();
        assert_eq!(failure.code(), Code::Unavailable);
        fixture.check_visits(
            visits
                .iter()
                .map(|&member| Visit::Batch(member, vec![put(MOVES)]))
                .collect(),
        );
        fixture.check_debt(&[]);

        let mut client = fixture.bytestream().await;
        let frame = upload_frame(STAYS);
        let failure = tokio::time::timeout(WAIT, client.write(tokio_stream::iter([frame.clone()])))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(failure.code(), Code::Unavailable);
        fixture.check_debt(&[]);
        assert!(
            bridge.publish(),
            "replacement failure did not elect growth rollback"
        );
        fixture
            .finish(
                visits
                    .iter()
                    .map(|&member| Visit::Upload(member, frame.clone()))
                    .collect(),
            )
            .await;
    }
}

#[tokio::test]
async fn candidate_item_refusal_is_never_reset_to_a_success() {
    let (fixture, _) = replacement(
        [
            Fault::None,
            Fault::TransientItems(Code::Unavailable),
            Fault::None,
        ],
        None,
    )
    .await;
    let batch = [REJECTED, MOVES, PERMANENT, REJECTED].map(put);
    let replies = fixture.batch(batch.clone().into()).await.unwrap();
    assert_eq!(replies.len(), batch.len());
    for ((reply, sent), expected) in replies.iter().zip(&batch).zip([
        Code::Unavailable,
        Code::Ok,
        Code::DataLoss,
        Code::Unavailable,
    ]) {
        assert_eq!(reply.digest, sent.digest);
        assert_eq!(code(reply.status.as_ref()), expected);
    }
    fixture.check_debt(&[MOVES]);
    fixture
        .finish(vec![
            Visit::Batch(CANDIDATE, batch.into()),
            Visit::Batch(SURVIVORS[0], vec![put(MOVES)]),
            Visit::Batch(SURVIVORS[1], vec![put(MOVES)]),
        ])
        .await;
}

#[tokio::test]
async fn publish_fences_new_writes_and_waits_for_a_canceled_candidate_rpc() {
    let entered = Arc::new(Notify::new());
    let (mut fixture, bridge) = replacement(
        [Fault::None, Fault::StallUpload, Fault::None],
        Some(entered.clone()),
    )
    .await;
    let mut client = fixture.bytestream().await;
    let frame = upload_frame(MOVES);
    let mut upload = Box::pin(client.write(tokio_stream::iter([frame.clone()])));
    tokio::time::timeout(WAIT, async {
        tokio::select! {
            reply = &mut upload => panic!("candidate unexpectedly finished: {reply:?}"),
            _ = entered.notified() => {}
        }
    })
    .await
    .unwrap();

    assert!(bridge.publish());
    assert_eq!(
        bridge
            .drain_mutations(Instant::now())
            .await
            .unwrap_err()
            .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        fixture.batch(vec![put(STAYS)]).await.unwrap_err().code(),
        Code::Aborted
    );
    // Cancel the ingress RPC while the candidate still owns its body.
    drop(upload);
    bridge.drain_mutations(Instant::now() + WAIT).await.unwrap();
    fixture.check_debt(&[]);
    fixture.finish(vec![Visit::Upload(CANDIDATE, frame)]).await;
}

#[tokio::test]
async fn action_commit_requires_the_successor_closure() {
    for fault in [Fault::None, Fault::ReadMissing] {
        let (fixture, _) = replacement([Fault::None, fault, Fault::None], None).await;
        let digest = put(MOVES).digest.unwrap();
        let action = put(b"replacement action").digest.unwrap();
        let result = api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "out".into(),
                digest: Some(digest.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let update =
            fixture
                .router
                .update_action_result(Request::new(api::UpdateActionResultRequest {
                    action_digest: Some(action.clone()),
                    action_result: Some(result.clone()),
                    ..Default::default()
                }));
        let (key, size) = parse(&action).unwrap();
        let reply = tokio::time::timeout(WAIT, update).await.unwrap();
        let saved = {
            let backend = fixture
                .router
                .local_actions()
                .unwrap()
                .store
                .read()
                .unwrap();
            let crate::Backend::Standard(store) = &*backend else {
                unreachable!()
            };
            store.get_action(key, size).unwrap()
        };
        let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
        if matches!(fault, Fault::None) {
            assert_eq!(reply.unwrap().into_inner(), result);
            assert!(saved.is_some());
            fixture.check_debt(&[MOVES]);
            fixture
                .finish(
                    [0, CANDIDATE, 2]
                        .map(|member| Visit::Read(member, blob.clone()))
                        .into(),
                )
                .await;
        } else {
            assert_eq!(reply.unwrap_err().code(), Code::FailedPrecondition);
            assert!(saved.is_none());
            fixture.check_debt(&[]);
            fixture
                .finish(
                    [0, CANDIDATE]
                        .map(|member| Visit::Read(member, blob.clone()))
                        .into(),
                )
                .await;
        }
    }
}

#[tokio::test]
async fn stale_bridge_cannot_publish_debt_against_a_prepared_intent() {
    let (fixture, _) = replacement([Fault::None; 3], None).await;
    {
        let actions = fixture.router.local_actions().unwrap();
        let mut backend = actions.store.write().unwrap();
        let crate::Backend::Standard(store) = &mut *backend else {
            unreachable!()
        };
        let intent = store.replacement_state().unwrap().active.unwrap().intent;
        // Deliberately leave the volatile route on the old bridge after the
        // durable phase changes, as an independently held snapshot could be.
        store.prepare_replacement(intent).unwrap();
    }
    let error = fixture.batch(vec![put(MOVES)]).await.unwrap_err();
    assert_eq!(error.code(), Code::Aborted);
    fixture.check_debt(&[]);
    fixture
        .finish(
            [CANDIDATE, SURVIVORS[0], SURVIVORS[1]]
                .map(|member| Visit::Batch(member, vec![put(MOVES)]))
                .into(),
        )
        .await;
}
