use super::*;
use tokio::time::sleep;
use tonic::Code;
use wire::google::bytestream::QueryWriteStatusRequest;

struct Case {
    small: Blob,
    absent: Blob,
    large: Blob,
    action: api::Digest,
}

impl Case {
    fn result(&self) -> api::ActionResult {
        api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "out".into(),
                digest: Some(self.large.digest.clone()),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn update(&self, result: api::ActionResult) -> api::UpdateActionResultRequest {
        api::UpdateActionResultRequest {
            action_digest: Some(self.action.clone()),
            action_result: Some(result),
            ..Default::default()
        }
    }
}

async fn verify(channel: &Channel, case: &Case, capabilities: &api::ServerCapabilities) {
    let mut caps = Capabilities::new(channel.clone());
    assert_eq!(
        &rpc(caps.get_capabilities(request(api::GetCapabilitiesRequest::default())))
            .await
            .unwrap(),
        capabilities
    );
    let digests = [&case.small, &case.absent, &case.large].map(|blob| blob.digest.clone());
    let mut cas = Cas::new(channel.clone());
    let missing = rpc(
        cas.find_missing_blobs(request(api::FindMissingBlobsRequest {
            blob_digests: digests.to_vec(),
            ..Default::default()
        })),
    )
    .await
    .unwrap();
    assert_eq!(
        missing.missing_blob_digests.as_slice(),
        std::slice::from_ref(&case.absent.digest)
    );
    let replies = rpc(cas.batch_read_blobs(request(api::BatchReadBlobsRequest {
        digests: digests.to_vec(),
        ..Default::default()
    })))
    .await
    .unwrap()
    .responses;
    assert_eq!(replies.len(), 3);
    let expected = [
        (Code::Ok, case.small.bytes.as_slice()),
        (Code::NotFound, &[]),
        (Code::Ok, &case.large.bytes),
    ];
    for ((reply, digest), (code, bytes)) in replies.iter().zip(digests).zip(expected) {
        assert_eq!(reply.digest.as_ref(), Some(&digest));
        assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), code as i32);
        assert_eq!(reply.data.as_ref(), bytes);
    }

    let mut stream = Stream::new(channel.clone());
    let query = |blob: &Blob| {
        request(QueryWriteStatusRequest {
            resource_name: blob.upload("query-fresh"),
        })
    };
    assert_eq!(
        rpc(stream.query_write_status(query(&case.absent)))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let reply = rpc(stream.query_write_status(query(&case.large)))
        .await
        .unwrap();
    assert!(reply.complete);
    assert_eq!(reply.committed_size, case.large.digest.size_bytes);
    read_exact(
        channel,
        case.large.read(65_534, 65_539),
        &case.large.bytes[65_534..131_073],
    )
    .await
    .unwrap();
    for offset in [case.large.bytes.len() - 1, case.large.bytes.len()] {
        read_exact(
            channel,
            case.large.read(offset as i64, i64::MAX),
            &case.large.bytes[offset..],
        )
        .await
        .unwrap();
    }

    let action = rpc(Action::new(channel.clone()).get_action_result(request(
        api::GetActionResultRequest {
            action_digest: Some(case.action.clone()),
            ..Default::default()
        },
    )))
    .await
    .unwrap();
    assert_eq!(action.output_files, case.result().output_files);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_frontends_match_owner_and_reconnect_without_local_state() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let work = root.store("stateless").unwrap();
    let owner = storage(&root, &dir, 0);
    let port = owner.ready.address.port();
    let a = frontend(&root, &work, port);
    let b = frontend(&root, &work, port);
    assert_ne!(owner.ready.address, a.ready.address);
    assert_ne!(owner.ready.address, b.ready.address);
    assert_ne!(a.ready.address, b.ready.address);
    let direct = connect(owner.ready.address).await;
    let left = connect(a.ready.address).await;
    let right = connect(b.ready.address).await;
    let caps = rpc(Capabilities::new(direct.clone())
        .get_capabilities(request(api::GetCapabilitiesRequest::default())))
    .await
    .unwrap();
    let case = Case {
        small: Blob::new(b"stored"),
        absent: Blob::new(b"absent"),
        large: Blob::large(),
        action: Blob::new(b"action").digest,
    };

    for (id, channel) in [&direct, &left, &right].into_iter().enumerate() {
        let replies = rpc(Cas::new(channel.clone()).batch_update_blobs(request(
            api::BatchUpdateBlobsRequest {
                requests: vec![
                    case.small.put(),
                    api::batch_update_blobs_request::Request {
                        digest: Some(case.absent.digest.clone()),
                        ..case.small.put()
                    },
                ],
                ..Default::default()
            },
        )))
        .await
        .unwrap()
        .responses;
        assert_eq!(replies.len(), 2);
        for ((reply, blob), code) in replies
            .iter()
            .zip([&case.small, &case.absent])
            .zip([Code::Ok, Code::InvalidArgument])
        {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), code as i32);
        }
        assert_eq!(
            upload(channel, &case.absent, &format!("invalid-{id}"), true)
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(
            rpc(Action::new(channel.clone())
                .update_action_result(request(case.update(case.result()))))
            .await
            .unwrap_err()
            .code(),
            Code::FailedPrecondition
        );
    }
    upload(&left, &case.large, "valid", false).await.unwrap();
    rpc(Action::new(right.clone()).update_action_result(request(case.update(case.result()))))
        .await
        .unwrap();
    for channel in [&direct, &left, &right] {
        verify(channel, &case, &caps).await;
    }
    drop(direct);
    stop(owner);

    for channel in [&left, &right] {
        assert_eq!(
            rpc(
                Cas::new(channel.clone()).batch_read_blobs(request(api::BatchReadBlobsRequest {
                    digests: vec![case.small.digest.clone()],
                    ..Default::default()
                }))
            )
            .await
            .unwrap_err()
            .code(),
            Code::Unavailable
        );
        assert_eq!(
            rpc(Action::new(channel.clone())
                .update_action_result(request(case.update(api::ActionResult::default()))))
            .await
            .unwrap_err()
            .code(),
            Code::Unavailable
        );
    }
    let reopened = storage(&root, &dir, port);
    for channel in [&left, &right] {
        let mut cas = Cas::new(channel.clone());
        timeout(START, async {
            loop {
                match rpc(
                    cas.find_missing_blobs(request(api::FindMissingBlobsRequest {
                        blob_digests: vec![case.small.digest.clone()],
                        ..Default::default()
                    })),
                )
                .await
                {
                    Ok(reply) => {
                        assert!(reply.missing_blob_digests.is_empty());
                        break;
                    }
                    Err(status) if status.code() == Code::Unavailable => {
                        sleep(Duration::from_millis(100)).await
                    }
                    Err(status) => panic!("unexpected reconnect status: {status}"),
                }
            }
        })
        .await
        .expect("find-missing reconnect deadline");
        verify(channel, &case, &caps).await;
    }
    let direct = connect(reopened.ready.address).await;
    verify(&direct, &case, &caps).await;
    drop((direct, left, right));
    stop(a);
    stop(b);
    stop(reopened);
    empty_work(&work);
}
