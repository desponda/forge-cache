use super::*;
use api::{batch_read_blobs_response as reads, batch_update_blobs_response as writes};

fn status(code: Code) -> Option<rpc::Status> {
    Some(rpc::Status {
        code: code as i32,
        ..Default::default()
    })
}

fn returned(blob: &Blob) -> reads::Response {
    reads::Response {
        digest: Some(blob.digest.clone()),
        data: blob.data.clone().into(),
        ..Default::default()
    }
}

#[test]
fn matches_independent_seed_and_write_fingerprints() {
    // Independently computed from the fixed little-endian guest-load-v1 corpus.
    for (index, hex) in [
        (
            0,
            "3609ba704a8d7a3f33d830380138404b83e09a0b8d2e0170423a403f496f6e14",
        ),
        (
            31,
            "3383a9e4f9ea7f4c16c442190ce1e84d16e4bdb25d6d30d4b3269e030188bca2",
        ),
        (
            48,
            "64a0ed0b89ee93d73dd37eda7cb8380dc0ef5bb29e04337ef5f9c64ffc8797f7",
        ),
    ] {
        let blob = Blob::at(index);
        assert_eq!(blob.digest.size_bytes, 131_072);
        assert_eq!(blob.digest.hash, hex);
    }
}

#[test]
fn acknowledges_only_one_exact_successful_item() {
    let blob = Blob::at(48);
    let response = writes::Response {
        digest: Some(blob.digest.clone()),
        ..Default::default()
    };
    let check = |responses| check_upload(&blob.digest, BatchUpdateBlobsResponse { responses });
    assert_eq!(check(vec![response.clone()]), Ok(()));
    assert!(matches!(check(vec![]), Err(Failure::Integrity(_))));
    assert!(matches!(
        check(vec![response.clone(), response.clone()]),
        Err(Failure::Integrity(_))
    ));

    let mut bad_size = response.clone();
    bad_size.digest.as_mut().unwrap().size_bytes -= 1;
    bad_size.status = status(Code::Unavailable);
    assert!(matches!(check(vec![bad_size]), Err(Failure::Integrity(_))));

    let unavailable = writes::Response {
        status: status(Code::Unavailable),
        ..response.clone()
    };
    assert_eq!(
        check(vec![unavailable]),
        Err(Failure::Outage(Code::Unavailable))
    );
    let refused = writes::Response {
        status: status(Code::ResourceExhausted),
        ..response
    };
    assert_eq!(check(vec![refused]), Err(Failure::Pressure));
}

#[test]
fn seed_or_ack_read_requires_every_digest_and_every_byte() {
    let blobs = [Blob::at(0), Blob::at(91)];
    let first = returned(&blobs[0]);
    let last = returned(&blobs[1]);
    let check = |responses| check_read(&blobs, BatchReadBlobsResponse { responses });
    assert_eq!(check(vec![last.clone(), first.clone()]), Ok(()));
    assert!(matches!(
        check(vec![first.clone(), first.clone()]),
        Err(Failure::Integrity(_))
    ));

    let missing = reads::Response {
        data: Default::default(),
        status: status(Code::NotFound),
        ..first.clone()
    };
    assert!(matches!(
        check(vec![missing, last.clone()]),
        Err(Failure::Integrity(_))
    ));
    let outage = reads::Response {
        data: Default::default(),
        status: status(Code::Unavailable),
        ..first
    };
    assert_eq!(
        check(vec![outage.clone(), last.clone()]),
        Err(Failure::Outage(Code::Unavailable))
    );

    let mut corrupt = last;
    let mut bytes = corrupt.data.to_vec();
    bytes[BLOB_BYTES - 1] ^= 1;
    corrupt.data = bytes.into();
    assert!(matches!(
        check(vec![outage, corrupt]),
        Err(Failure::Integrity(_))
    ));
}

#[test]
fn expired_reply_cannot_pass_or_hide_corruption() {
    let expired = Instant::now();
    assert_eq!(on_time(expired, Ok(())), Err(Failure::Deadline));
    let integrity = Err(Failure::Integrity("wrong bytes"));
    assert_eq!(on_time::<()>(expired, integrity), integrity);
}

#[tokio::test]
async fn observed_late_ack_reaches_exact_audit_and_silent_timeout_does_not() {
    let expired = Instant::now() - Duration::from_secs(1);
    let elapsed = Duration::from_secs(1);
    let blob = Blob::at(48);
    let reply = BatchUpdateBlobsResponse {
        responses: vec![writes::Response {
            digest: Some(blob.digest.clone()),
            ..Default::default()
        }],
    };

    // Fix the order explicitly: an exact reply is available to validation
    // after the deadline, while a separate RPC stays silent throughout.
    let observed = call(
        expired,
        std::future::ready(Ok(Response::new(reply.clone()))),
    )
    .await
    .unwrap();
    let mut malformed = reply;
    malformed.responses[0].digest.as_mut().unwrap().size_bytes -= 1;
    assert!(matches!(
        upload_timing(&blob.digest, malformed, expired),
        Err(Failure::Integrity(_)),
    ));
    let late = upload_timing(&blob.digest, observed, expired);
    assert_eq!(late, Ok(Timing::Late));

    let mut state = crate::Run::new(Instant::now());
    state
        .record_write_result(48, blob.digest.hash.clone(), elapsed, late)
        .unwrap();
    let silent: Result<BatchUpdateBlobsResponse> = call(expired, std::future::pending()).await;
    assert_eq!(
        state.record_write_result(
            49,
            Blob::at(49).digest.hash,
            elapsed,
            silent.map(|_| unreachable!())
        ),
        Err(Failure::Deadline)
    );
    assert_eq!(state.attempts_without_ack, 1);
    assert_eq!(state.write.report()["late"]["count"], 1);
    assert_eq!(state.write.report()["ok"]["count"], 0);
    assert_eq!(state.write.report()["failed"]["count"], 1);

    let audited = state.audit_batch().unwrap();
    assert_eq!(audited.len(), 1);
    assert_eq!(audited[0].digest, blob.digest);
    assert_eq!(
        check_read(
            &audited,
            BatchReadBlobsResponse {
                responses: vec![returned(&blob)]
            }
        ),
        Ok(())
    );
    assert!(matches!(
        check_read(&audited, BatchReadBlobsResponse { responses: vec![] }),
        Err(Failure::Integrity(_))
    ));
}
