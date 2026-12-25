use super::*;

fn status(code: Code) -> rpc::Status {
    rpc::Status {
        code: code as i32,
        ..Default::default()
    }
}

fn replica_refusal(code: Code) -> rpc::Status {
    rpc::Status {
        message: "replica operation failed".into(),
        ..status(code)
    }
}

fn wire_status(code: &'static str, reason: &'static str) -> Status {
    use tonic::codegen::http::{HeaderMap, HeaderValue};
    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", HeaderValue::from_static(code));
    headers.insert("grpc-message", HeaderValue::from_static(reason));
    Status::from_header_map(&headers).unwrap()
}

fn attach_transport_source(mut status: Status) -> Status {
    status.set_source(std::sync::Arc::new(std::io::Error::from(
        std::io::ErrorKind::ConnectionRefused,
    )));
    status
}

#[test]
fn retryable_rpc_refusals_require_server_reason_and_no_transport_source() {
    let metadata = wire_status("14", "metadata%20quorum%20unavailable");
    let owner = wire_status("14", "owner%20unavailable");
    let owner_timeout = wire_status("4", "owner%20timed%20out");
    for op in [
        "BatchUpdateBlobs",
        "ByteStream.Write",
        "GetActionResult",
        "UpdateActionResult",
    ] {
        for explicit in [&metadata, &owner, &owner_timeout] {
            assert!(expect_error::<()>(op, Err(explicit.clone()), RETRYABLE).is_ok());
            let local = attach_transport_source(explicit.clone());
            assert!(expect_error::<()>(op, Err(local), RETRYABLE).is_err());
        }
        for incidental in [
            Status::unavailable("grpc-status header missing, mapped from HTTP status code 503"),
            Status::unavailable("owner channel retiring"),
            Status::unavailable("wrong storage member"),
            Status::deadline_exceeded("metadata quorum unavailable"),
            Status::deadline_exceeded("Timeout expired"),
        ] {
            assert!(expect_error::<()>(op, Err(incidental), RETRYABLE).is_err());
        }
        assert!(expect_error(op, Ok(()), RETRYABLE).is_err());
    }
}

#[test]
fn owner_outage_requires_an_owner_refusal_instead_of_metadata_or_disconnect() {
    for op in ["FindMissingBlobs", "ByteStream.Read"] {
        for explicit in [
            wire_status("14", "owner%20unavailable"),
            wire_status("4", "owner%20timed%20out"),
        ] {
            assert!(expect_owner_refusal::<()>(op, Err(explicit.clone())).is_ok());
            assert!(
                expect_owner_refusal::<()>(op, Err(attach_transport_source(explicit))).is_err()
            );
        }
        let metadata = wire_status("14", "metadata%20quorum%20unavailable");
        assert!(expect_owner_refusal::<()>(op, Err(metadata)).is_err());
    }
}

#[test]
fn unpublished_action_requires_the_dependency_refusal() {
    let expected = &[Code::FailedPrecondition];
    let unpublished = wire_status("9", "missing%20or%20unsupported%20action%20output");
    assert!(expect_error::<()>("UpdateActionResult", Err(unpublished), expected).is_ok());
    let startup = wire_status("9", "catalog%20configuration%20mismatch");
    assert!(expect_error::<()>("UpdateActionResult", Err(startup), expected).is_err());
}

#[test]
fn owner_outage_requires_empty_retryable_batch_items() {
    let record = Record::new(0);
    let blobs = record.blobs();
    let response = api::BatchReadBlobsResponse {
        responses: blobs
            .map(|blob| api::batch_read_blobs_response::Response {
                digest: Some(blob.digest.clone()),
                status: Some(replica_refusal(Code::Unavailable)),
                ..Default::default()
            })
            .into(),
    };
    assert!(refused_read_items(response.clone(), blobs).is_ok());

    let mut staged = response.clone();
    staged.responses[1].data = vec![1].into();
    assert!(refused_read_items(staged, blobs).is_err());
    let mut incidental = response.clone();
    incidental.responses[1].status = Some(status(Code::Unavailable));
    assert!(refused_read_items(incidental, blobs).is_err());
    let mut missing = response.clone();
    missing.responses[1].status = Some(status(Code::NotFound));
    assert!(refused_read_items(missing, blobs).is_err());
    let mut duplicate = response;
    duplicate.responses[1] = duplicate.responses[0].clone();
    assert!(refused_read_items(duplicate, blobs).is_err());
}

#[test]
fn owner_audit_requires_one_well_formed_replica_identity() {
    let mut headers = MetadataMap::new();
    assert!(owner_identity(&headers).is_err());
    for malformed in ["ab".repeat(31), "AB".repeat(32), "gh".repeat(32)] {
        headers.insert(REPLICA, malformed.parse().unwrap());
        assert!(owner_identity(&headers).is_err());
    }
    let id: MetadataValue<Ascii> = "ab".repeat(32).parse().unwrap();
    headers.insert(REPLICA, id.clone());
    assert_eq!(owner_identity(&headers).unwrap(), id);
    headers.append(REPLICA, id);
    assert!(owner_identity(&headers).is_err());
}

#[test]
fn batch_acknowledgements_bind_every_digest_and_status() {
    let record = Record::new(3);
    let batch = [&record.output, &record.stderr];
    let item = |blob: &Blob, status| api::batch_update_blobs_response::Response {
        digest: Some(blob.digest.clone()),
        status,
    };
    let response = |a, b| api::BatchUpdateBlobsResponse {
        responses: vec![a, b],
    };
    let output = item(batch[0], None);
    let stderr = item(batch[1], Some(status(Code::Ok)));
    let temporary = item(batch[1], Some(replica_refusal(Code::Unavailable)));
    assert!(update_items(response(stderr.clone(), output.clone()), &batch, false).is_ok());
    assert!(update_items(response(output.clone(), output.clone()), &batch, false).is_err());
    assert!(update_items(response(output.clone(), temporary.clone()), &batch, false).is_err());
    assert!(update_items(response(output.clone(), temporary.clone()), &batch, true).is_err());
    let other_temporary = item(batch[0], Some(replica_refusal(Code::DeadlineExceeded)));
    assert!(
        update_items(
            response(
                other_temporary.clone(),
                item(batch[1], Some(status(Code::Unavailable)))
            ),
            &batch,
            true
        )
        .is_err()
    );
    assert!(update_items(response(other_temporary.clone(), temporary), &batch, true).is_ok());
    assert!(
        update_items(
            response(
                other_temporary,
                item(batch[1], Some(status(Code::NotFound)))
            ),
            &batch,
            true
        )
        .is_err()
    );
    let mut wrong_size = stderr;
    wrong_size.digest.as_mut().unwrap().size_bytes += 1;
    assert!(update_items(response(wrong_size, output), &batch, false).is_err());
}

#[test]
fn batch_reads_require_exact_content_or_definitive_empty_misses() {
    let record = Record::new(4);
    let blobs = record.blobs();
    let rows = |present| api::BatchReadBlobsResponse {
        responses: blobs
            .iter()
            .rev()
            .map(|blob| api::batch_read_blobs_response::Response {
                digest: Some(blob.digest.clone()),
                data: if present {
                    blob.data.clone().into()
                } else {
                    Default::default()
                },
                status: (!present).then(|| status(Code::NotFound)),
                compressor: 0,
            })
            .collect(),
    };
    let present = blobs.map(|blob| (blob, true));
    let absent = blobs.map(|blob| (blob, false));
    assert!(read_items(rows(true), present).is_ok());
    assert!(read_items(rows(false), absent).is_ok());
    let mut corrupted = rows(true);
    corrupted.responses[0].data = vec![3; record.stderr.data.len()].into();
    assert!(read_items(corrupted, present).is_err());
    let mut partial = rows(true);
    partial.responses[1].status = Some(status(Code::Unavailable));
    assert!(read_items(partial, present).is_err());
    let mut ambiguous = rows(false);
    ambiguous.responses[1].status = Some(status(Code::Unavailable));
    assert!(read_items(ambiguous, absent).is_err());
    let mut leaked = rows(false);
    leaked.responses[2].data = vec![1].into();
    assert!(read_items(leaked, absent).is_err());
}

#[test]
fn singleton_contention_reply_must_bind_the_exact_digest() {
    let record = Record::new(5);
    let blob = &record.output;
    let mut item = api::batch_update_blobs_response::Response {
        digest: Some(blob.digest.clone()),
        status: Some(rpc::Status {
            code: Code::Aborted as i32,
            message: "catalog contention".into(),
            ..Default::default()
        }),
    };
    let response = |item| api::BatchUpdateBlobsResponse {
        responses: vec![item],
    };
    let refusal = single_update_item(response(item.clone()), blob)
        .unwrap()
        .unwrap_err();
    assert_eq!(refusal.code(), Code::Aborted);
    assert_eq!(refusal.message(), "catalog contention");
    item.digest.as_mut().unwrap().size_bytes += 1;
    assert!(single_update_item(response(item), blob).is_err());
}

#[test]
fn mixed_read_keeps_equal_hashes_with_distinct_lengths_separate() {
    let record = Record::new(6);
    let exact = &record.output;
    let mut digest = exact.digest.clone();
    digest.size_bytes += 1;
    let wrong = Blob {
        digest,
        data: Vec::new(),
    };
    let hit = api::batch_read_blobs_response::Response {
        digest: Some(exact.digest.clone()),
        data: exact.data.clone().into(),
        ..Default::default()
    };
    let miss = api::batch_read_blobs_response::Response {
        digest: Some(wrong.digest.clone()),
        status: Some(status(Code::NotFound)),
        ..Default::default()
    };
    let wanted = [(exact, true), (&wrong, false)];
    let reply = |a, b| api::BatchReadBlobsResponse {
        responses: vec![a, b],
    };
    assert!(read_items(reply(miss, hit.clone()), wanted).is_ok());
    assert!(read_items(reply(hit.clone(), hit.clone()), wanted).is_err());
    let mut aliased = hit.clone();
    aliased.digest = Some(wrong.digest.clone());
    assert!(read_items(reply(hit, aliased), wanted).is_err());
}

#[test]
fn presence_validation_rejects_duplicate_wrong_size_and_false_miss() {
    let record = Record::new(5);
    let file = record.output.digest;
    let stdout = record.stdout.digest;
    let expected = [file.clone(), stdout.clone()];
    assert!(missing_items(&[stdout.clone(), file.clone()], &expected).is_ok());
    assert!(missing_items(&[file.clone(), file.clone()], &expected).is_err());
    let mut wrong_size = stdout;
    wrong_size.size_bytes += 1;
    assert!(missing_items(&[file.clone(), wrong_size], &expected).is_err());
    assert!(missing_items(&[file], &[]).is_err());
}
