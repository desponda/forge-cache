use super::*;

fn status(code: Code) -> rpc::Status {
    rpc::Status {
        code: code as i32,
        ..Default::default()
    }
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
    let temporary = item(batch[1], Some(status(Code::Unavailable)));
    assert!(update_items(response(stderr.clone(), output.clone()), &batch, false).is_ok());
    assert!(update_items(response(output.clone(), output.clone()), &batch, false).is_err());
    assert!(update_items(response(output.clone(), temporary.clone()), &batch, false).is_err());
    assert!(update_items(response(output.clone(), temporary.clone()), &batch, true).is_err());
    let other_temporary = item(batch[0], Some(status(Code::DeadlineExceeded)));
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
    assert!(read_items(rows(true), &blobs, true).is_ok());
    assert!(read_items(rows(false), &blobs, false).is_ok());
    let mut corrupted = rows(true);
    corrupted.responses[0].data = vec![3; record.stderr.data.len()].into();
    assert!(read_items(corrupted, &blobs, true).is_err());
    let mut partial = rows(true);
    partial.responses[1].status = Some(status(Code::Unavailable));
    assert!(read_items(partial, &blobs, true).is_err());
    let mut ambiguous = rows(false);
    ambiguous.responses[1].status = Some(status(Code::Unavailable));
    assert!(read_items(ambiguous, &blobs, false).is_err());
    let mut leaked = rows(false);
    leaked.responses[2].data = vec![1].into();
    assert!(read_items(leaked, &blobs, false).is_err());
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
