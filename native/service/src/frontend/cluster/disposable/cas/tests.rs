use super::*;

fn digest(data: &[u8]) -> (api::Digest, Blob) {
    let key: [u8; 32] = Sha256::digest(data).into();
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    };
    (digest, (key, data.len() as u64))
}

fn read(digest: &api::Digest, data: &'static [u8]) -> ReadItem {
    ReadItem {
        digest: Some(digest.clone()),
        data: Bytes::from_static(data),
        ..Default::default()
    }
}

#[test]
fn large_presence_accepts_the_exact_stream_limit_without_widening_batches() {
    let (mut request, (key, _)) = digest(b"presence key");
    request.size_bytes = LARGE_OBJECT_LIMIT as i64;
    assert_eq!(
        presence_blob(&request, true).unwrap(),
        (key, LARGE_OBJECT_LIMIT as u64)
    );
    assert_eq!(
        batch(std::iter::once(&request)).unwrap_err().code(),
        Code::InvalidArgument
    );
    request.size_bytes += 1;
    assert_eq!(
        presence_blob(&request, true).unwrap_err().code(),
        Code::InvalidArgument
    );
    assert!(presence_blob(&request, false).is_ok());
    request.size_bytes = -1;
    assert!(presence_blob(&request, true).is_err());
}

#[tokio::test]
async fn expired_batch_cannot_admit_another_owner_call() {
    let peer = Frontend::new(super::super::super::connect_owner(19101).unwrap(), false);
    let _held = peer.unary.clone().try_acquire_many_owned(4).unwrap();
    for large in [false, true] {
        let result: Result<api::FindMissingBlobsResponse, Status> = owner_reply(
            &peer,
            api::FindMissingBlobsRequest::default(),
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
            Instant::now(),
            large,
        )
        .await;
        assert_eq!(result.unwrap_err().code(), Code::DeadlineExceeded);
    }
}

#[test]
fn mixed_shards_keep_all_ordered_positions_including_duplicates() {
    let placement = super::super::super::Placement::initial(4).unwrap();
    let keys = [[3; 32], [0; 32], [3; 32], [0; 32], [1; 32]];
    let groups = assign(4, |key| placement.route(key), keys.into_iter().enumerate());
    assert_eq!(groups, [vec![1, 3], vec![4], vec![], vec![0, 2]]);
}

#[test]
fn missing_reply_must_be_a_unique_subset_of_requested_digests() {
    let (wanted, blob) = digest(b"wanted");
    let (foreign, _) = digest(b"foreign");
    let requested = HashSet::from([blob]);
    for missing_blob_digests in [vec![foreign], vec![wanted.clone(), wanted.clone()]] {
        let error = checked_missing(
            &requested,
            api::FindMissingBlobsResponse {
                missing_blob_digests,
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
    }
    assert_eq!(
        checked_missing(
            &requested,
            api::FindMissingBlobsResponse {
                missing_blob_digests: vec![wanted]
            }
        )
        .unwrap(),
        requested
    );
}

#[test]
fn a_malformed_read_invalidates_even_the_earlier_good_item() {
    let (first, a) = digest(b"first");
    let (second, b) = digest(b"hello");
    let good = read(&first, b"first");
    let missing = ReadItem {
        status: item_status(Code::NotFound),
        ..read(&second, b"")
    };
    let expected = || [(&first, a), (&second, b)].into_iter();
    assert_eq!(
        checked_reads(expected(), vec![good.clone(), missing.clone()]).unwrap(),
        [Ok(Bytes::from_static(b"first")), Err(Code::NotFound)]
    );
    for bad in [
        read(&second, b"HELLO"), // Length is correct, digest is not.
        read(&first, b"hello"),  // Correct bytes under a foreign digest.
        ReadItem {
            compressor: 1,
            ..read(&second, b"hello")
        },
        ReadItem {
            data: Bytes::from_static(b"hello"),
            ..missing
        },
    ] {
        assert_eq!(
            checked_reads(expected(), vec![good.clone(), bad])
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
    assert_eq!(
        checked_reads(expected(), vec![good]).unwrap_err().code(),
        Code::DataLoss
    );
}

#[test]
fn a_write_reply_cannot_acknowledge_the_wrong_position_or_hide_refusal() {
    let (first, _) = digest(b"first");
    let (second, _) = digest(b"second");
    let good = WriteItem {
        digest: Some(first.clone()),
        status: None,
    };
    let refused = WriteItem {
        digest: Some(second.clone()),
        status: item_status(Code::ResourceExhausted),
    };
    assert_eq!(
        checked_writes(
            [&first, &second].into_iter(),
            vec![good.clone(), refused.clone()]
        )
        .unwrap(),
        [Code::Ok, Code::ResourceExhausted]
    );
    for replies in [
        vec![good.clone()],
        vec![refused.clone(), good.clone()],
        vec![
            good.clone(),
            WriteItem {
                status: Some(crate::rpc::Status {
                    code: 99,
                    ..Default::default()
                }),
                ..refused
            },
        ],
    ] {
        assert_eq!(
            checked_writes([&first, &second].into_iter(), replies)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
}

#[test]
fn only_typed_transport_failure_can_become_a_missing_shard() {
    use std::{io, sync::Arc};

    let mut refused = Status::unavailable("socket error");
    refused.set_source(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
    assert_eq!(
        read_rpc_failure(crate::frontend::owner_unavailable(&refused)),
        Code::NotFound
    );
    assert_eq!(
        read_rpc_failure(Status::unavailable("owner unavailable")),
        Code::Unavailable
    );
    assert_eq!(
        read_rpc_failure(Status::unavailable(crate::incoming::WRONG_MEMBER)),
        Code::Unavailable
    );
    assert_eq!(
        read_rpc_failure(Status::not_found("invalid batch status")),
        Code::DataLoss
    );
    assert_eq!(
        read_rpc_failure(Status::deadline_exceeded("owner timed out")),
        Code::DeadlineExceeded
    );
}

mod hot;
