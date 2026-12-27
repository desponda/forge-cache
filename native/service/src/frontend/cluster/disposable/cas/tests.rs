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
    let groups = Groups::assign(4, |key| placement.route(key), keys.into_iter().enumerate());
    assert_eq!(
        groups.ordered().collect::<Vec<_>>(),
        [(0, vec![1, 3]), (1, vec![4]), (3, vec![0, 2])]
    );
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

#[tokio::test]
async fn disposable_batch_read_requests_each_digest_once_and_keeps_all_positions() {
    use crate::{
        Cache, Store,
        cas_dir::Dir,
        frontend::cluster::{Placement, connect_owner},
        incoming::{AdmissionLayer, REPLICA, member_header},
    };
    use api::content_addressable_storage_server::ContentAddressableStorageServer;
    use std::{
        net::Ipv4Addr,
        sync::{Arc, Mutex},
    };
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    const PIN: [u8; 32] = [19; 32];
    const DATA: &[u8] = b"verified bytes";
    const OTHER: &[u8] = b"other blob";

    struct Owner {
        batches: Arc<Mutex<Vec<Vec<api::Digest>>>>,
    }

    #[tonic::async_trait]
    impl ContentAddressableStorage for Owner {
        async fn find_missing_blobs(
            &self,
            _: Request<api::FindMissingBlobsRequest>,
        ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
            panic!("read issued a presence query")
        }

        async fn batch_update_blobs(
            &self,
            _: Request<api::BatchUpdateBlobsRequest>,
        ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
            panic!("read issued a write")
        }

        async fn batch_read_blobs(
            &self,
            request: Request<api::BatchReadBlobsRequest>,
        ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
            let pin = member_header(&PIN);
            assert_eq!(
                request.metadata().get(REPLICA).unwrap().as_bytes(),
                pin.as_bytes()
            );
            assert_eq!(request.metadata().get_all(REPLICA).iter().count(), 1);

            let digests = request.into_inner().digests;
            let call = {
                let mut batches = self.batches.lock().unwrap();
                assert!(batches.len() < 4, "unexpected owner read");
                batches.push(digests.clone());
                batches.len()
            };
            let (good, _) = digest(DATA);
            let (busy, _) = digest(b"busy");
            let (other, _) = digest(OTHER);
            let responses = digests
                .iter()
                .map(|requested| {
                    if *requested == good {
                        // A later RPC must go back to the owner and reject a
                        // same-length corrupt reply, even when all keys repeat.
                        return read(requested, if call == 2 { b"corrupt bytes!" } else { DATA });
                    }
                    if *requested == other {
                        return read(requested, if call == 4 { b"wrong blob" } else { OTHER });
                    }
                    let code = if *requested == busy {
                        Code::ResourceExhausted
                    } else {
                        Code::NotFound
                    };
                    ReadItem {
                        status: item_status(code),
                        ..read(requested, b"")
                    }
                })
                .collect();
            Ok(Response::new(api::BatchReadBlobsResponse { responses }))
        }
    }

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut peer = Frontend::new(
        connect_owner(listener.local_addr().unwrap().port()).unwrap(),
        false,
    );
    peer.replica = Some(member_header(&PIN));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let owner = Owner {
        batches: batches.clone(),
    };
    let task = tokio::spawn(async move {
        Server::builder()
            .layer(AdmissionLayer::new(Some(member_header(&PIN))))
            .add_service(ContentAddressableStorageServer::new(owner))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let dir = Dir::new();
    let router = Disposable {
        ram: None,
        owners: Arc::from([peer]),
        placement: Arc::new(Placement::initial(1).unwrap()),
        local_verify: false,
        growth: None,
        spool: None,
        actions: crate::frontend::cluster::disposable::records::Records::Local(Cache::new(
            Store::open(&dir.0, 4096, 8, 16).unwrap(),
        )),
        handoff: None,
    };
    let (good, _) = digest(DATA);
    let wrong_size = api::Digest {
        size_bytes: good.size_bytes + 1,
        ..good.clone()
    };
    let (busy, _) = digest(b"busy");
    let invalid = api::Digest {
        hash: "invalid".into(),
        size_bytes: 1,
    };
    let original = [
        &good,
        &wrong_size,
        &invalid,
        &good,
        &busy,
        &wrong_size,
        &busy,
    ];
    for (call, codes) in [
        [
            Code::Ok,
            Code::NotFound,
            Code::InvalidArgument,
            Code::Ok,
            Code::ResourceExhausted,
            Code::NotFound,
            Code::ResourceExhausted,
        ],
        [
            Code::DataLoss,
            Code::DataLoss,
            Code::InvalidArgument,
            Code::DataLoss,
            Code::DataLoss,
            Code::DataLoss,
            Code::DataLoss,
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let reply = router
            .batch_read_blobs(Request::new(api::BatchReadBlobsRequest {
                digests: original.into_iter().cloned().collect(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let recorded = batches.lock().unwrap();
        assert_eq!(recorded.len(), call + 1);
        assert_eq!(
            recorded[call],
            [good.clone(), wrong_size.clone(), busy.clone()]
        );
        assert_eq!(reply.responses.len(), original.len());
        for ((item, requested), code) in reply.responses.into_iter().zip(original).zip(codes) {
            assert_eq!(item.digest.as_ref(), Some(requested));
            assert_eq!(item.compressor, 0);
            assert_eq!(reply_code(item.status.as_ref()).unwrap(), code);
            assert_eq!(&item.data[..], if code == Code::Ok { DATA } else { b"" });
        }
    }

    let (other, other_key) = digest(OTHER);
    let good_key = parse(&good).unwrap();
    let wrong_key = parse(&wrong_size).unwrap();
    let mixed = [
        &good,
        &other,
        &wrong_size,
        &good,
        &other,
        &wrong_size,
        &invalid,
    ];
    for (call, good_owner_reply) in [true, false].into_iter().enumerate() {
        let mut inquiries = Vec::new();
        let reply = router
            .read_batch(
                Request::new(api::BatchReadBlobsRequest {
                    digests: mixed.into_iter().cloned().collect(),
                    ..Default::default()
                }),
                |blob| {
                    inquiries.push(blob);
                    (blob == good_key).then(|| Bytes::from_static(DATA))
                },
            )
            .await
            .unwrap()
            .into_inner();
        // One exact RAM lookup per valid pair. The same hash at the wrong
        // size still goes to the owner with the other miss on the same shard.
        assert_eq!(inquiries, [good_key, other_key, wrong_key]);
        let recorded = batches.lock().unwrap();
        assert_eq!(recorded.len(), call + 3);
        assert_eq!(recorded[call + 2], [other.clone(), wrong_size.clone()]);
        assert_eq!(reply.responses.len(), mixed.len());
        let (other_code, wrong_code, other_bytes) = if good_owner_reply {
            (Code::Ok, Code::NotFound, OTHER)
        } else {
            (Code::DataLoss, Code::DataLoss, &[][..])
        };
        let expected = [
            (Code::Ok, DATA),
            (other_code, other_bytes),
            (wrong_code, &[]),
            (Code::Ok, DATA),
            (other_code, other_bytes),
            (wrong_code, &[]),
            (Code::InvalidArgument, &[]),
        ];
        for ((item, requested), (code, bytes)) in
            reply.responses.into_iter().zip(mixed).zip(expected)
        {
            assert_eq!(item.digest.as_ref(), Some(requested));
            assert_eq!(reply_code(item.status.as_ref()).unwrap(), code);
            assert_eq!(&item.data[..], bytes);
        }
    }

    for (handoff_bytes, code, expected) in [
        (DATA, Code::Ok, DATA),
        (b"truncated".as_slice(), Code::DataLoss, &[]),
    ] {
        let memory_only = router
            .read_batch(
                Request::new(api::BatchReadBlobsRequest {
                    digests: vec![good.clone(), good.clone()],
                    ..Default::default()
                }),
                |blob| {
                    assert_eq!(blob, good_key);
                    Some(Bytes::from_static(handoff_bytes))
                },
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(memory_only.responses.len(), 2);
        for item in memory_only.responses {
            assert_eq!(reply_code(item.status.as_ref()).unwrap(), code);
            assert_eq!(&item.data[..], expected);
        }
    }
    assert_eq!(
        batches.lock().unwrap().len(),
        4,
        "all-RAM read reached owner"
    );

    let large = api::Digest {
        size_bytes: 2 << 20,
        ..good
    };
    let error = router
        .read_batch(
            Request::new(api::BatchReadBlobsRequest {
                digests: vec![large.clone(), large],
                ..Default::default()
            }),
            |_| panic!("oversize request reached the handoff"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        batches.lock().unwrap().len(),
        4,
        "oversize request reached owner"
    );
    task.abort();
}
