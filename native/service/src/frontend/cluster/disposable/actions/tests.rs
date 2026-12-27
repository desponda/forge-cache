use super::*;
use crate::{
    Cache, Store, api,
    cas_dir::Dir,
    frontend::cluster::{Placement, connect_owner},
    incoming::{AdmissionLayer, member_header},
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest as _, Sha256};
use std::{cell::RefCell, future::ready, net::Ipv4Addr, sync::Arc};
use tokio::net::TcpListener;
use tokio_stream::{iter, wrappers::TcpListenerStream};
use tonic::{Streaming, codegen::BoxStream, transport::Server};

#[tokio::test(start_paused = true)]
async fn proof_rejects_a_ready_receipt_or_miss_at_the_deadline() {
    use tokio::{
        sync::oneshot,
        time::{Duration, advance},
    };

    // Poll once while pending. The reply and timer are both ready on
    // the next poll, as when a busy worker resumes after the deadline.
    for reply in [Ok(()), Err(Status::not_found("absent"))] {
        let delay = Duration::from_secs(1);
        let (send, recv) = oneshot::channel();
        let proof =
            super::super::proof_until(Instant::now() + delay, async { recv.await.unwrap() });
        tokio::pin!(proof);
        tokio::select! {
            biased;
            _ = &mut proof => panic!("completed before owner reply"),
            () = ready(()) => {}
        }
        send.send(reply).unwrap();
        advance(delay).await;
        assert_eq!(proof.await.unwrap_err().code(), Code::DeadlineExceeded);
    }
}

fn edge(bytes: &[u8]) -> Edge {
    (Sha256::digest(bytes).into(), bytes.len() as u64)
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

#[tokio::test]
async fn disposable_action_proves_tree_leaves_and_logs_once_and_preserves_hard_errors() {
    let leaf = b"shared leaf";
    let out = b"stdout";
    let err = b"stderr";
    let tree = api::Tree {
        root: Some(api::Directory {
            files: vec![api::FileNode {
                name: "leaf".into(),
                digest: Some(digest(leaf)),
                ..Default::default()
            }],
            ..Default::default()
        }),
        children: Vec::new(),
    }
    .encode_to_vec();
    let result = ActionResult {
        output_files: vec![api::OutputFile {
            path: "also-leaf".into(),
            digest: Some(digest(leaf)),
            ..Default::default()
        }],
        output_directories: vec![api::OutputDirectory {
            path: "directory".into(),
            tree_digest: Some(digest(&tree)),
            ..Default::default()
        }],
        stdout_digest: Some(digest(out)),
        stderr_digest: Some(digest(err)),
        ..Default::default()
    };
    let tree_edge = edge(&tree);
    let calls = RefCell::new(Vec::new());
    let closure = verify_closure(
        Closure::new(&result).unwrap(),
        OutputProfile::Standard,
        None,
        None,
        |item, intent| {
            let descriptor = matches!(intent, Retain::Buffer);
            calls.borrow_mut().push((item, descriptor));
            ready(Ok(Some(Proof::Buffered(if descriptor {
                tree.clone()
            } else {
                Vec::new()
            }))))
        },
    )
    .await
    .unwrap()
    .unwrap();
    let mut calls = calls.into_inner();
    calls.sort_unstable();
    let mut expected = [
        (tree_edge, true),
        (edge(leaf), false),
        (edge(out), false),
        (edge(err), false),
    ];
    expected.sort_unstable();
    assert_eq!(calls, expected);
    let saved = closure.encode(&result).unwrap();
    let Stored { result, edges } = Stored::decode(&saved).unwrap();
    let mut calls = Vec::new();
    let proof = verify_closure(
        Closure::new(&result).unwrap(),
        OutputProfile::Standard,
        edges.as_deref(),
        None,
        |item, intent| {
            let descriptor = matches!(intent, Retain::Buffer);
            calls.push((item, descriptor));
            ready(if descriptor {
                Ok(None)
            } else if item == edge(err) {
                Err(Status::data_loss("corrupt stderr"))
            } else {
                Ok(Some(Proof::Buffered(Vec::new())))
            })
        },
    )
    .await
    .unwrap_err();
    assert_eq!(calls[0], (tree_edge, true));
    assert_eq!(proof.code(), Code::DataLoss);
}

#[tokio::test]
async fn large_action_reproves_a_saved_large_tree_leaf() {
    let leaf = ([0x31; 32], LARGE_OBJECT_LIMIT as u64);
    let tree = api::Tree {
        root: Some(api::Directory {
            files: vec![api::FileNode {
                name: "large-leaf".into(),
                digest: Some(api::Digest {
                    hash: "31".repeat(32),
                    size_bytes: leaf.1 as i64,
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        children: Vec::new(),
    }
    .encode_to_vec();
    let tree_edge = edge(&tree);
    let result = ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "directory".into(),
            tree_digest: Some(digest(&tree)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let large = OutputProfile::Large;
    let mut calls = Vec::new();
    let read = |item, intent| {
        let descriptor = matches!(intent, Retain::Buffer);
        calls.push((item, descriptor));
        ready(Ok(Some(Proof::Buffered(if descriptor {
            tree.clone()
        } else {
            Vec::new()
        }))))
    };
    let publication = verify_closure(
        Closure::with_profile(&result, large).unwrap(),
        large,
        None,
        None,
        read,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(calls, [(tree_edge, true), (leaf, false)]);
    let row = publication.encode(&result).unwrap();
    let stored = Stored::decode(&row).unwrap();
    let saved = stored.edges.as_deref().unwrap();
    let closure = Closure::with_profile(&stored.result, large).unwrap();
    closure.validate_recorded(saved).unwrap();

    let mut calls = Vec::new();
    let error = verify_closure(closure, large, Some(saved), None, |item, intent| {
        let descriptor = matches!(intent, Retain::Buffer);
        calls.push((item, descriptor));
        ready(if descriptor {
            Ok(None)
        } else {
            Err(Status::data_loss("damaged large leaf"))
        })
    })
    .await
    .unwrap_err();
    assert_eq!(calls, [(tree_edge, true), (leaf, false)]);
    assert_eq!(error.code(), Code::DataLoss);
}

#[derive(Clone, Copy)]
enum Reply {
    Healthy,
    Missing,
    RemoteUnavailable,
    Saturated,
    Interrupted,
}

#[tonic::async_trait]
impl ByteStream for Reply {
    async fn read(
        &self,
        _: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let frame = |bytes| {
            Ok(ReadResponse {
                data: Bytes::from_static(bytes),
            })
        };
        let frames = match self {
            Self::Healthy => vec![frame(b"live")],
            Self::Missing => return Err(Status::not_found("owner blob absent")),
            Self::RemoteUnavailable => return Err(Status::unavailable("owner application error")),
            Self::Saturated => return Err(Status::resource_exhausted("owner admission full")),
            Self::Interrupted => vec![frame(b"li"), Err(Status::not_found("late miss"))],
        };
        Ok(Response::new(Box::pin(iter(frames))))
    }

    async fn write(
        &self,
        _: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        Err(Status::unimplemented("test owner read only"))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("test owner read only"))
    }
}

async fn peer(reply: impl ByteStream) -> (Frontend, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut peer = Frontend::new(
        connect_owner(listener.local_addr().unwrap().port()).unwrap(),
        false,
    );
    let pin = member_header(&[19; 32]);
    peer.replica = Some(pin.clone());
    let task = tokio::spawn(async move {
        Server::builder()
            .layer(AdmissionLayer::new(Some(pin)))
            .add_service(ByteStreamServer::new(reply))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (peer, task)
}

#[tokio::test]
async fn disposable_action_fallback_requires_a_clean_miss() {
    let (fallback, serving) = peer(Reply::Healthy).await;
    let payload = edge(b"live");
    let (missing, absent) = peer(Reply::Missing).await;
    assert!(matches!(
        read_dependency_with_fallback(
            &missing,
            Some(&fallback),
            payload,
            Retain::VerifyOnly,
            false,
            None,
            Instant::now() + OWNER_TIMEOUT,
        )
        .await
        .unwrap(),
        Some(Proof::Buffered(bytes)) if bytes.is_empty()
    ));
    absent.abort();

    for (reply, code) in [
        (Reply::RemoteUnavailable, Code::Unavailable),
        (Reply::Saturated, Code::ResourceExhausted),
        (Reply::Interrupted, Code::DataLoss),
    ] {
        let (primary, task) = peer(reply).await;
        let result = read_dependency_with_fallback(
            &primary,
            Some(&fallback),
            payload,
            Retain::VerifyOnly,
            false,
            None,
            Instant::now() + OWNER_TIMEOUT,
        )
        .await;
        assert_eq!(result.err().unwrap().code(), code);
        task.abort();
    }
    serving.abort();
}

#[tokio::test]
async fn disposable_action_miss_and_refused_overwrite_preserve_the_previous_row() {
    let (healthy, serving) = peer(Reply::Healthy).await;
    let (missing, absent) = peer(Reply::Missing).await;
    let dir = Dir::new();
    let placement = Arc::new(Placement::initial(2).unwrap());
    let live_group = placement.route(&edge(b"live").0);
    let mut owners = vec![healthy.clone(), healthy];
    owners[1 - live_group] = missing;
    let router = Disposable {
        ram: None,
        growth: None,
        local_verify: false,
        owners: owners.into(),
        placement,
        spool: None,
        actions: super::super::records::Records::Local(Cache::new(
            Store::open(&dir.0, 1 << 20, 16, 32).unwrap(),
        )),
        handoff: None,
    };
    let absent_blob = (0u8..=255)
        .map(|byte| [byte])
        .find(|bytes| router.routes().index(&edge(bytes).0) != live_group)
        .unwrap();
    let key = digest(b"action");
    let live = ActionResult {
        stdout_digest: Some(digest(b"live")),
        ..Default::default()
    };
    let unavailable = ActionResult {
        stdout_digest: Some(digest(&absent_blob)),
        ..Default::default()
    };
    let update = |result| {
        Request::new(UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(result),
            ..Default::default()
        })
    };
    let lookup = || {
        Request::new(GetActionResultRequest {
            action_digest: Some(key.clone()),
            ..Default::default()
        })
    };
    router
        .update_action_result(update(live.clone()))
        .await
        .unwrap();
    let refusal = router
        .update_action_result(update(unavailable))
        .await
        .unwrap_err();
    assert_eq!(refusal.code(), Code::FailedPrecondition);
    assert_eq!(
        router
            .get_action_result(lookup())
            .await
            .unwrap()
            .into_inner(),
        live
    );
    // Use a fresh transport to a closed loopback listener. Aborting the
    // server task alone would not prove that its existing HTTP/2 streams
    // had already been closed.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut closed = Frontend::new(connect_owner(port).unwrap(), false);
    closed.replica = router.owners[live_group].replica.clone();
    let mut owners = router.owners.to_vec();
    owners[live_group] = closed;
    let with_outage = Disposable {
        owners: owners.into(),
        ..router
    };
    assert_eq!(
        with_outage
            .get_action_result(lookup())
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    serving.abort();
    absent.abort();
}

#[path = "atomic_tests.rs"]
mod atomic_tests;
