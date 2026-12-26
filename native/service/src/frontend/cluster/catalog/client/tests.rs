use super::*;

mod receipt_conflict;

const CLUSTER: u64 = 0x101;
const VOTERS: [u64; 3] = [0x203, 0x201, 0x202];
const REVISION: i64 = 39;

fn header(member: u64) -> Header {
    Header {
        cluster: CLUSTER,
        member,
        revision: REVISION,
        term: 8,
    }
}

fn txn() -> Txn {
    Txn {
        failure: Vec::new(),
        conditions: vec![Compare::missing(b"new")],
        ops: vec![
            Op::get(b"first"),
            Op::put(b"new".to_vec(), b"payload".to_vec()),
            Op::get(b"empty-value"),
            Op::get(b"absent"),
        ],
    }
}

fn entry(key: &[u8], value: &[u8]) -> Entry {
    Entry {
        key: key.to_vec(),
        created: 11,
        revision: 29,
        version: 2,
        value: value.to_vec(),
        lease: 0,
    }
}

fn read(row: Option<Entry>) -> Reply {
    Reply {
        op: Some(ResponseOp::Read(Read {
            count: i64::from(row.is_some()),
            rows: row.into_iter().collect(),
            more: false,
        })),
    }
}

fn written() -> Reply {
    Reply {
        op: Some(ResponseOp::Written(Written {})),
    }
}

fn debt_key(size: u64) -> Vec<u8> {
    let mut key = b"/forge/v1/d/0123456789abcdefghijklmnopqrstuv".to_vec();
    key.extend_from_slice(&size.to_be_bytes());
    key
}

fn retire(key: Vec<u8>) -> Txn {
    Txn {
        failure: Vec::new(),
        conditions: vec![Compare::revision(&key, 29)],
        ops: vec![Op::delete(key)],
    }
}

fn deleted(count: i64) -> Reply {
    Reply {
        op: Some(ResponseOp::Deleted(Deleted { deleted: count })),
    }
}

#[test]
fn delete_requires_one_applied_row_and_preserves_the_result_slot() {
    let mut request = retire(debt_key(258));
    request.ops.insert(0, Op::get(b"first"));
    request.ops.push(Op::put(b"count".to_vec(), vec![1]));
    let reply = TxnReply {
        header: Some(header(VOTERS[0])),
        applied: true,
        responses: vec![read(Some(entry(b"first", b"value"))), deleted(1), written()],
    };
    let rows = validate(CLUSTER, VOTERS[0], &request, reply.clone())
        .unwrap()
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].as_ref().unwrap().key, b"first");
    assert!(rows[1..].iter().all(Option::is_none));

    for malformed in [deleted(0), deleted(2), deleted(-1), written(), read(None)] {
        let mut bad = reply.clone();
        bad.responses[1] = malformed;
        assert_eq!(
            validate(CLUSTER, VOTERS[0], &request, bad)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }

    let rejected = TxnReply {
        applied: false,
        responses: Vec::new(),
        ..reply.clone()
    };
    assert!(
        validate(CLUSTER, VOTERS[0], &request, rejected)
            .unwrap()
            .is_none()
    );
    let falsely_applied = TxnReply {
        applied: false,
        ..reply
    };
    assert_eq!(
        validate(CLUSTER, VOTERS[0], &request, falsely_applied)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
}

fn success() -> TxnReply {
    TxnReply {
        header: Some(header(VOTERS[0])),
        applied: true,
        responses: vec![
            read(Some(entry(b"first", b"value"))),
            written(),
            read(Some(entry(b"empty-value", b""))),
            read(None),
        ],
    }
}

fn first_read(reply: &mut TxnReply) -> &mut Read {
    let Some(ResponseOp::Read(read)) = &mut reply.responses[0].op else {
        panic!("expected a read fixture");
    };
    read
}

#[test]
fn validate_preserves_position_and_distinguishes_empty_values_from_misses() {
    let rows = validate(CLUSTER, VOTERS[0], &txn(), success())
        .unwrap()
        .unwrap();
    assert_eq!(rows.len(), 4);
    let first = rows[0].as_ref().unwrap();
    assert_eq!(
        (first.key.as_slice(), first.value.as_slice()),
        (b"first".as_slice(), b"value".as_slice())
    );
    assert_eq!(
        (first.created, first.revision, first.version, first.lease),
        (11, 29, 2, 0)
    );
    assert!(rows[1].is_none());
    let empty = rows[2].as_ref().unwrap();
    assert_eq!(empty.key, b"empty-value");
    assert!(empty.value.is_empty());
    assert!(rows[3].is_none());
}

#[test]
fn validate_distinguishes_failed_conditions_from_malformed_replies() {
    let request = txn();
    let mut rejected = success();
    rejected.applied = false;
    rejected.responses.clear();
    assert!(
        validate(CLUSTER, VOTERS[0], &request, rejected.clone())
            .unwrap()
            .is_none()
    );
    rejected.responses.push(written());
    assert_eq!(
        validate(CLUSTER, VOTERS[0], &request, rejected)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
}

#[test]
fn validate_checks_quorum_identity_revision_and_term_even_on_failed_conditions() {
    let request = txn();
    let expected = header(VOTERS[0]);
    let bad_headers = [
        Header {
            cluster: CLUSTER + 1,
            ..expected
        },
        Header {
            member: VOTERS[1],
            ..expected
        },
        Header {
            revision: 0,
            ..expected
        },
        Header {
            revision: -1,
            ..expected
        },
        Header {
            term: 0,
            ..expected
        },
    ];
    for applied in [true, false] {
        let mut missing = success();
        missing.header = None;
        missing.applied = applied;
        if !applied {
            missing.responses.clear();
        }
        assert_eq!(
            validate(CLUSTER, VOTERS[0], &request, missing)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
        for observed in &bad_headers {
            let mut reply = success();
            reply.header = Some(observed.clone());
            reply.applied = applied;
            if !applied {
                reply.responses.clear();
            }
            assert_eq!(
                validate(CLUSTER, VOTERS[0], &request, reply)
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );
        }
    }
}

#[test]
fn validate_rejects_reordered_truncated_and_wrong_kind_results() {
    let request = txn();
    let cases: [fn(&mut Vec<Reply>); 6] = [
        |rows| {
            rows.pop();
        },
        |rows| rows.push(read(None)),
        |rows| rows.swap(0, 2),
        |rows| rows.swap(0, 1),
        |rows| rows[0].op = None,
        |rows| rows[1] = read(None),
    ];
    for corrupt in cases {
        let mut reply = success();
        corrupt(&mut reply.responses);
        assert_eq!(
            validate(CLUSTER, VOTERS[0], &request, reply)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
}

#[test]
fn validate_rejects_range_pagination_duplicates_and_missing_count() {
    let request = txn();
    let corruptions: [fn(&mut Read); 5] = [
        |read| read.more = true,
        |read| {
            read.rows.push(read.rows[0].clone());
            read.count = 2;
        },
        |read| read.count = -1,
        |read| read.count = 0,
        |read| read.rows.clear(),
    ];
    for corrupt in corruptions {
        let mut reply = success();
        corrupt(first_read(&mut reply));
        assert_eq!(
            validate(CLUSTER, VOTERS[0], &request, reply)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
}

#[test]
fn validate_rejects_wrong_key_lease_and_impossible_entry_revisions() {
    let request = txn();
    let corruptions: [fn(&mut Entry); 7] = [
        |row| row.key = b"other".to_vec(),
        |row| row.created = 0,
        |row| row.revision = row.created - 1,
        |row| row.revision = REVISION + 1,
        |row| row.version = 0,
        |row| row.lease = 1,
        |row| row.lease = -1,
    ];
    for corrupt in corruptions {
        let mut reply = success();
        corrupt(&mut first_read(&mut reply).rows[0]);
        assert_eq!(
            validate(CLUSTER, VOTERS[0], &request, reply)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }
}

fn member_list() -> Members {
    Members {
        header: Some(header(VOTERS[0])),
        members: VOTERS
            .into_iter()
            .map(|id| Member { id, learner: false })
            .collect(),
    }
}

#[test]
fn membership_keeps_the_reporter_and_canonicalizes_the_voter_set() {
    let expected = (CLUSTER, VOTERS[0], [0x201, 0x202, 0x203]);
    let mut observed = member_list();
    assert_eq!(membership(observed.clone()).unwrap(), expected);
    observed.members.rotate_left(1);
    assert_eq!(membership(observed).unwrap(), expected);
}

#[test]
fn membership_rejects_learners_bad_identity_and_non_three_voter_sets() {
    let corruptions: [fn(&mut Members); 9] = [
        |members| members.header = None,
        |members| members.header.as_mut().unwrap().cluster = 0,
        |members| members.header.as_mut().unwrap().member = 0,
        |members| members.header.as_mut().unwrap().member = 0xfff,
        |members| members.members[1].learner = true,
        |members| members.members[1].id = 0,
        |members| members.members[1].id = VOTERS[2],
        |members| {
            members.members.pop();
        },
        |members| {
            members.members.push(Member {
                id: 0xfff,
                learner: false,
            })
        },
    ];
    for corrupt in corruptions {
        let mut reply = member_list();
        corrupt(&mut reply);
        assert_eq!(membership(reply).unwrap_err().code(), Code::DataLoss);
    }
}

// Exercise real HTTP/2 over bounded in-memory connections and loopback.
mod transport {
    use super::*;
    use http_body_util::BodyExt;
    use hyper::{Request, Response, header::HeaderValue};
    use hyper_util::rt::TokioIo;
    use std::{
        convert::Infallible,
        future::{Future, Ready, ready},
        io,
        pin::Pin,
        sync::{Arc, Mutex},
        task::{Context, Poll},
    };
    use tokio::{io::duplex, net::TcpListener, task::JoinSet};
    use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
    use tonic::{
        body::Body,
        server::{NamedService, ServerStreamingService},
        transport::{Endpoint, Server},
    };
    use tower::{Service, service_fn};

    const GRPC_STATUS: &str = "grpc-status";

    #[derive(Clone, Default)]
    struct Observations(Arc<Mutex<Vec<Txn>>>);

    impl Observations {
        fn count(&self) -> usize {
            self.0.lock().unwrap().len()
        }

        fn first_bytes(&self) -> Vec<u8> {
            self.0.lock().unwrap()[0].encode_to_vec()
        }
    }

    #[derive(Clone, Copy)]
    enum Answer {
        Success,
        Refusal(Code),
        ExtraReply { contradictory: bool },
        ErrorTrailers,
        InitialOkThenError,
        MissingTerminalStatus,
        ExtraTerminalStatus(&'static str),
    }

    #[derive(Clone)]
    struct Peer {
        member: u64,
        answer: Answer,
        observed: Observations,
    }

    impl NamedService for Peer {
        const NAME: &'static str = "etcdserverpb.KV";
    }

    impl Service<Request<Body>> for Peer {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: Request<Body>) -> Self::Future {
            let peer = self.clone();
            Box::pin(async move {
                assert_eq!(req.uri().path(), "/etcdserverpb.KV/Txn");
                let answer = peer.answer;
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default())
                    .max_decoding_message_size(4096)
                    .max_encoding_message_size(4096);
                let mut response = grpc.server_streaming(peer, req).await;
                if matches!(answer, Answer::InitialOkThenError) {
                    response
                        .headers_mut()
                        .insert(GRPC_STATUS, HeaderValue::from_static("0"));
                }
                // Use Tonic's normal encoded message and mutate only the
                // terminal frame. Each fixture changes one wire invariant.
                let response = match answer {
                    Answer::MissingTerminalStatus | Answer::ExtraTerminalStatus(_) => {
                        response.map(|body| {
                            Body::new(body.map_frame(move |mut frame| {
                                if let Some(trailers) = frame.trailers_mut() {
                                    match answer {
                                        Answer::MissingTerminalStatus => {
                                            trailers.remove(GRPC_STATUS).unwrap();
                                            // Keep a trailers frame on the wire without a status.
                                            trailers.insert(
                                                "x-test-terminal",
                                                HeaderValue::from_static("present"),
                                            );
                                        }
                                        Answer::ExtraTerminalStatus(status) => {
                                            trailers.append(
                                                GRPC_STATUS,
                                                HeaderValue::from_static(status),
                                            );
                                        }
                                        _ => unreachable!(),
                                    }
                                }
                                frame
                            }))
                        })
                    }
                    _ => response,
                };
                Ok(response)
            })
        }
    }

    impl ServerStreamingService<Txn> for Peer {
        type Response = TxnReply;
        type ResponseStream = tokio_stream::Iter<std::vec::IntoIter<Result<TxnReply, Status>>>;
        type Future = Ready<Result<tonic::Response<Self::ResponseStream>, Status>>;

        fn call(&mut self, request: tonic::Request<Txn>) -> Self::Future {
            assert_eq!(request.metadata().get("grpc-timeout").unwrap(), "1800000u");
            let request = request.into_inner();
            let mut observed = self.observed.0.lock().unwrap();
            assert!(observed.len() < 4, "unexpected repeated transaction");
            observed.push(request.clone());
            if let Answer::Refusal(code) = self.answer {
                return ready(Err(Status::new(code, "scripted response after receipt")));
            }
            let range = request
                .ops
                .iter()
                .any(|op| matches!(&op.op, Some(RequestOp::Get(get)) if !get.end.is_empty()));
            let applied = !range
                || request.conditions.len() == 2
                    && request.conditions[1].encode_to_vec() == worker_guard().encode_to_vec()
                    && request.conditions[0].encode_to_vec()
                        == Compare::revision(super::super::super::CONFIG, REVISION).encode_to_vec();
            let responses = request
                .ops
                .iter()
                .filter(|_| applied)
                .map(|op| match &op.op {
                    Some(RequestOp::Get(get)) if !get.end.is_empty() => {
                        let key = super::super::super::record::object_key([7; 32], 1);
                        let sealed = super::super::super::record::seal(&key, &[3; 32]);
                        read((key >= get.key).then(|| entry(&key, &sealed)))
                    }
                    Some(RequestOp::Get(get)) => read(Some(entry(&get.key, b"verified response"))),
                    Some(RequestOp::Put(_)) => written(),
                    Some(RequestOp::Delete(_)) => deleted(1),
                    None => panic!("malformed fixture request"),
                })
                .collect();
            let reply = TxnReply {
                header: Some(header(self.member)),
                applied,
                responses,
            };
            let messages = match self.answer {
                Answer::Success
                | Answer::MissingTerminalStatus
                | Answer::ExtraTerminalStatus(_) => {
                    vec![Ok(reply)]
                }
                Answer::ExtraReply { contradictory } => {
                    let second = if contradictory {
                        TxnReply {
                            header: Some(header(self.member)),
                            applied: false,
                            responses: vec![],
                        }
                    } else {
                        reply.clone()
                    };
                    vec![Ok(reply), Ok(second)]
                }
                // Tonic sends the message as data, then the error as trailers.
                Answer::ErrorTrailers | Answer::InitialOkThenError => {
                    vec![Ok(reply), Err(Status::unavailable("terminal failure"))]
                }
                Answer::Refusal(_) => unreachable!(),
            };
            ready(Ok(tonic::Response::new(tokio_stream::iter(messages))))
        }
    }

    struct Fixture {
        client: Client,
        observed: [Observations; 3],
        _servers: JoinSet<Result<(), tonic::transport::Error>>,
    }

    impl Fixture {
        fn new(status: [Option<Code>; 3]) -> Self {
            let mut servers = JoinSet::new();
            let observed: [Observations; 3] = std::array::from_fn(|_| Observations::default());
            let channels = std::array::from_fn(|index| {
                let peer = Peer {
                    member: VOTERS[index],
                    answer: status[index].map_or(Answer::Success, Answer::Refusal),
                    observed: observed[index].clone(),
                };
                let (client, server) = duplex(16 << 10);
                let incoming =
                    tokio_stream::once(Ok::<_, io::Error>(server)).chain(tokio_stream::pending());
                servers.spawn(async move {
                    Server::builder()
                        .add_service(peer)
                        .serve_with_incoming(incoming)
                        .await
                });

                let stream = Mutex::new(Some(client));
                Endpoint::from_static("http://metadata.test").connect_with_connector_lazy(
                    service_fn(move |_| {
                        ready(
                            stream
                                .lock()
                                .unwrap()
                                .take()
                                .map(TokioIo::new)
                                .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
                        )
                    }),
                )
            });
            Self {
                client: Client {
                    channels,
                    active: AtomicUsize::new(0),
                    slots: Semaphore::new(4),
                    waiters: Semaphore::new(MAX_WAITERS),
                    cluster: CLUSTER,
                    voters: VOTERS,
                },
                observed,
                _servers: servers,
            }
        }

        async fn loopback(answer: Answer) -> Self {
            let mut servers = JoinSet::new();
            let observed: [Observations; 3] = std::array::from_fn(|_| Observations::default());
            let mut ports = [0; 3];
            for index in 0..ports.len() {
                let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                    .await
                    .unwrap();
                ports[index] = listener.local_addr().unwrap().port();
                let peer = Peer {
                    member: VOTERS[index],
                    answer: if index == 0 { answer } else { Answer::Success },
                    observed: observed[index].clone(),
                };
                servers.spawn(async move {
                    Server::builder()
                        .add_service(peer)
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                });
            }
            Self {
                client: Client::pinned(ports, CLUSTER, VOTERS),
                observed,
                _servers: servers,
            }
        }

        fn counts(&self) -> [usize; 3] {
            std::array::from_fn(|i| self.observed[i].count())
        }
    }

    async fn mutation_reply(answer: Answer) -> Result<Option<Vec<Option<Entry>>>, Status> {
        let fixture = Fixture::loopback(answer).await;
        let request = Txn {
            failure: Vec::new(),
            conditions: vec![Compare::missing(b"new")],
            ops: vec![
                Op::put(b"new".to_vec(), b"payload".to_vec()),
                Op::put(b"usage".to_vec(), b"updated".to_vec()),
            ],
        };
        let expected = request.encode_to_vec();
        let reply = fixture.client.transact(request).await;
        assert_eq!(fixture.counts(), [1, 0, 0]);
        assert_eq!(fixture.observed[0].first_bytes(), expected);
        reply
    }

    fn burst_request(id: u8) -> Txn {
        Txn {
            failure: Vec::new(),
            conditions: vec![],
            ops: vec![Op::put(vec![id], b"burst value".to_vec())],
        }
    }

    async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

    #[tokio::test]
    async fn transaction_waits_for_a_brief_active_burst_in_fifo_order() {
        let fixture = Fixture::loopback(Answer::Success).await;
        // Stand in for four occupied RPCs without depending on voter latency.
        let held = fixture.client.slots.try_acquire_many(3).unwrap();
        let release = fixture.client.slots.try_acquire().unwrap();
        let first = fixture.client.transact(burst_request(1));
        let second = fixture.client.transact(burst_request(2));
        tokio::pin!(first, second);
        assert!(
            poll_once(first.as_mut()).await.is_pending(),
            "first burst request was refused"
        );
        assert!(poll_once(second.as_mut()).await.is_pending());
        assert_eq!(fixture.counts(), [0, 0, 0]);

        drop(release);
        // Neither a younger waiter nor a new fast-path caller may take
        // the released slot from the oldest waiter.
        assert!(poll_once(second.as_mut()).await.is_pending());
        let newcomer = fixture.client.transact(burst_request(3));
        tokio::pin!(newcomer);
        assert!(poll_once(newcomer.as_mut()).await.is_pending());
        timeout(ATTEMPT, first).await.unwrap().unwrap().unwrap();
        timeout(ATTEMPT, second).await.unwrap().unwrap().unwrap();
        timeout(ATTEMPT, newcomer).await.unwrap().unwrap().unwrap();
        drop(held);
        assert_eq!(fixture.counts(), [3, 0, 0]);
        let observed = fixture.observed[0].0.lock().unwrap();
        for (request, id) in observed.iter().zip([1, 2, 3]) {
            assert_eq!(request.encode_to_vec(), burst_request(id).encode_to_vec());
        }
    }

    #[tokio::test]
    async fn transaction_queue_overflow_is_immediate_and_cancellation_releases_capacity() {
        let fixture = Fixture::loopback(Answer::Success).await;
        let active = fixture.client.slots.try_acquire_many(4).unwrap();
        let mut waiting = (0..16)
            .map(|id| Box::pin(fixture.client.transact(burst_request(id))))
            .collect::<Vec<_>>();
        for request in &mut waiting {
            assert!(poll_once(request.as_mut()).await.is_pending());
        }
        assert_eq!(fixture.client.waiters.available_permits(), 0);
        let overflow = fixture.client.transact(burst_request(16));
        tokio::pin!(overflow);
        let Poll::Ready(Err(error)) = poll_once(overflow.as_mut()).await else {
            panic!("the seventeenth waiter was not refused immediately");
        };
        assert_eq!(error.code(), Code::ResourceExhausted);
        assert_eq!(error.message(), "metadata RPC limit");
        drop(waiting.remove(0));
        assert_eq!(fixture.client.waiters.available_permits(), 1);
        let replacement = fixture.client.transact(burst_request(17));
        tokio::pin!(replacement);
        assert!(poll_once(replacement.as_mut()).await.is_pending());
        assert_eq!(fixture.client.waiters.available_permits(), 0);
        drop(waiting);
        assert_eq!(fixture.client.waiters.available_permits(), 15);
        assert_eq!(fixture.counts(), [0, 0, 0]);

        drop(active);
        timeout(ATTEMPT, replacement)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(fixture.client.waiters.available_permits(), 16);
        assert_eq!(fixture.client.slots.available_permits(), 4);
        assert_eq!(fixture.counts(), [1, 0, 0]);
        assert_eq!(
            fixture.observed[0].first_bytes(),
            burst_request(17).encode_to_vec()
        );
    }

    #[tokio::test]
    async fn expired_waiters_never_dispatch_even_if_capacity_returns_before_poll() {
        let fixture = Fixture::loopback(Answer::Success).await;
        let active = fixture.client.slots.try_acquire_many(4).unwrap();
        let stalled = fixture.client.transact(burst_request(1));
        let released_late = fixture.client.transact(burst_request(2));
        tokio::pin!(stalled, released_late);
        assert!(poll_once(stalled.as_mut()).await.is_pending());
        assert!(poll_once(released_late.as_mut()).await.is_pending());

        // Arm both waits before letting their absolute deadlines pass.
        tokio::time::sleep_until(Instant::now() + WAIT).await;
        let Poll::Ready(Err(stalled)) = poll_once(stalled.as_mut()).await else {
            panic!("the stalled request did not expire");
        };
        assert_eq!(stalled.code(), Code::ResourceExhausted);
        assert_eq!(stalled.message(), "metadata RPC limit");
        drop(active);
        // The semaphore granted a slot, but the task had already expired.
        let Poll::Ready(Err(late)) = poll_once(released_late.as_mut()).await else {
            panic!("the expired request was allowed to dispatch");
        };
        assert_eq!(late.code(), Code::ResourceExhausted);
        assert_eq!(late.message(), "metadata RPC limit");
        assert_eq!(fixture.counts(), [0, 0, 0]);
        assert_eq!(fixture.client.waiters.available_permits(), 16);
        assert_eq!(fixture.client.slots.available_permits(), 4);
        fixture
            .client
            .transact(burst_request(3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixture.counts(), [1, 0, 0]);
        assert_eq!(
            fixture.observed[0].first_bytes(),
            burst_request(3).encode_to_vec()
        );
    }

    #[tokio::test]
    async fn oversized_requests_are_refused_before_reserving_a_wait_position() {
        let fixture = Fixture::loopback(Answer::Success).await;
        let _active = fixture.client.slots.try_acquire_many(4).unwrap();
        let mut spare = Vec::with_capacity(MAX_QUEUED_TXN + 1);
        spare.push(9);
        for value in [vec![0; MAX_WIRE], spare] {
            let request = fixture.client.transact(Txn {
                failure: Vec::new(),
                conditions: vec![],
                ops: vec![Op::put(b"large".to_vec(), value)],
            });
            tokio::pin!(request);
            let Poll::Ready(Err(error)) = poll_once(request.as_mut()).await else {
                panic!("the oversized transaction entered the queue");
            };
            assert_eq!(error.code(), Code::ResourceExhausted);
            assert_eq!(error.message(), "metadata transaction too large");
            assert_eq!(fixture.client.waiters.available_permits(), 16);
        }
        assert_eq!(fixture.counts(), [0, 0, 0]);
    }

    #[tokio::test]
    async fn mutation_accepts_one_reply_with_terminal_ok() {
        let rows = mutation_reply(Answer::Success).await.unwrap().unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(Option::is_none));
    }

    #[tokio::test]
    async fn mutation_rejects_contradictory_second_reply_without_replay() {
        match mutation_reply(Answer::ExtraReply {
            contradictory: true,
        })
        .await
        {
            Err(error) => assert_eq!(error.code(), Code::DataLoss),
            Ok(_) => panic!("accepted a mutation with two contradictory replies"),
        }
    }

    #[tokio::test]
    async fn mutation_rejects_identical_second_reply_without_replay() {
        match mutation_reply(Answer::ExtraReply {
            contradictory: false,
        })
        .await
        {
            Err(error) => assert_eq!(error.code(), Code::DataLoss),
            Ok(_) => panic!("accepted a mutation with two identical replies"),
        }
    }

    #[tokio::test]
    async fn mutation_rejects_error_trailers_after_valid_reply_without_replay() {
        match mutation_reply(Answer::ErrorTrailers).await {
            Err(error) => assert_eq!(error.code(), Code::Unavailable),
            Ok(_) => panic!("accepted a mutation without terminal OK"),
        }
    }

    #[tokio::test]
    async fn mutation_rejects_initial_ok_masking_terminal_error_without_replay() {
        match mutation_reply(Answer::InitialOkThenError).await {
            Err(error) => assert_eq!(error.code(), Code::DataLoss),
            Ok(_) => panic!("accepted initial OK despite terminal UNAVAILABLE"),
        }
    }

    #[tokio::test]
    async fn mutation_rejects_missing_terminal_status_without_replay() {
        match mutation_reply(Answer::MissingTerminalStatus).await {
            Err(error) => assert!(
                matches!(error.code(), Code::Unavailable | Code::DataLoss),
                "{error}"
            ),
            Ok(_) => panic!("accepted a mutation with no terminal status"),
        }
    }

    #[tokio::test]
    async fn mutation_rejects_duplicate_terminal_status_without_replay() {
        for status in ["0", "14"] {
            match mutation_reply(Answer::ExtraTerminalStatus(status)).await {
                Err(error) => assert_eq!(error.code(), Code::DataLoss),
                Ok(_) => panic!("accepted terminal grpc-status values 0 and {status}"),
            }
        }
    }

    #[tokio::test]
    async fn ambiguous_mutation_error_does_not_retry_another_voter() {
        for code in [Code::Unavailable, Code::DeadlineExceeded] {
            let fixture = Fixture::new([Some(code), None, None]);
            let request = txn();
            let expected = request.encode_to_vec();
            assert_eq!(
                fixture.client.transact(request).await.unwrap_err().code(),
                Code::Unavailable
            );
            assert_eq!(fixture.counts(), [1, 0, 0]);
            assert_eq!(fixture.observed[0].first_bytes(), expected);
        }
    }

    #[tokio::test]
    async fn delete_refuses_non_debt_keys_and_missing_revision_fences_before_dispatch() {
        let fixture = Fixture::new([None; 3]);
        let key = debt_key(258);
        let mut wrong_prefix = key.clone();
        wrong_prefix[10] = b'b';
        let mut too_long = key.clone();
        too_long.push(0);
        for invalid in [
            Vec::new(),
            b"/forge/v1/d/".to_vec(),
            b"/forge/v1/debt".to_vec(),
            wrong_prefix,
            key[..key.len() - 1].to_vec(),
            too_long,
            debt_key(0),
            debt_key(OBJECT_LIMIT as u64 + 1),
        ] {
            let result = fixture.client.transact(retire(invalid)).await;
            assert_eq!(result.unwrap_err().code(), Code::Internal);
        }

        for conditions in [
            vec![],
            vec![Compare::revision(b"/forge/v1/debt", 29)],
            vec![Compare::exists(&key)],
            vec![Compare::value(&key, b"value")],
            vec![Compare::revision(&key, 0)],
            vec![Compare::revision(&key, -1)],
        ] {
            let mut request = retire(key.clone());
            request.conditions = conditions;
            assert_eq!(
                fixture.client.transact(request).await.unwrap_err().code(),
                Code::Internal
            );
        }
        assert_eq!(fixture.counts(), [0, 0, 0]);
    }

    #[tokio::test]
    async fn exact_delete_sends_once_even_when_its_result_is_ambiguous() {
        for (size, status) in [
            (1, None),
            (OBJECT_LIMIT as u64, None),
            (258, Some(Code::Unavailable)),
            (258, Some(Code::DeadlineExceeded)),
        ] {
            let fixture = Fixture::new([status, None, None]);
            let request = retire(debt_key(size));
            let sent = request.encode_to_vec();
            let result = fixture.client.transact(request).await;
            if status.is_none() {
                let rows = result.unwrap().unwrap();
                assert_eq!(rows.len(), 1);
                assert!(rows[0].is_none());
            } else {
                assert_eq!(result.unwrap_err().code(), Code::Unavailable);
            }
            assert_eq!(fixture.counts(), [1, 0, 0]);
            assert_eq!(fixture.observed[0].first_bytes(), sent);
        }
    }

    #[tokio::test]
    async fn read_retries_only_unavailable_and_selects_the_successful_voter() {
        let request = Txn {
            failure: Vec::new(),
            conditions: vec![],
            ops: vec![Op::get(b"first")],
        };
        let fixture = Fixture::new([Some(Code::Unavailable), None, None]);
        let rows = fixture
            .client
            .transact(request.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows[0].as_ref().unwrap().value, b"verified response");
        assert_eq!(fixture.counts(), [1, 1, 0]);
        assert_eq!(fixture.observed[0].first_bytes(), request.encode_to_vec());
        assert_eq!(fixture.observed[1].first_bytes(), request.encode_to_vec());
        fixture.client.transact(txn()).await.unwrap().unwrap();
        assert_eq!(fixture.counts(), [1, 2, 0]);

        for (input, expected) in [
            (Code::ResourceExhausted, Code::ResourceExhausted),
            (Code::InvalidArgument, Code::DataLoss),
            (Code::Unimplemented, Code::DataLoss),
        ] {
            let fixture = Fixture::new([Some(input), None, None]);
            assert_eq!(
                fixture
                    .client
                    .transact(request.clone())
                    .await
                    .unwrap_err()
                    .code(),
                expected
            );
            assert_eq!(fixture.counts(), [1, 0, 0]);
        }
    }

    fn worker_guard() -> Compare {
        Compare::revision(b"/forge/v1/worker", REVISION + 1)
    }

    #[tokio::test]
    async fn page_uses_the_read_permit_and_retries_the_same_guard_on_another_voter() {
        let fixture = Fixture::new([Some(Code::Unavailable), None, None]);
        let permits = fixture.client.slots.try_acquire_many(4).unwrap();
        assert_eq!(
            fixture
                .client
                .receipt_page(REVISION, worker_guard(), None)
                .await
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
        assert_eq!(fixture.counts(), [0, 0, 0]);
        drop(permits);

        assert_eq!(
            fixture
                .client
                .receipt_page(REVISION, worker_guard(), Some(b"invalid"))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(fixture.counts(), [0, 0, 0]);

        let mut page_request = page::request(REVISION, None, page::Collection::Receipts).unwrap();
        page_request.conditions.push(worker_guard());
        assert_eq!(
            fixture
                .client
                .transact(page_request.clone())
                .await
                .unwrap_err()
                .code(),
            Code::Internal
        );
        assert_eq!(fixture.counts(), [0, 0, 0]);

        let (rows, more) = fixture
            .client
            .receipt_page(REVISION, worker_guard(), None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!more);
        assert_eq!(fixture.counts(), [1, 1, 0]);
        assert_eq!(
            fixture.observed[0].first_bytes(),
            fixture.observed[1].first_bytes()
        );
        assert_eq!(
            fixture.observed[1].first_bytes(),
            page_request.encode_to_vec()
        );

        let (terminal, more) = fixture
            .client
            .receipt_page(REVISION, worker_guard(), Some(&rows[0].key))
            .await
            .unwrap();
        assert!(terminal.is_empty() && !more);
        assert_eq!(fixture.counts(), [1, 2, 0]);

        assert_eq!(
            fixture
                .client
                .receipt_page(REVISION - 1, worker_guard(), None)
                .await
                .unwrap_err()
                .code(),
            Code::Aborted
        );
        assert_eq!(fixture.counts(), [1, 3, 0]);
    }
}
