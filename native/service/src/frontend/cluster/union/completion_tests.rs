//! Raw gRPC responses that the generated unary decoder can normalize.
use super::*;
use crate::{
    frontend::owner::Owner,
    incoming::{REPLICA, member_header},
    wire::forge::migration::v1::Entry,
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Method, Request, Response,
    body::{Bytes, Frame, Incoming},
    header::{HeaderMap, HeaderValue},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tonic::{Code, body::Body, transport::Endpoint};

const LIST: &str = "/forge.migration.v1.Migration/ListCas";
const WAIT: Duration = Duration::from_secs(3);
const STATUS: &str = "grpc-status";

#[derive(Clone, Copy, Debug)]
enum Wire {
    Clean,
    Unavailable,
    ExtraMessage,
    InitialStatus(&'static str),
    ConflictingTrailers([&'static str; 2]),
    LateUnavailable,
    Large {
        headers: &'static [&'static str],
        trailer: Option<&'static str>,
        size: u64,
    },
}

fn row(id: u8) -> ListResponse {
    ListResponse {
        entries: vec![Entry {
            digest: vec![id; 32],
            size: 40 + u64::from(id),
        }],
        more: false,
    }
}

fn message(row: ListResponse) -> Frame<Bytes> {
    let payload = row.encode_to_vec();
    let mut bytes = vec![0]; // Uncompressed gRPC message flag.
    bytes.extend(u32::try_from(payload.len()).unwrap().to_be_bytes());
    bytes.extend(payload);
    Frame::data(bytes.into())
}

fn response(id: u8, wire: Wire) -> Response<Body> {
    let mut reply = Response::builder().header("content-type", "application/grpc");
    if matches!(wire, Wire::Unavailable) {
        // A genuine trailers-only status terminates the initial headers.
        return reply.header(STATUS, "14").body(Body::empty()).unwrap();
    }
    let mut page = row(id);
    if let Wire::Large { size, .. } = wire {
        page.entries[0].size = size;
    }
    let mut frames = vec![Ok::<_, Status>(message(page))];
    let mut trailers = HeaderMap::new();
    trailers.insert(STATUS, HeaderValue::from_static("0"));
    match wire {
        Wire::Clean => (),
        Wire::Unavailable => unreachable!(),
        Wire::ExtraMessage => frames.push(Ok(message(row(id + 90)))),
        Wire::InitialStatus(first) => {
            reply = reply.header(STATUS, first);
            let conflicting = if first == "0" { "14" } else { "0" };
            trailers.insert(STATUS, HeaderValue::from_static(conflicting));
        }
        Wire::ConflictingTrailers([first, second]) => {
            trailers.insert(STATUS, HeaderValue::from_static(first));
            trailers.append(STATUS, HeaderValue::from_static(second));
        }
        Wire::LateUnavailable => {
            trailers.insert(STATUS, HeaderValue::from_static("14"));
        }
        Wire::Large {
            headers, trailer, ..
        } => {
            for value in headers {
                reply = reply.header("x-forge-large-inventory-v1", *value);
            }
            if let Some(value) = trailer {
                trailers.insert(
                    "x-forge-large-inventory-v1",
                    HeaderValue::from_static(value),
                );
            }
        }
    }
    frames.push(Ok(Frame::trailers(trailers)));
    reply
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

struct Peer {
    frontend: Frontend,
    calls: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl Peer {
    async fn start(id: u8, wire: Wire) -> Self {
        let large = matches!(wire, Wire::Large { .. });
        Self::start_with_request(id, wire, large, None).await
    }

    async fn start_with_request(id: u8, wire: Wire, large: bool, after: Option<Key>) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let pin = member_header(&[id; 32]);
        let expected = pin.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(
                    TokioIo::new(socket),
                    service_fn(move |request: Request<Incoming>| {
                        let count = count.clone();
                        let expected = expected.clone();
                        async move {
                            assert_eq!(request.method(), Method::POST);
                            assert_eq!(request.uri().path(), LIST);
                            let mut pins = request.headers().get_all(REPLICA).iter();
                            assert_eq!(pins.next(), Some(&expected));
                            assert!(pins.next().is_none());
                            let profile = request.headers().get_all("x-forge-large-inventory-v1");
                            let mut profile = profile.iter();
                            let expected = large.then(|| HeaderValue::from_static("1"));
                            assert_eq!(profile.next(), expected.as_ref());
                            assert!(profile.next().is_none());
                            let payload = Limited::new(request.into_body(), 1024)
                                .collect()
                                .await
                                .unwrap()
                                .to_bytes();
                            let header = u32::try_from(payload.len() - 5).unwrap().to_be_bytes();
                            assert_eq!(
                                &payload[..5],
                                &[0, header[0], header[1], header[2], header[3]]
                            );
                            let decoded = ListRequest::decode(&payload[5..]).unwrap();
                            assert_eq!(
                                decoded.after,
                                after.as_ref().map_or(&[][..], |key| &key[..])
                            );
                            count.fetch_add(1, Relaxed);
                            Ok::<_, Infallible>(response(id, wire))
                        }
                    }),
                )
                .await;
        });
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(WAIT);
        let mut frontend = Frontend::new(Owner::new(endpoint, addr.port()), false);
        frontend.replica = Some(pin);
        Self {
            frontend,
            calls,
            server,
        }
    }
}

async fn strict(
    profile: Profile,
    after: Option<Key>,
    limit: usize,
    replies: [(u8, Wire); 3],
) -> Result<Page> {
    let [(a, first), (b, second), (c, third)] = replies;
    let large = matches!(profile, Profile::Large);
    let peers = [
        Peer::start_with_request(a, first, large, after).await,
        Peer::start_with_request(b, second, large, after).await,
        Peer::start_with_request(c, third, large, after).await,
    ];
    let frontends = peers.each_ref().map(|peer| peer.frontend.clone());
    let page = timeout(WAIT, live_profile_page(&frontends, after, limit, profile))
        .await
        .expect("strict inventory deadline");
    assert_eq!(
        peers.each_ref().map(|peer| peer.calls.load(Relaxed)),
        [1; 3]
    );
    page
}

fn marked(size: u64) -> Wire {
    Wire::Large {
        headers: &["1"],
        trailer: None,
        size,
    }
}

#[tokio::test]
async fn strict_large_inventory_honors_limits_order_and_cursor() {
    let low = (16 << 20) + 1;
    let high = 128 << 20;
    let first = strict(
        Profile::Large,
        None,
        2,
        [(4, marked(high)), (2, marked(low)), (3, marked(high))],
    )
    .await
    .unwrap();
    assert_eq!(first, (vec![([2; 32], low), ([3; 32], high)], true));
    let last = strict(
        Profile::Large,
        Some([3; 32]),
        3,
        [(4, marked(high)), (5, marked(low)), (6, marked(high))],
    )
    .await
    .unwrap();
    assert_eq!(
        last,
        (
            vec![([4; 32], high), ([5; 32], low), ([6; 32], high)],
            false
        )
    );

    for (cursor, middle) in [
        (None, (5, marked(high + 1))),
        (Some([3; 32]), (3, marked(low))),
    ] {
        let error = strict(
            Profile::Large,
            cursor,
            1,
            [(4, marked(low)), middle, (6, marked(high))],
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("invalid migration entry"));
    }
}

#[tokio::test]
async fn strict_inventory_requires_all_three_matching_profile_replies() {
    for (wire, code) in [
        (Wire::Unavailable, Code::Unavailable),
        (Wire::Clean, Code::DataLoss),
        (
            Wire::Large {
                headers: &["1", "1"],
                trailer: None,
                size: 128,
            },
            Code::DataLoss,
        ),
        (
            Wire::Large {
                headers: &["1"],
                trailer: Some("1"),
                size: 128,
            },
            Code::DataLoss,
        ),
    ] {
        let error = strict(
            Profile::Large,
            None,
            1,
            [(1, marked(16)), (2, wire), (3, marked(32))],
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Status>().unwrap().code(),
            code,
            "{wire:?}"
        );
    }
    let unmarked_oversize = Wire::Large {
        headers: &[],
        trailer: None,
        size: (16 << 20) + 1,
    };
    let error = strict(
        Profile::Standard,
        None,
        1,
        [(1, Wire::Clean), (2, unmarked_oversize), (3, Wire::Clean)],
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("invalid migration entry"));
    let error = strict(
        Profile::Standard,
        None,
        1,
        [(1, Wire::Clean), (2, marked(128)), (3, Wire::Clean)],
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::DataLoss
    );
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn observe(middle: Wire) -> Result<Observation> {
    let peers = [
        Peer::start(1, Wire::Clean).await,
        Peer::start(2, middle).await,
        Peer::start(3, Wire::Clean).await,
    ];
    let frontends = peers.each_ref().map(|peer| peer.frontend.clone());
    let page = timeout(WAIT, observed(&frontends, None, 32, Profile::Standard))
        .await
        .expect("observed page deadline");
    assert_eq!(
        peers.each_ref().map(|peer| peer.calls.load(Relaxed)),
        [1; 3]
    );
    page
}

#[tokio::test]
async fn generated_list_cas_uses_the_first_message_and_first_status() {
    for (wire, code) in [
        (Wire::ExtraMessage, Code::Ok),
        (Wire::ConflictingTrailers(["0", "14"]), Code::Ok),
        (Wire::ConflictingTrailers(["14", "0"]), Code::Unavailable),
        (Wire::InitialStatus("14"), Code::Unavailable),
    ] {
        let peer = Peer::start(2, wire).await;
        // This is the generated decoder control. The production channel
        // now rejects ambiguous statuses before the decoder sees them.
        let dispatch = peer.frontend.unary_channel().unwrap();
        let mut client = MigrationClient::new(dispatch.channel.clone());
        let mut request = tonic::Request::new(ListRequest { after: Vec::new() });
        request.metadata_mut().insert(
            REPLICA,
            dispatch
                .replica
                .as_ref()
                .unwrap()
                .to_str()
                .unwrap()
                .parse()
                .unwrap(),
        );
        let reply = timeout(WAIT, client.list_cas(request))
            .await
            .expect("generated client deadline");
        if code == Code::Ok {
            assert_eq!(reply.unwrap().into_inner(), row(2), "{wire:?}");
        } else {
            assert_eq!(reply.unwrap_err().code(), code, "{wire:?}");
        }
        assert_eq!(peer.calls.load(Relaxed), 1);
    }
}

#[tokio::test]
async fn observed_accepts_clean_pages_and_legitimate_trailers_only_unavailable() {
    let page = observe(Wire::Clean).await.unwrap();
    assert_eq!(page.available, [true; 3]);
    assert_eq!(
        page.rows,
        [
            ([1; 32], 41, [Some(true), Some(false), Some(false)]),
            ([2; 32], 42, [Some(false), Some(true), Some(false)]),
            ([3; 32], 43, [Some(false), Some(false), Some(true)]),
        ]
    );
    assert!(!page.more);

    let page = observe(Wire::Unavailable).await.unwrap();
    assert_eq!(page.available, [true, false, true]);
    assert_eq!(
        page.rows,
        [
            ([1; 32], 41, [Some(true), None, Some(false)]),
            ([3; 32], 43, [Some(false), None, Some(true)]),
        ]
    );
    assert!(!page.more);
}

#[tokio::test]
async fn observed_rejects_the_whole_page_on_ambiguous_completion() {
    for wire in [
        Wire::ExtraMessage,
        Wire::ConflictingTrailers(["0", "14"]),
        Wire::ConflictingTrailers(["14", "0"]),
        Wire::InitialStatus("0"),
        Wire::InitialStatus("14"),
        Wire::LateUnavailable,
    ] {
        let error = match observe(wire).await {
            Ok(page) => panic!("accepted malformed {wire:?}: {page:?}"),
            Err(error) => error,
        };
        let status = error.downcast_ref::<Status>().expect("gRPC failure");
        assert_eq!(status.code(), Code::DataLoss, "{wire:?}: {status}");
    }
}

#[tokio::test]
async fn large_dashboard_requires_profile_evidence_and_bounds_size() {
    for (headers, trailer, size, accepted) in [
        (&["1"][..], None, (16 << 20) + 1, true),
        (&["1"][..], None, 128 << 20, true),
        (&["1"][..], None, (128 << 20) + 1, false),
        (&[][..], None, 128, false),
        (&["0"][..], None, 128, false),
        (&["1", "1"][..], None, 128, false),
        (&[][..], Some("1"), 128, false),
        (&["1"][..], Some("1"), 128, false),
    ] {
        let wire = Wire::Large {
            headers,
            trailer,
            size,
        };
        let peers = [
            Peer::start(1, wire).await,
            Peer::start(2, wire).await,
            Peer::start(3, wire).await,
        ];
        let frontends = peers.each_ref().map(|peer| peer.frontend.clone());
        let result = timeout(WAIT, observed(&frontends, None, 32, Profile::Large))
            .await
            .expect("large inventory deadline");
        assert_eq!(
            peers.each_ref().map(|peer| peer.calls.load(Relaxed)),
            [1; 3]
        );
        assert_eq!(result.is_ok(), accepted, "{wire:?}: {result:?}");
        if let Ok(result) = result {
            assert_eq!(result.rows.len(), 3);
            assert!(result.rows.iter().all(|row| row.1 == size));
        }
    }
}
