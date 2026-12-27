use super::*;
use crate::frontend::ram::{self, Admission};
use http_body_util::BodyStream;
use std::sync::Mutex;
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(6);
type TrailerGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

fn hot_router(peer: Frontend, dir: &Dir) -> Disposable {
    let mut router = router(peer, dir);
    router.ram = ram::Cache::configured(1 << 20, Admission::FirstHit, false).unwrap();
    assert!(router.ram.is_some());
    router
}

fn resident(router: &Disposable) -> usize {
    router
        .ram
        .as_ref()
        .unwrap()
        .snapshot()
        .unwrap()
        .resident_keys
}

// Each of these fixtures expects a single upstream read.
async fn mapped_owner(
    map: impl FnOnce(HttpResponse<Body>) -> HttpResponse<Body> + Send + 'static,
) -> (Frontend, JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = peer(listener.local_addr().unwrap().port());
    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let map = Mutex::new(Some(map));
        let handler = hyper::service::service_fn(move |request| {
            let map = map.lock().unwrap().take().expect("one upstream read");
            async move {
                reply(request, Reply::Exact, member_header(&ID))
                    .await
                    .map(map)
            }
        });
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), handler)
            .await;
    });
    (peer, task)
}

// Use the ordinary exact owner reply and change only its terminal frame.
async fn terminal_owner(mut gate: Option<TrailerGate>) -> (Frontend, JoinHandle<()>) {
    mapped_owner(move |response| {
        response.map(|body| {
            let body = BodyStream::new(body)
                .then(move |frame| {
                    let terminal = frame.as_ref().is_ok_and(Frame::is_trailers);
                    let gate = if terminal { gate.take() } else { None };
                    async move {
                        if terminal {
                            let (reached, release) = gate?;
                            reached.send(()).unwrap();
                            release.await.unwrap();
                        }
                        Some(frame)
                    }
                })
                .filter_map(|frame| frame);
            Body::new(StreamBody::new(body))
        })
    })
    .await
}

async fn stop_owner(task: JoinHandle<()>) {
    task.abort();
    let _ = timeout(WAIT, task).await.expect("fake owner did not stop");
}

#[tokio::test]
async fn hot_reads_refuse_to_admit_bad_bytes_and_incomplete_terminal_evidence() {
    let dir = Dir::new();
    for wire in [
        Reply::Missing,
        Reply::CorruptTail,
        Reply::Truncated,
        Reply::LateMissing,
        Reply::ConflictingTrailers,
    ] {
        let (peer, task) = owner(wire).await;
        let router = hot_router(peer, &dir);
        let result = timeout(WAIT, router.read(read_request(PAYLOAD, 0, 0)))
            .await
            .unwrap();
        assert!(result.is_err(), "invalid reply opened a public stream");
        assert_eq!(resident(&router), 0);
        stop_owner(task).await;
    }

    let (peer, task) = terminal_owner(None).await;
    let router = hot_router(peer, &dir);
    let result = timeout(WAIT, router.read(read_request(PAYLOAD, 0, 0)))
        .await
        .unwrap();
    assert!(
        result.is_err(),
        "a full body without trailers opened a public stream"
    );
    assert_eq!(resident(&router), 0);
    stop_owner(task).await;
}

#[tokio::test]
async fn hot_read_rejects_http_502_with_exact_bytes_and_ok_trailers() {
    let dir = Dir::new();
    let (peer, task) = mapped_owner(|mut response| {
        *response.status_mut() = hyper::StatusCode::BAD_GATEWAY;
        response
    })
    .await;
    let router = hot_router(peer, &dir);
    let result = timeout(WAIT, router.read(read_request(PAYLOAD, 0, 0)))
        .await
        .expect("HTTP 502 read deadline");
    stop_owner(task).await;
    let status = result.err().expect("HTTP 502 opened a public stream");
    assert_eq!(status.code(), Code::DataLoss, "{status:?}");
    assert_eq!(resident(&router), 0);
}

#[tokio::test]
async fn hot_read_partial_reply_does_not_admit_even_after_full_owner_verification() {
    let dir = Dir::new();
    let (peer, task) = owner(Reply::Exact).await;
    let router = hot_router(peer, &dir);
    let mut body = timeout(WAIT, router.read(read_request(PAYLOAD, 1, 2)))
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    let frame = timeout(WAIT, body.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(&frame.data[..], &PAYLOAD[1..3]);
    assert!(timeout(WAIT, body.next()).await.unwrap().is_none());
    assert_eq!(resident(&router), 0);
    stop_owner(task).await;
}

#[tokio::test]
async fn hot_read_waits_for_trailers_then_serves_resident_bytes_with_a_charged_slice() {
    let dir = Dir::new();
    let (reached, terminal) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    let (peer, task) = terminal_owner(Some((reached, proceed))).await;
    let router = hot_router(peer, &dir);
    let reader = router.clone();
    let fill = tokio::spawn(async move { reader.read(read_request(PAYLOAD, 0, 0)).await });
    timeout(WAIT, terminal).await.unwrap().unwrap();
    assert_eq!(resident(&router), 0);
    assert!(
        !fill.is_finished(),
        "read completed with the trailers still held"
    );
    release.send(()).unwrap();

    let mut first = timeout(WAIT, fill)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_inner();
    let frame = timeout(WAIT, first.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(&frame.data[..], PAYLOAD);
    assert!(timeout(WAIT, first.next()).await.unwrap().is_none());
    drop((frame, first));
    assert_eq!(resident(&router), 1);
    stop_owner(task).await;

    let mut full = timeout(WAIT, router.read(read_request(PAYLOAD, 0, 0)))
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    let frame = timeout(WAIT, full.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(&frame.data[..], PAYLOAD);
    assert!(timeout(WAIT, full.next()).await.unwrap().is_none());
    drop((frame, full));

    let slots = &router.transport().transfers;
    let free = slots.available_permits();
    assert!(free > 0);
    let mut hit = timeout(WAIT, router.read(read_request(PAYLOAD, 2, 4)))
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    let frame = timeout(WAIT, hit.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(&frame.data[..], &PAYLOAD[2..6]);
    let slice = frame.data.slice(1..3);
    drop((frame, hit));
    assert_eq!(slots.available_permits(), free - 1);
    assert_eq!(&slice[..], &PAYLOAD[3..5]);
    drop(slice);
    assert_eq!(slots.available_permits(), free);

    let resource_name = format!(
        "uploads/status/{}",
        read_request(PAYLOAD, 0, 0).into_inner().resource_name
    );
    assert!(
        timeout(
            WAIT,
            router.query_write_status(Request::new(QueryWriteStatusRequest { resource_name }))
        )
        .await
        .unwrap()
        .is_err(),
        "write status used the resident payload instead of a fresh owner proof"
    );
}
