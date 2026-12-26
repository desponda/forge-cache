//! Exercise the write guard through real HTTP/2 with an independently held request body.
use super::*;
use std::task::Poll;

const WRITE: &str = "/google.bytestream.ByteStream/Write";
const NAME: &str = "uploads/progress/blobs/test/size";
const EXPECTED_PIN: &str = "fixture-owner";

fn request_frames(data: &[u8], finish: bool) -> Vec<WriteRequest> {
    if data.is_empty() {
        return vec![WriteRequest {
            resource_name: NAME.into(),
            finish_write: finish,
            ..Default::default()
        }];
    }
    data.chunks(2)
        .enumerate()
        .map(|(index, chunk)| WriteRequest {
            resource_name: if index == 0 {
                NAME.into()
            } else {
                String::new()
            },
            write_offset: (2 * index) as i64,
            finish_write: finish && 2 * index + chunk.len() == data.len(),
            data: chunk.to_vec(),
        })
        .collect()
}

fn grpc_frame(message: impl Message) -> Vec<u8> {
    let mut bytes = vec![0];
    bytes.extend(u32::try_from(message.encoded_len()).unwrap().to_be_bytes());
    message.encode(&mut bytes).unwrap();
    bytes
}

async fn observe_write(
    frames: Vec<WriteRequest>,
    expected_bytes: i64,
    close_request: bool,
) -> Result<WriteResponse, Status> {
    let (client, server) = duplex(16 << 10);
    let stream = Mutex::new(Some(client));
    let channel = Endpoint::from_static("http://write-progress.test").connect_with_connector_lazy(
        tower::service_fn(move |_| {
            ready(
                stream
                    .lock()
                    .unwrap()
                    .take()
                    .map(TokioIo::new)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
            )
        }),
    );
    let expected: Vec<_> = frames.iter().cloned().flat_map(grpc_frame).collect();
    let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let held_request = Arc::new(Mutex::new(None));
    let observation = seen.clone();
    let hold = held_request.clone();
    let mut servers = JoinSet::new();
    servers.spawn(http2::Builder::new(TokioExecutor::new()).serve_connection(
        TokioIo::new(server),
        service_fn(move |request: HttpRequest<hyper::body::Incoming>| {
            let expected = expected.clone();
            let observation = observation.clone();
            let hold = hold.clone();
            async move {
                assert_eq!(request.uri().path(), WRITE);
                let pins = request.headers().get_all(crate::incoming::REPLICA);
                let mut pins = pins.iter();
                assert_eq!(pins.next().unwrap(), EXPECTED_PIN);
                assert!(pins.next().is_none());
                let mut input = request.into_body();
                let mut read = Vec::new();
                while read.len() < expected.len() {
                    let frame = input.frame().await.unwrap().unwrap();
                    let bytes = frame.into_data().unwrap();
                    assert!(bytes.len() <= expected.len() - read.len());
                    read.extend_from_slice(&bytes);
                }
                assert_eq!(read, expected);
                if close_request {
                    while let Some(frame) = input.frame().await {
                        assert!(frame.unwrap().into_data().unwrap().is_empty());
                    }
                } else {
                    assert!(!input.is_end_stream());
                    // Keep the body open until the client has decided. The
                    // response has a single correctly sized message and OK.
                    assert!(hold.lock().unwrap().replace(input).is_none());
                }
                observation.store(true, Ordering::Release);
                let payload = grpc_frame(WriteResponse {
                    committed_size: expected_bytes,
                });
                let mut trailers = hyper::HeaderMap::new();
                trailers.insert("grpc-status", "0".parse().unwrap());
                let reply = hyper::Response::builder()
                    .header("content-type", "application/grpc")
                    .body(Body::new(StreamBody::new(tokio_stream::iter([
                        Ok::<_, Infallible>(Frame::data(Bytes::from(payload))),
                        Ok(Frame::trailers(trailers)),
                    ]))))
                    .unwrap();
                Ok::<_, Infallible>(reply)
            }
        }),
    ));
    let channel = RequestChannel {
        owner: crate::frontend::owner::Owner::new(
            Endpoint::from_static("http://in-memory.test"),
            0,
        ),
        replica: Some(EXPECTED_PIN.parse().unwrap()),
        permit: Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
        channel,
    };
    let source = tokio_stream::iter(frames)
        .chain(tokio_stream::pending::<WriteRequest>().take(usize::from(!close_request)));
    let response = timeout(WAIT, write(channel, source))
        .await
        .expect("in-memory upload deadline")
        .map(Response::into_inner);
    assert!(
        seen.load(Ordering::Acquire),
        "owner sent a clean acknowledgement"
    );
    drop(held_request.lock().unwrap().take());
    response
}

#[tokio::test]
async fn clean_write_needs_finish_and_request_end() {
    for data in [b"".as_slice(), b"abc"] {
        let response = observe_write(request_frames(data, true), data.len() as i64, true)
            .await
            .unwrap();
        assert_eq!(response.committed_size, data.len() as i64);
    }
    // A stream that ends without the finish marker still cannot attest to
    // a complete upload, even if the transport accepts its EOF.
    let response = observe_write(request_frames(b"ab", false), 2, true).await;
    assert_eq!(response.unwrap_err().code(), Code::DataLoss);
}

#[tokio::test]
async fn clean_reply_before_encoded_request_end_is_never_accepted() {
    for finish in [false, true] {
        let response = observe_write(request_frames(b"ab", finish), 2, false).await;
        let error = response.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        assert_eq!(
            error.message(),
            "owner acknowledged before upload request completion"
        );
    }
}

#[test]
fn write_body_poll_progress_is_local_to_an_attempt() {
    let complete = Arc::new(WriteProgress::default());
    complete.finish_frame.store(true, Ordering::Release);
    let untouched = Arc::new(WriteProgress::default());
    let mut body = WriteBody {
        body: Body::empty(),
        progress: complete.clone(),
        watch_first_data: false,
    };
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(!complete.request_end.load(Ordering::Acquire));
    assert!(matches!(
        Pin::new(&mut body).poll_frame(&mut cx),
        Poll::Ready(None)
    ));
    assert!(complete.request_end.load(Ordering::Acquire));
    assert!(!untouched.request_end.load(Ordering::Acquire));
}
