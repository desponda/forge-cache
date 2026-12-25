use super::charge_response;
use http_body_util::Full;
use hyper::{
    HeaderMap,
    body::{Body as HttpBody, Frame},
};
use prost::bytes::Bytes;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tokio::sync::Semaphore;
use tonic::{Code, Status, body::Body};

type Step = Poll<Option<Result<Frame<Bytes>, Status>>>;

struct Script<const N: usize>(std::array::IntoIter<Step, N>);

impl<const N: usize> HttpBody for Script<N> {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Step {
        self.0.next().expect("polled past the fixture steps")
    }
}

fn wrap(body: Body) -> (Body, Arc<Semaphore>) {
    let pool = Arc::new(Semaphore::new(1));
    let permit = Arc::new(pool.clone().try_acquire_owned().unwrap());
    (charge_response(body, permit), pool)
}

fn scripted<const N: usize>(steps: [Step; N]) -> (Body, Arc<Semaphore>) {
    wrap(Body::new(Script(steps.into_iter())))
}

fn poll(body: &mut Body) -> Step {
    Pin::new(body).poll_frame(&mut Context::from_waker(Waker::noop()))
}

fn next_frame(body: &mut Body) -> Frame<Bytes> {
    match poll(body) {
        Poll::Ready(Some(Ok(frame))) => frame,
        other => panic!("expected a response frame, got {other:?}"),
    }
}

fn data(bytes: &'static [u8]) -> Step {
    Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(bytes)))))
}

fn trailers(headers: HeaderMap) -> Step {
    Poll::Ready(Some(Ok(Frame::trailers(headers))))
}

#[test]
fn trailers_release_the_body_charge_and_each_retained_data_slice_stays_charged() {
    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", "0".parse().unwrap());

    // Either frame's slice can be the sole outstanding reference.
    for first_drop in [0, 1] {
        let (mut body, pool) =
            scripted([data(b"first"), data(b"second"), trailers(headers.clone())]);
        assert_eq!(pool.available_permits(), 0);
        let mut retained = [b"first".as_slice(), b"second"].map(|expected| {
            let bytes = next_frame(&mut body).into_data().unwrap();
            assert_eq!(bytes.as_ref(), expected);
            Some(bytes.slice(1..))
        });
        assert_eq!(next_frame(&mut body).into_trailers().unwrap(), headers);

        assert!(retained[first_drop].take().is_some());
        assert_eq!(pool.available_permits(), 0);
        assert!(retained[1 - first_drop].take().is_some());
        // Keep the wrapper alive and check before any follow-up EOF poll.
        assert_eq!(pool.available_permits(), 1);
        assert!(matches!(poll(&mut body), Poll::Ready(None)));
    }
}

#[test]
fn eof_releases_the_body_charge_before_drop() {
    let (mut body, pool) = scripted([Poll::Pending, data(b"final"), Poll::Ready(None)]);
    assert!(poll(&mut body).is_pending());
    assert_eq!(pool.available_permits(), 0);
    assert_eq!(
        next_frame(&mut body).into_data().unwrap().as_ref(),
        b"final"
    );
    assert_eq!(pool.available_permits(), 0);
    assert!(matches!(poll(&mut body), Poll::Ready(None)));
    assert_eq!(pool.available_permits(), 1);
    assert!(matches!(poll(&mut body), Poll::Ready(None)));
}

#[test]
fn error_releases_the_body_charge_before_drop() {
    let (mut body, pool) = scripted([Poll::Ready(Some(Err(Status::data_loss("fixture failure"))))]);
    assert_eq!(pool.available_permits(), 0);
    let Poll::Ready(Some(Err(error))) = poll(&mut body) else {
        panic!("expected the response body error");
    };
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(error.message(), "fixture failure");
    assert_eq!(pool.available_permits(), 1);
    assert!(matches!(poll(&mut body), Poll::Ready(None)));
}

#[test]
fn trailers_terminate_a_source_that_would_send_late_data() {
    let mut headers = HeaderMap::new();
    headers.insert("grpc-status", "0".parse().unwrap());
    let (mut body, pool) = scripted([trailers(headers.clone()), data(b"late bytes")]);
    assert_eq!(next_frame(&mut body).into_trailers().unwrap(), headers);
    // Reacquire while the wrapper is still live and the source has DATA.
    let _next_call = pool.try_acquire().expect("trailers must release the slot");
    assert!(matches!(poll(&mut body), Poll::Ready(None)));
}

#[test]
fn cancelling_partial_delivery_releases_only_the_body_reference() {
    let (mut body, pool) = scripted([data(b"partial"), Poll::Pending]);
    let slice = next_frame(&mut body).into_data().unwrap().slice(1..4);
    assert!(poll(&mut body).is_pending());
    drop(body);
    assert_eq!(slice.as_ref(), b"art");
    assert_eq!(pool.available_permits(), 0);
    drop(slice);
    assert_eq!(pool.available_permits(), 1);
}

#[test]
fn an_empty_response_releases_capacity_by_eof() {
    let (mut body, pool) = wrap(Body::empty());
    if !body.is_end_stream() {
        assert!(matches!(poll(&mut body), Poll::Ready(None)));
    }
    // A transport can skip the EOF poll when is_end_stream is true.
    assert_eq!(pool.available_permits(), 1);
    assert!(matches!(poll(&mut body), Poll::Ready(None)));
}

#[test]
fn reporting_end_stream_after_final_data_cannot_require_an_extra_poll() {
    let (mut body, pool) = wrap(Body::new(Full::new(Bytes::from_static(b"last data"))));
    let slice = next_frame(&mut body).into_data().unwrap().slice(5..);
    assert_eq!(slice.as_ref(), b"data");
    assert_eq!(pool.available_permits(), 0);
    let ended = body.is_end_stream();
    drop(slice);
    if !ended {
        assert!(matches!(poll(&mut body), Poll::Ready(None)));
    }
    assert_eq!(pool.available_permits(), 1);
}
