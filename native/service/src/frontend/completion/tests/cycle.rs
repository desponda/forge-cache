use super::*;
use crate::incoming::{CYCLE_REPLICA, LARGE_REPLICA, REPLICA, cycle_member_pin, member_header};

#[test]
fn cycle_echo_covers_success_and_opening_miss() {
    let raw = member_header(&[1; 32]);
    let expected = cycle_member_pin(&raw);
    for code in [Code::Ok, Code::NotFound] {
        let reply = || Status::new(code, "").into_http();
        let check = |response| {
            let inspected = inspect_owner(response, Some(&expected));
            Status::from_header_map(inspected.headers()).unwrap().code()
        };
        assert_eq!(check(reply()), Code::DataLoss);
        let mut exact = reply();
        exact.headers_mut().insert(REPLICA, expected.clone());
        assert_eq!(check(exact), code);
        for (name, value) in [
            (REPLICA, raw.clone()),
            (REPLICA, cycle_member_pin(&member_header(&[2; 32]))),
            (LARGE_REPLICA, raw.clone()),
            (CYCLE_REPLICA, raw.clone()),
            (REPLICA, expected.clone()),
        ] {
            let mut bad = reply();
            if name != REPLICA || value == expected {
                bad.headers_mut().insert(REPLICA, expected.clone());
            }
            bad.headers_mut().append(name, value);
            assert_eq!(check(bad), Code::DataLoss);
        }
    }
    let refused = Status::unavailable("wrong owner").into_http();
    assert_eq!(
        Status::from_header_map(inspect_owner(refused, Some(&expected)).headers())
            .unwrap()
            .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn cycle_rejects_second_identity_at_completion() {
    let expected = cycle_member_pin(&member_header(&[3; 32]));
    let mut trailers = hyper::HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    trailers.insert(REPLICA, expected.clone());
    let frames = tokio_stream::iter([Ok::<_, Infallible>(Frame::<Bytes>::trailers(trailers))]);
    let response = hyper::Response::builder()
        .header(REPLICA, &expected)
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(frames)))
        .unwrap();
    let mut body = inspect_owner(response, Some(&expected)).into_body();
    let trailers = body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_trailers()
        .unwrap();
    assert_eq!(trailers["grpc-status"], "15");
}
