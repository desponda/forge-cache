use super::*;

fn quota(limit: u64, used: u64) -> Option<CapacityQuota> {
    Some(CapacityQuota {
        limit,
        used,
        remaining: limit - used,
    })
}

fn sample() -> CapacityResponse {
    CapacityResponse {
        bytes: quota(100, 40),
        objects: quota(10, 3),
        parts: quota(8, 4),
        committed_end_bytes: 30,
        reserved_tail_bytes: 7,
        action_result_bytes: 3,
        indexed_chunk_bytes: Some(20),
        segment_writable: true,
        payload_file_bytes: Some(34),
        // A path observation can lag or lead the logical revision.
        index_file_bytes: Some(0),
        index_allocated_bytes: Some(u64::MAX),
        ..Default::default()
    }
}

#[tokio::test]
async fn only_recovery_retries_busy_inventory_within_its_original_deadline() {
    use std::future::ready;
    for (purpose, refusal, busy_count, expected) in [
        (Probe::Observation, "busy", 1, 1),
        (Probe::Recovery, "busy", 2, 3),
        (Probe::Recovery, "busy", 9, 5),
        (Probe::Recovery, "identity_mismatch", 1, 1),
        (Probe::Recovery, "invalid_response", 1, 1),
        (Probe::Recovery, "transport_error", 1, 1),
        (Probe::Recovery, "timeout", 1, 1),
    ] {
        let mut attempts = 0;
        let result = purpose
            .read(Instant::now() + health::PROBE_LIMIT, || {
                attempts += 1;
                ready(if attempts <= busy_count {
                    Err(refusal)
                } else {
                    Ok(sample())
                })
            })
            .await;
        assert_eq!(attempts, expected);
        if expected > busy_count {
            assert_eq!(result.unwrap(), sample());
        } else {
            assert_eq!(result.unwrap_err(), refusal);
        }
    }
    let expired = Probe::Recovery
        .read(Instant::now(), || -> std::future::Ready<Reading> {
            panic!("late probe")
        })
        .await;
    assert_eq!(expired.unwrap_err(), "timeout");
}

#[test]
fn validates_all_quota_arithmetic_and_rejects_inconsistent_samples() {
    assert!(valid(&sample()));
    assert!(valid(&CapacityResponse {
        bytes: quota(u64::MAX, u64::MAX),
        committed_end_bytes: u64::MAX,
        reserved_tail_bytes: 0,
        action_result_bytes: 0,
        indexed_chunk_bytes: None,
        ..sample()
    }));
    for bad in [
        CapacityResponse {
            bytes: None,
            ..sample()
        },
        CapacityResponse {
            objects: None,
            ..sample()
        },
        CapacityResponse {
            parts: None,
            ..sample()
        },
        CapacityResponse {
            objects: quota(10, 5),
            ..sample()
        },
        CapacityResponse {
            parts: Some(CapacityQuota {
                limit: 3,
                used: 4,
                remaining: 0,
            }),
            ..sample()
        },
        CapacityResponse {
            bytes: quota(100, 41),
            ..sample()
        },
        CapacityResponse {
            objects: Some(CapacityQuota {
                limit: 10,
                used: 3,
                remaining: 6,
            }),
            ..sample()
        },
        CapacityResponse {
            committed_end_bytes: u64::MAX,
            ..sample()
        },
        CapacityResponse {
            committed_end_bytes: u64::MAX - 7,
            ..sample()
        },
        CapacityResponse {
            indexed_chunk_bytes: Some(31),
            ..sample()
        },
    ] {
        assert!(!valid(&bad), "{bad:?}");
    }
}

#[test]
fn reports_distinct_minimum_quotas_and_preserves_port_order_and_unknowns() {
    let ports = [5678, 9012, 1234];
    let b = CapacityResponse {
        bytes: quota(41, 40),
        parts: quota(16, 4),
        ..sample()
    };
    let c = CapacityResponse {
        objects: quota(3, 3),
        parts: quota(16, 4),
        ..sample()
    };
    let report = group(2, Some(ports), [Ok(sample()), Ok(b), Ok(c)]);
    assert_eq!(report["group"], 2);
    assert_eq!(report["ports"], json!(ports));
    assert_eq!(
        report["quota_headroom"],
        json!({ "bytes": "1", "objects": "0", "parts": "4" })
    );
    let owners = report["owners"].as_array().unwrap();
    assert_eq!(owners.len(), 3);
    for (i, port) in ports.into_iter().enumerate() {
        assert_eq!(owners[i]["port"], port);
        assert_eq!(owners[i]["status"], "ok");
    }
    let observed = &owners[0]["capacity"];
    assert_eq!(observed["index_file_bytes"], "0");
    assert!(observed["payload_allocated_bytes"].is_null());
    assert_eq!(observed["index_allocated_bytes"], "18446744073709551615");

    let partial = group(2, Some(ports), [Ok(sample()), Err("busy"), Ok(sample())]);
    assert!(partial["quota_headroom"].is_null());
    assert_eq!(
        partial["owners"][1],
        json!({ "port": 9012, "status": "busy", "capacity": null })
    );
    assert_eq!(partial["owners"][2]["status"], "ok");

    let fenced = CapacityResponse {
        segment_writable: false,
        ..sample()
    };
    let report = group(2, Some(ports), [Ok(sample()), Ok(sample()), Ok(fenced)]);
    assert!(report["quota_headroom"].is_null());
    assert_eq!(report["owners"][2]["capacity"]["segment_writable"], false);
}

#[test]
fn requires_one_exact_initial_pin_and_classifies_refusals() {
    let expected = "expected".parse().unwrap();
    let mut headers = MetadataMap::new();
    assert_eq!(check_pin(&headers, &expected), Err("identity_mismatch"));
    headers.insert(incoming::REPLICA, "wrong".parse().unwrap());
    assert_eq!(check_pin(&headers, &expected), Err("identity_mismatch"));
    headers.insert(incoming::REPLICA, expected.clone());
    assert!(check_pin(&headers, &expected).is_ok());
    headers.append(incoming::REPLICA, expected.clone());
    assert_eq!(check_pin(&headers, &expected), Err("identity_mismatch"));

    for (status, label) in [
        (
            Status::unavailable(incoming::WRONG_MEMBER),
            "identity_mismatch",
        ),
        (Status::unavailable(crate::migration::STORE_BUSY), "busy"),
        (Status::resource_exhausted("inventory busy"), "busy"),
        (Status::unimplemented(""), "unsupported"),
        (Status::data_loss("wrong result"), "rpc_error"),
    ] {
        assert_eq!(refusal(status), label);
    }
}

#[tokio::test]
async fn capacity_rejects_wrong_large_reply_profile_even_with_exact_pin_and_payload() {
    use http_body_util::StreamBody;
    use hyper::{
        HeaderMap, Request as HttpRequest, Response as HttpResponse,
        body::{Bytes, Frame},
    };
    use prost::Message;
    use std::convert::Infallible;

    let pin = HeaderValue::from_static(
        "large-v1.0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    );
    let encoded = sample().encode_to_vec();
    let mut message = vec![0];
    message.extend(u32::try_from(encoded.len()).unwrap().to_be_bytes());
    message.extend(encoded);
    let message = Bytes::from(message);

    for (initial, terminal, accepted) in [
        (&["1"][..], None, true),
        (&[][..], None, false),
        (&["2"][..], None, false),
        (&["1", "1"][..], None, false),
        (&[][..], Some("1"), false),
        (&["1"][..], Some("1"), false),
    ] {
        let channel = tower::service_fn(|request: HttpRequest<Body>| {
            assert_eq!(request.uri().path(), METHOD);
            assert_eq!(request.headers()[incoming::REPLICA], pin);
            assert_eq!(request.headers()[LARGE_INVENTORY], "1");
            let mut trailers = HeaderMap::new();
            trailers.insert("grpc-status", HeaderValue::from_static("0"));
            if let Some(value) = terminal {
                trailers.insert(LARGE_INVENTORY, HeaderValue::from_static(value));
            }
            let frames = [
                Ok::<_, Infallible>(Frame::data(message.clone())),
                Ok(Frame::trailers(trailers)),
            ];
            let mut reply =
                HttpResponse::new(Body::new(StreamBody::new(tokio_stream::iter(frames))));
            let headers = reply.headers_mut();
            headers.insert("content-type", HeaderValue::from_static("application/grpc"));
            headers.insert(incoming::REPLICA, pin.clone());
            for &value in initial {
                headers.append(LARGE_INVENTORY, HeaderValue::from_static(value));
            }
            std::future::ready(Ok::<_, Infallible>(reply))
        });
        let result = request_capacity(channel, &pin, Profile::Large).await;
        if accepted {
            assert_eq!(result.unwrap(), sample());
        } else {
            assert_eq!(
                result.unwrap_err(),
                "invalid_response",
                "{initial:?}/{terminal:?}"
            );
        }
    }
}

#[tokio::test]
async fn wrong_profile_or_member_cannot_supply_large_capacity_headroom() {
    use http_body_util::StreamBody;
    use hyper::{
        HeaderMap, Request as HttpRequest, Response as HttpResponse,
        body::{Bytes, Frame},
    };
    use prost::Message;
    use std::convert::Infallible;

    let identity = [0x13; 32];
    let raw = "13".repeat(32);
    let typed = format!("large-v1.{raw}");
    let wrong = format!("large-v1.{}", "14".repeat(32));
    let pin = health::owner_pin(&identity, Profile::Large);
    assert_eq!(pin.as_bytes(), typed.as_bytes());
    let encoded = sample().encode_to_vec();
    let mut message = vec![0];
    message.extend(u32::try_from(encoded.len()).unwrap().to_be_bytes());
    message.extend(encoded);
    let message = Bytes::from(message);

    for (answer, advertised, terminal, expected_status) in [
        (None, false, false, "identity_mismatch"),
        (Some(raw.as_str()), false, false, "identity_mismatch"),
        (Some(wrong.as_str()), false, false, "identity_mismatch"),
        (Some(typed.as_str()), true, false, "invalid_response"),
        (Some(typed.as_str()), false, true, "invalid_response"),
    ] {
        let channel = tower::service_fn(|request: HttpRequest<Body>| {
            let pins = request.headers().get_all(incoming::REPLICA);
            assert_eq!(pins.iter().count(), 1);
            assert_eq!(pins.iter().next().unwrap().as_bytes(), typed.as_bytes());
            let markers = request.headers().get_all(LARGE_INVENTORY);
            assert_eq!(markers.iter().count(), 1);
            assert_eq!(markers.iter().next().unwrap(), "1");

            let mut trailers = HeaderMap::new();
            trailers.insert("grpc-status", HeaderValue::from_static("0"));
            if terminal {
                trailers.insert(incoming::LARGE_REPLICA, raw.parse().unwrap());
            }
            let frames = [
                Ok::<_, Infallible>(Frame::data(message.clone())),
                Ok(Frame::trailers(trailers)),
            ];
            let mut response =
                HttpResponse::new(Body::new(StreamBody::new(tokio_stream::iter(frames))));
            let headers = response.headers_mut();
            headers.insert("content-type", HeaderValue::from_static("application/grpc"));
            headers.insert(LARGE_INVENTORY, HeaderValue::from_static("1"));
            if let Some(answer) = answer {
                headers.insert(incoming::REPLICA, answer.parse().unwrap());
            }
            if advertised {
                headers.insert(incoming::LARGE_REPLICA, raw.parse().unwrap());
            }
            std::future::ready(Ok::<_, Infallible>(response))
        });
        let reading = request_capacity(channel, &pin, Profile::Large).await;
        assert_eq!(reading.as_ref().unwrap_err(), &expected_status);
        let report = group(0, None, [Ok(sample()), reading, Ok(sample())]);
        assert!(report["quota_headroom"].is_null());
        assert!(report["owners"][1]["capacity"].is_null());
    }
}
