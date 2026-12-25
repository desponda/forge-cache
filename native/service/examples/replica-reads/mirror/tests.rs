use super::super::wire::{build::bazel::remote::execution::v2 as api, google::rpc};
use super::*;

#[test]
fn mirror_v1_pins_corpus_and_requires_exact_verdict_and_bytes() {
    let blob = Blob::new(vec![37; BLOB_BYTES]);
    assert_eq!(blob.id.size_bytes, 65536);
    assert_eq!(
        blob.id.hash,
        "167223a2ddf34a15b6fb040bc708328ab68052a254676d495fe918cfa1f6a5cb"
    );
    let reply = |item| api::BatchReadBlobsResponse {
        responses: vec![item],
    };
    let success = api::batch_read_blobs_response::Response {
        digest: Some(blob.id.clone()),
        data: blob.data.to_vec().into(),
        ..Default::default()
    };
    assert_eq!(
        wire::check_read(reply(success.clone()), &blob).unwrap(),
        None
    );

    let mut miss = success.clone();
    miss.data.clear();
    miss.status = Some(rpc::Status {
        code: 5,
        ..Default::default()
    });
    assert_eq!(
        wire::check_read(reply(miss.clone()), &blob)
            .unwrap()
            .as_deref(),
        Some("item_5")
    );
    miss.data = vec![0].into();
    assert!(wire::check_read(reply(miss), &blob).is_err());

    let mut wrong_bytes = success.clone();
    let mut changed = wrong_bytes.data.to_vec();
    changed[0] ^= 1;
    wrong_bytes.data = changed.into();
    let mut wrong_size = success.clone();
    wrong_size.digest.as_mut().unwrap().size_bytes += 1;
    let mut compressed = success;
    compressed.compressor = 1;
    for item in [wrong_bytes, wrong_size, compressed] {
        assert!(wire::check_read(reply(item), &blob).is_err());
    }
    assert!(wire::check_read(api::BatchReadBlobsResponse::default(), &blob).is_err());
}

#[test]
fn mirror_v1_keeps_failures_out_of_the_percentile_samples() {
    let measured = || Observations {
        samples: (1..=99).rev().collect(),
        failures: BTreeMap::from([("rpc_14".into(), 1), ("item_5".into(), 284)]),
    };
    let warm = Observations {
        samples: vec![1; 23],
        failures: BTreeMap::from([("rpc_4".into(), 1)]),
    };
    let counts = deltas([None, Some(19), Some(24)], [None, Some(75), Some(67)]).unwrap();
    assert_eq!(
        case_report(4, warm, measured(), 1_000_000_000, counts).unwrap(),
        json!({
            "offline":true,"concurrency":4,"elapsed_ns":1000000000u64,"succeeded":99,"errors":285,
            "errors_by_code":{"rpc_14":1,"item_5":284},"warmup_errors":{"rpc_4":1},
            "owner_hits":[null,56,43],"successes_per_second":99.0,"p50_ns":50,"p95_ns":95,"p99_ns":99,
            "insufficient":true,
        })
    );
    let warm = || Observations {
        samples: vec![1; WARMUP],
        failures: BTreeMap::new(),
    };
    let measured = || Observations {
        samples: vec![1; ATTEMPTS],
        failures: BTreeMap::new(),
    };
    assert!(case_report(1, warm(), measured(), 99, [Some(128); 3]).is_ok());
    assert!(case_report(1, warm(), measured(), 99, [Some(127); 3]).is_err());
    assert!(deltas([None, Some(7), Some(8)], [None, Some(6), Some(8)]).is_err());
    assert!(deltas([None, Some(7), Some(8)], [Some(0), Some(7), Some(8)]).is_err());
}

#[test]
fn mirror_metrics_require_one_complete_hit_counter() {
    let body = "forge_cache_batch_read_blobs_items_total{outcome=\"miss\"} 9\nforge_cache_batch_read_blobs_items_total{outcome=\"hit\"} 18\n";
    let response = |status, body: &str| {
        format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    assert_eq!(parse_hits(&response("200 OK", body)).unwrap(), 18);
    assert!(parse_hits(&response("200 OK", &body.repeat(2))).is_err());
    assert!(parse_hits(&response("307 Temporary Redirect", body)).is_err());
    assert!(parse_hits(&response("200 OK", &body.replace("18", "-1"))).is_err());
    assert!(parse_hits(&response("200 OK", &body.replace("hit", "joined"))).is_err());
    let reply = response("200 OK", body);
    assert!(parse_hits(&reply[..reply.len() - 1]).is_err());
}
