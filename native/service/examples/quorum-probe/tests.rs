use super::*;
use std::collections::BTreeSet;

#[test]
fn absent_owner_probe_is_explicit_and_bounded() {
    let opts = Options::parse(["owner-absent", "19102", "4294967295", "1"]).unwrap();
    assert_eq!(opts.mode.name(), "owner-absent");
    assert_eq!((opts.port, opts.first, opts.count), (19102, MAX_ID, 1));
    for args in [
        ["owner-absent", "0", "1", "1"],
        ["owner-absent", "19102", "4294967295", "2"],
        ["owner-absent", "19102", "1", "33"],
    ] {
        assert!(Options::parse(args).is_err());
    }
}

#[test]
fn cli_bounds_primary_and_reserved_ranges() {
    let opts = Options::parse(["seed", "65535", "2147483616", "32"]).unwrap();
    assert_eq!(
        (opts.port, opts.first, opts.count),
        (65535, REFUSAL_BASE - 32, 32)
    );
    let opts = Options::parse(["action-hit", "9093", "2147483616", "32"]).unwrap();
    assert_eq!(opts.mode.name(), "action-hit");
    assert_eq!(opts.first + opts.count, REFUSAL_BASE);
    let opts = Options::parse(["missing", "1", "4294967264", "32"]).unwrap();
    assert_eq!(opts.first + opts.count - 1, MAX_ID);
    let opts = Options::parse(["owner-audit", "19101", "2147483648", "8"]).unwrap();
    assert_eq!(
        (opts.mode, opts.port, opts.first, opts.count),
        (Mode::OwnerAudit, 19101, REFUSAL_BASE, 8)
    );
    for args in [
        ["unexpected", "1", "0", "1"],
        ["verify", "0", "0", "1"],
        ["verify", "65536", "0", "1"],
        ["verify", "1", "-1", "1"],
        ["verify", "1", "0", "0"],
        ["verify", "1", "0", "33"],
        ["action-hit", "1", "2147483647", "2"],
        ["action-hit", "1", "0", "33"],
        ["read-only", "1", "2147483647", "2"],
        ["unavailable", "1", "2147483648", "1"],
        ["seed", "1", "2147483648", "1"],
        ["missing", "1", "4294967295", "2"],
        ["missing", "1", "18446744073709551615", "2"],
        ["owner-audit", "0", "2147483648", "8"],
        ["owner-audit", "19101", "4294967295", "2"],
        ["owner-audit", "19101", "2147483648", "33"],
    ] {
        assert!(Options::parse(args).is_err(), "accepted {args:?}");
    }
}

#[test]
fn fixture_pins_payloads_and_reserves_disjoint_refusal_ids() {
    let record = Record::new(0);
    assert_eq!(
        record.action.hash,
        "b0bbb8231c3dcabb57911f7ed1d81959c80cd3fb7c7e151e8f308c130a20a132"
    );
    for (blob, (size, hash)) in record.blobs().into_iter().zip([
        (
            64,
            "8633d1d22692163e3ed044c38e229a0ffe7e605778daf266286080dab0b38b7a",
        ),
        (
            131089,
            "8f18fef122d75b7109eb8e2a5a1905e3bce903f453df26be957656ba33fe6bfc",
        ),
        (
            73,
            "18f763c6421c42ef4cfc90938c86bef7cf2f5807b944b09d38d2ba5ce40cb9e6",
        ),
    ]) {
        assert_eq!(blob.digest.size_bytes, size);
        assert_eq!(blob.digest.hash, hash);
    }
    let mut seen = BTreeSet::new();
    for id in [
        0,
        1,
        REFUSAL_BASE - 1,
        REFUSAL_BASE,
        REFUSAL_BASE + 1,
        MAX_ID,
    ] {
        let record = Record::new(id);
        let [output, stdout, stderr] = record.blobs();
        let before = record.result(true);
        let after = record.result(false);
        assert_ne!(before, after);
        assert_eq!(before.stdout_digest, Some(stderr.digest.clone()));
        assert_eq!(after.stdout_digest, Some(stdout.digest.clone()));
        assert_eq!(after.stderr_digest, Some(stderr.digest.clone()));
        assert_eq!(after.output_files[0].digest, Some(output.digest.clone()));
        for digest in [
            &output.digest,
            &stdout.digest,
            &stderr.digest,
            &record.action,
        ] {
            assert!(
                seen.insert(digest.hash.clone()),
                "shared digest for record {id}"
            );
        }
    }
}

#[test]
fn action_lookup_requires_exact_replacement() {
    let record = Record::new(17);
    let latest = record.result(false);
    assert!(check_action("get", Ok(latest.clone()), &latest).is_ok());
    assert!(check_action("get", Ok(record.result(true)), &latest).is_err());
    let mut broken = latest.clone();
    broken.stderr_digest = None;
    assert!(check_action("get", Ok(broken), &latest).is_err());
}

// The earlier shell oracle inferred an action miss from a whole-record
// verification failure. A hit followed by a missing payload looks the same
// at that boundary. Give every RPC after GetActionResult a NotFound status.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn action_probes_require_the_exact_lookup_outcome_without_fetching_outputs() {
    use prost::Message as _;
    use tokio::net::TcpListener;
    use tonic::codegen::{Bytes, http};

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Reply {
        Final,
        Superseded,
        FailedTrailers,
        Missing,
        Unavailable,
    }

    async fn trial(mode: &str, reply: Reply) -> (Result<Value>, Vec<String>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut conn = h2::server::handshake(socket).await.unwrap();
            let mut calls = Vec::new();
            while let Some(request) = conn.accept().await {
                let (request, mut send) = request.unwrap();
                let method = request.uri().path().rsplit('/').next().unwrap();
                calls.push(method.to_string());
                assert!(calls.len() <= 2);
                let status = match (method, reply) {
                    ("GetActionResult", Reply::Unavailable) => "14",
                    ("GetActionResult", Reply::Missing) => "5",
                    ("GetActionResult", _) => "0",
                    _ => "5",
                };
                let headers = http::Response::builder().header("content-type", "application/grpc");
                if status == "0" {
                    let mut stream = send
                        .send_response(headers.body(()).unwrap(), false)
                        .unwrap();
                    let msg = Record::new(1)
                        .result(reply == Reply::Superseded)
                        .encode_to_vec();
                    let mut frame = vec![0];
                    frame.extend_from_slice(&(msg.len() as u32).to_be_bytes());
                    frame.extend_from_slice(&msg);
                    stream.send_data(Bytes::from(frame), false).unwrap();
                    let mut trailers = http::HeaderMap::new();
                    let final_status = if reply == Reply::FailedTrailers {
                        "14"
                    } else {
                        "0"
                    };
                    trailers.insert("grpc-status", http::HeaderValue::from_static(final_status));
                    stream.send_trailers(trailers).unwrap();
                } else {
                    send.send_response(
                        headers.header("grpc-status", status).body(()).unwrap(),
                        true,
                    )
                    .unwrap();
                }
            }
            calls
        });
        let options = Options::parse([mode, &port.to_string(), "1", "1"]).unwrap();
        let result = run(options).await;
        (result, peer.await.unwrap())
    }

    timeout(Duration::from_secs(8), async {
        let (whole, methods) = trial("verify", Reply::Final).await;
        assert_eq!(methods, ["GetActionResult", "FindMissingBlobs"]);
        assert!(
            whole
                .unwrap_err()
                .to_string()
                .contains("Some requested entity was not found")
        );
        for reply in [
            Reply::Final,
            Reply::Superseded,
            Reply::FailedTrailers,
            Reply::Missing,
            Reply::Unavailable,
        ] {
            for (mode, expected) in [
                ("action-hit", Reply::Final),
                ("action-miss", Reply::Missing),
            ] {
                let (report, methods) = trial(mode, reply).await;
                assert_eq!(methods, ["GetActionResult"]);
                if reply != expected {
                    assert!(report.is_err(), "{mode} accepted a conflicting response");
                    continue;
                }
                let report = report.unwrap();
                assert_eq!(report["mode"], mode);
                assert_eq!(
                    report["missing_records"],
                    u64::from(reply == Reply::Missing)
                );
                assert_eq!(report["verified_records"], u64::from(reply == Reply::Final));
                assert_eq!(report["verified_bytes"], 0);
            }
        }
    })
    .await
    .expect("action probe trial timed out");
}
