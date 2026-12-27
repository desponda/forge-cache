//! One-item BatchUpdateBlobs calls and per-kind accounting for the mixed trial.
use super::{Attempt, Mode, Outcome, tails};
use crate::{
    wire::{
        build::bazel::remote::execution::v2 as api,
        google::bytestream::{WriteRequest, WriteResponse},
    },
    workload::Blob,
};
use api::{BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, Digest, batch_update_blobs_request};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tonic::{Code, Status, transport::Channel};

mod strict;

const WRITE: &str = "/google.bytestream.ByteStream/Write";
const UPDATE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Stream,
    Batch,
}

impl Kind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Stream => "bytestream",
            Self::Batch => "batch_update_blobs",
        }
    }
}

pub(super) enum Body {
    Stream(Vec<WriteRequest>),
    Batch(BatchUpdateBlobsRequest),
}

pub(super) fn input(blob: &Blob) -> BatchUpdateBlobsRequest {
    BatchUpdateBlobsRequest {
        digest_function: api::digest_function::Value::Sha256 as i32,
        requests: vec![batch_update_blobs_request::Request {
            digest: Some(Digest {
                hash: blob.hash.clone(),
                size_bytes: blob.size as i64,
            }),
            data: blob.bytes(),
            compressor: 0,
        }],
        ..Default::default()
    }
}

fn acknowledgement(expected: &Digest, reply: BatchUpdateBlobsResponse) -> Outcome {
    let [item] = reply.responses.as_slice() else {
        return Outcome::InvalidAcknowledgement;
    };
    if item.digest.as_ref() != Some(expected) {
        return Outcome::InvalidAcknowledgement;
    }
    let Some(status) = item.status.as_ref() else {
        return Outcome::Acknowledged;
    };
    let code = Code::from_i32(status.code);
    if code as i32 != status.code {
        return Outcome::InvalidAcknowledgement;
    }
    if code != Code::Ok {
        Outcome::Item(code)
    } else if status.message.is_empty() && status.details.is_empty() {
        Outcome::Acknowledged
    } else {
        Outcome::InvalidAcknowledgement
    }
}

pub(super) async fn upload(
    channel: &Channel,
    input: Body,
    expected_size: usize,
) -> Result<Outcome, Status> {
    let Ok(size) = i64::try_from(expected_size) else {
        return Ok(Outcome::InvalidAcknowledgement);
    };
    match input {
        Body::Batch(input) => {
            let [item] = input.requests.as_slice() else {
                return Ok(Outcome::InvalidAcknowledgement);
            };
            let Some(expected) = item
                .digest
                .clone()
                .filter(|digest| digest.size_bytes == size)
            else {
                return Ok(Outcome::InvalidAcknowledgement);
            };
            let reply = strict::exchange(channel, UPDATE, tokio_stream::once(input)).await?;
            Ok(reply.map_or(Outcome::InvalidAcknowledgement, |reply| {
                acknowledgement(&expected, reply)
            }))
        }
        Body::Stream(frames) => {
            let reply: Option<WriteResponse> =
                strict::exchange(channel, WRITE, tokio_stream::iter(frames)).await?;
            Ok(if reply.is_some_and(|reply| reply.committed_size == size) {
                Outcome::Acknowledged
            } else {
                Outcome::InvalidAcknowledgement
            })
        }
    }
}

pub(super) fn summarize(rows: &[Attempt]) -> Value {
    let mut report = serde_json::Map::new();
    for kind in [Kind::Stream, Kind::Batch] {
        let mut offered = 0;
        let mut attempts = Vec::new();
        let mut acknowledged = Vec::new();
        let mut rpc_errors = BTreeMap::<i32, usize>::new();
        let mut item_errors = BTreeMap::<i32, usize>::new();
        let mut invalid = 0;
        let mut timeouts = 0;
        for row in rows.iter().filter(|row| Mode::Mixed.kind(row.id) == kind) {
            offered += 1;
            if let Some(ns) = row.elapsed_ns {
                attempts.push(ns);
            }
            match row.outcome {
                Outcome::Acknowledged => acknowledged.push(row.elapsed_ns.expect("timed call")),
                Outcome::Rpc(code) => *rpc_errors.entry(code as i32).or_default() += 1,
                Outcome::Item(code) => *item_errors.entry(code as i32).or_default() += 1,
                Outcome::InvalidAcknowledgement => invalid += 1,
                Outcome::ClientTimeout => timeouts += 1,
                Outcome::Unattempted => {}
            }
        }
        report.insert(
            kind.name().into(),
            json!({
                "offered": offered, "attempted": attempts.len(), "acknowledged": acknowledged.len(),
                "unattempted": offered - attempts.len(), "rpc_errors_by_code": rpc_errors,
                "item_errors_by_code": item_errors, "invalid_acknowledgements": invalid,
                "client_timeouts": timeouts,
                "all_attempts": tails(attempts), "acknowledged_attempts": tails(acknowledged),
            }),
        );
    }
    Value::Object(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::google::rpc;
    use api::batch_update_blobs_response as batch;
    use sha2::{Digest as _, Sha256};

    #[test]
    fn mixed_lanes_alternate_without_skipping_or_reordering_their_objects() {
        for lanes in [1, 4, 8] {
            let mut previous = vec![None; lanes];
            for round in 0..4 {
                let mut used = vec![false; lanes];
                for id in round * lanes..(round + 1) * lanes {
                    let lane = Mode::Mixed.lane(id, lanes);
                    assert!(!std::mem::replace(&mut used[lane], true));
                    let kind = Mode::Mixed.kind(id);
                    assert_eq!(kind == Kind::Batch, id % 2 == 1);
                    if round > 0 {
                        assert!(previous[lane] != Some(kind));
                    }
                    previous[lane] = Some(kind);
                    assert_eq!(Mode::Fresh.lane(id, lanes), id % lanes);
                }
            }
        }
    }

    #[test]
    fn batch_payload_matches_fixture_and_requires_exact_reply() {
        let blob = Blob::variant(131_072, 1);
        let input = input(&blob);
        let [item] = input.requests.as_slice() else {
            panic!("expected one batch item");
        };
        let digest = item.digest.as_ref().unwrap();
        assert_eq!(digest.size_bytes as usize, item.data.len());
        assert_eq!(digest.hash, format!("{:x}", Sha256::digest(&item.data)));
        let item = batch::Response {
            digest: Some(digest.clone()),
            status: None,
        };
        let check = |responses| acknowledgement(digest, BatchUpdateBlobsResponse { responses });
        assert!(matches!(check(vec![item.clone()]), Outcome::Acknowledged));
        assert!(matches!(check(vec![]), Outcome::InvalidAcknowledgement));
        assert!(matches!(
            check(vec![item.clone(), item.clone()]),
            Outcome::InvalidAcknowledgement
        ));
        assert!(matches!(
            check(vec![batch::Response {
                digest: Some(Digest {
                    size_bytes: digest.size_bytes - 1,
                    ..digest.clone()
                }),
                ..item.clone()
            }]),
            Outcome::InvalidAcknowledgement
        ));
        for code in [Code::ResourceExhausted as i32, i32::MAX] {
            let result = check(vec![batch::Response {
                status: Some(rpc::Status {
                    code,
                    ..Default::default()
                }),
                ..item.clone()
            }]);
            if code == i32::MAX {
                assert!(matches!(result, Outcome::InvalidAcknowledgement));
            } else {
                assert!(matches!(result, Outcome::Item(Code::ResourceExhausted)));
            }
        }
    }

    #[test]
    fn mixed_accounting_distinguishes_refused_and_unattempted_calls_by_kind() {
        let rows = [
            Attempt {
                id: 0,
                elapsed_ns: Some(7),
                outcome: Outcome::Acknowledged,
            },
            Attempt {
                id: 1,
                elapsed_ns: Some(9),
                outcome: Outcome::Item(Code::ResourceExhausted),
            },
            Attempt {
                id: 2,
                elapsed_ns: Some(11),
                outcome: Outcome::Rpc(Code::Unavailable),
            },
            Attempt {
                id: 3,
                elapsed_ns: None,
                outcome: Outcome::Unattempted,
            },
        ];
        let report = summarize(&rows);
        assert_eq!(report["bytestream"]["attempted"], 2);
        assert_eq!(report["bytestream"]["acknowledged"], 1);
        assert_eq!(report["bytestream"]["rpc_errors_by_code"]["14"], 1);
        assert_eq!(report["bytestream"]["acknowledged_attempts"]["p99_ns"], 7);
        assert_eq!(report["batch_update_blobs"]["acknowledged"], 0);
        assert_eq!(report["batch_update_blobs"]["item_errors_by_code"]["8"], 1);
        assert_eq!(report["batch_update_blobs"]["unattempted"], 1);
        assert!(report["batch_update_blobs"]["acknowledged_attempts"]["p99_ns"].is_null());
    }
}
