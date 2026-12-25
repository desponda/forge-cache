//! Independent expected placement for one weighted append to a single group.
//! This strict final-layout check is for after cutover, not dual assignment.
use super::{
    BATCH_ITEMS, BLOB_BYTES, Blob, CONNECT_TIMEOUT, Client, Deadline, Mode, Result, run_batch,
};
use serde_json::json;
use std::{io, time::Duration};
use tokio::time::timeout;
use tonic::transport::Endpoint;

#[allow(dead_code)]
#[path = "../prefill-load/oracle.rs"]
mod reference;

pub(super) struct Plan {
    group: usize,
    weight: u16,
    placement: reference::Placement,
}

impl Plan {
    pub(super) fn new(group: usize, weight: u16) -> io::Result<Self> {
        if group > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "appended layout has groups 0 and 1",
            ));
        }
        let placement = reference::Placement::initial(1)?.append(weight)?;
        Ok(Self {
            group,
            weight,
            placement,
        })
    }

    pub(super) fn group(&self) -> usize {
        self.group
    }

    pub(super) fn weight(&self) -> u16 {
        self.weight
    }

    pub(super) fn route(&self, digest: &[u8; 32]) -> usize {
        self.placement.route(digest)
    }

    pub(super) fn bucket_counts(&self) -> Vec<usize> {
        self.placement.bucket_counts()
    }
}

// The measured guest append starts with one group and adds one weight-one
// triple. After the append every digest assigned to group 1 is eligible for
// this witness, including new writes placed there after publication.
const INCOMING: usize = 1;
const WEIGHT: u16 = 1;
const WITNESS_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Clone, Copy)]
struct Cohort {
    name: &'static str,
    first: u64,
    count: u64,
    expected: u64,
}

const COHORTS: [Cohort; 3] = [
    Cohort {
        name: "seed",
        first: 0,
        count: 512,
        expected: 268,
    },
    Cohort {
        name: "during",
        first: 512,
        count: 64,
        expected: 36,
    },
    Cohort {
        name: "post",
        first: 576,
        count: 64,
        expected: 32,
    },
];

impl Cohort {
    fn incoming(self, plan: &Plan) -> impl Iterator<Item = Blob> {
        (self.first..self.first + self.count)
            .map(Blob::at)
            .filter(|blob| plan.route(&blob.digest_bytes) == INCOMING)
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Verified {
    items: u64,
    calls: u64,
}

async fn verify_cohort(
    cohort: Cohort,
    plan: &Plan,
    deadline: Deadline,
    mut read: impl AsyncFnMut(&mut [Blob]) -> Result<()>,
) -> Result<Verified> {
    let mut incoming = cohort.incoming(plan);
    let mut verified = Verified::default();
    loop {
        let mut batch: Vec<_> = incoming.by_ref().take(BATCH_ITEMS).collect();
        if batch.is_empty() {
            break;
        }
        if Deadline::now() >= deadline {
            return Err(format!("moved-key audit deadline expired in {}", cohort.name).into());
        }
        read(&mut batch).await.map_err(|error| {
            format!(
                "{} moved-key read failed at batch starting with index {}: {error}",
                cohort.name, batch[0].index
            )
        })?;
        verified.items += batch.len() as u64;
        verified.calls += 1;
    }
    if verified.items != cohort.expected {
        return Err(format!(
            "{} cohort expected {} incoming keys, verified {}",
            cohort.name, cohort.expected, verified.items
        )
        .into());
    }
    Ok(verified)
}

fn port(args: &[&str]) -> Result<u16> {
    let [port] = args else {
        return Err("usage: guest-load verify-moved PORT".into());
    };
    let port = port.parse()?;
    if port == 0 {
        return Err("verify-moved requires a nonzero loopback port".into());
    }
    Ok(port)
}

pub(super) async fn run_moved(args: &[&str]) -> Result<()> {
    let port = port(args)?;
    let deadline = Deadline::now() + WITNESS_TIMEOUT;
    let plan = Plan::new(INCOMING, WEIGHT)?;
    let endpoint =
        Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(CONNECT_TIMEOUT);
    let channel = timeout(CONNECT_TIMEOUT, endpoint.connect()).await??;
    let mut client = Client::new(channel)
        .max_decoding_message_size(4 << 20)
        .max_encoding_message_size(4 << 20);
    let mut cohorts = Vec::with_capacity(COHORTS.len());
    let mut items = 0;
    let mut calls = 0;
    for cohort in COHORTS {
        let verified = verify_cohort(cohort, &plan, deadline, async |batch| {
            run_batch(&mut client, Mode::Verify, batch, deadline, None)
                .await
                .map(|_| ())
        })
        .await?;
        items += verified.items;
        calls += verified.calls;
        cohorts.push(json!({
            "name": cohort.name,
            "first": cohort.first,
            "cohortCount": cohort.count,
            "verifiedCount": verified.items,
            "rpcCalls": verified.calls,
        }));
    }
    println!(
        "{}",
        json!({
            "workload": "guest-load-verify-moved-v1",
            "mode": "verify-moved",
            "port": port,
            "incomingGroup": INCOMING,
            "weight": WEIGHT,
            "bucketCounts": plan.bucket_counts(),
            "count": items,
            "blobBytes": BLOB_BYTES,
            "totalBytes": items * BLOB_BYTES as u64,
            "rpcCalls": calls,
            "cohorts": cohorts,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::{BatchReadBlobsResponse, batch_read_blobs_response::Response},
        check_read, rpc,
    };
    use tonic::Code;

    #[test]
    fn weighted_append_has_two_complete_groups_and_independent_counts() {
        for (weight, expected) in [(1, vec![32_768, 32_768]), (3, vec![16_384, 49_152])] {
            let plan = Plan::new(1, weight).unwrap();
            assert_eq!(plan.bucket_counts(), expected);
            let mut observed = [0; 2];
            for bucket in 0..=u16::MAX {
                let mut digest = [0; 32];
                digest[..2].copy_from_slice(&bucket.to_le_bytes());
                observed[plan.route(&digest)] += 1;
            }
            assert_eq!(observed.as_slice(), expected.as_slice());
        }
    }

    #[test]
    fn rejects_groups_outside_the_single_append_and_invalid_weights() {
        assert!(Plan::new(2, 1).is_err());
        assert!(Plan::new(0, 0).is_err());
        assert!(Plan::new(1, 257).is_err());
    }

    #[test]
    fn moved_port_accepts_only_one_nonzero_loopback_port() {
        assert_eq!(port(&["19000"]).unwrap(), 19000);
        for invalid in [
            &[][..],
            &["0"],
            &["65536"],
            &["127.0.0.1:19000"],
            &["19000", "1"],
        ] {
            assert!(port(invalid).is_err());
        }
    }

    #[tokio::test]
    async fn selected_keys_and_batch_counts_match_the_three_cohorts() {
        let plan = Plan::new(INCOMING, WEIGHT).unwrap();
        for (cohort, expected) in COHORTS.into_iter().zip([(268, 17), (36, 3), (32, 2)]) {
            let mut previous = None;
            let mut issued = 0;
            let result = verify_cohort(
                cohort,
                &plan,
                Deadline::now() + WITNESS_TIMEOUT,
                async |batch| {
                    assert!((1..=BATCH_ITEMS).contains(&batch.len()));
                    for blob in batch {
                        assert!((cohort.first..cohort.first + cohort.count).contains(&blob.index));
                        assert!(previous.is_none_or(|index| index < blob.index));
                        assert_eq!(plan.route(&blob.digest_bytes), INCOMING);
                        previous = Some(blob.index);
                        issued += 1;
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
            assert_eq!((result.items, result.calls), expected);
            assert_eq!(issued, expected.0);
        }
    }

    #[tokio::test]
    async fn missing_moved_key_fails_without_retrying_or_counting_later_batches() {
        let plan = Plan::new(INCOMING, WEIGHT).unwrap();
        let mut calls = 0;
        let error = verify_cohort(
            COHORTS[0],
            &plan,
            Deadline::now() + WITNESS_TIMEOUT,
            async |batch| {
                calls += 1;
                let mut responses: Vec<_> = batch
                    .iter()
                    .map(|blob| Response {
                        digest: Some(blob.digest.clone()),
                        data: blob.data.clone().into(),
                        ..Default::default()
                    })
                    .collect();
                if calls == 2 {
                    responses[0].data = Default::default();
                    responses[0].status = Some(rpc::Status {
                        code: Code::NotFound as i32,
                        message: "fixture key absent".into(),
                        ..Default::default()
                    });
                }
                check_read(batch, BatchReadBlobsResponse { responses }, None, None).map(|_| ())
            },
        )
        .await
        .unwrap_err();
        assert_eq!(calls, 2);
        assert!(error.to_string().contains("fixture key absent"));
    }
}
