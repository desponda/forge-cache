use super::{
    Result,
    api::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    fixture::{Blob, Fixture},
};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::BTreeMap,
    time::{Duration, Instant},
};
use tokio::time::{sleep_until, timeout};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};

pub const LANES: usize = 4;
pub const WINDOW_MS: u64 = 2_000;
const MAX_ATTEMPTS: usize = 32_768;
const BATCH: usize = 8;
const SHA256: i32 = 1;
const NOT_FOUND: i32 = 5;
const CHECK: Duration = Duration::from_secs(10);
const READ: Duration = Duration::from_secs(1);
pub(super) type Client = ContentAddressableStorageClient<Channel>;

pub fn client(port: u16) -> Client {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    Client::new(endpoint.connect_timeout(CHECK).connect_lazy()).max_decoding_message_size(1 << 20)
}

pub async fn upload(client: &mut Client, items: &[&Blob]) -> Result<()> {
    for batch in items.chunks(BATCH) {
        let mut request = Request::new(BatchUpdateBlobsRequest {
            digest_function: SHA256,
            requests: batch
                .iter()
                .map(|blob| batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.bytes.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        request.set_timeout(CHECK);
        let response = timeout(CHECK, client.batch_update_blobs(request))
            .await??
            .into_inner();
        if response.responses.len() != batch.len()
            || response.responses.iter().zip(batch).any(|(row, blob)| {
                row.digest.as_ref() != Some(&blob.digest)
                    || row.status.as_ref().is_some_and(|status| status.code != 0)
            })
        {
            return Err("seed or late upload lacked exact ordered acknowledgments".into());
        }
    }
    Ok(())
}

async fn read(
    client: &mut Client,
    batch: &[&Blob],
    limit: Duration,
) -> Result<std::result::Result<Vec<i32>, Status>> {
    let mut request = Request::new(BatchReadBlobsRequest {
        digest_function: SHA256,
        digests: batch.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    request.set_timeout(limit);
    let response = match timeout(limit, client.batch_read_blobs(request)).await {
        Ok(Ok(response)) => response.into_inner(),
        Ok(Err(status)) => return Ok(Err(status)),
        Err(_) => {
            return Ok(Err(Status::deadline_exceeded(
                "prefill replay read deadline",
            )));
        }
    };
    if response.responses.len() != batch.len() {
        return Err("read response count differs from the request".into());
    }
    let mut codes = Vec::with_capacity(batch.len());
    for (row, blob) in response.responses.iter().zip(batch) {
        let code = row.status.as_ref().map_or(0, |status| status.code);
        if row.digest.as_ref() != Some(&blob.digest)
            || row.compressor != 0
            || (if code == 0 {
                row.data.as_ref() != blob.bytes.as_slice()
            } else {
                !row.data.is_empty()
            })
        {
            return Err(
                format!("unexpected read payload or digest for {}", blob.digest.hash).into(),
            );
        }
        codes.push(code);
    }
    Ok(Ok(codes))
}

pub async fn audit(
    client: &mut Client,
    items: &[&Blob],
    present: impl Fn(&Blob) -> bool,
) -> Result<()> {
    for batch in items.chunks(BATCH) {
        let codes = read(client, batch, CHECK).await??;
        for (code, blob) in codes.into_iter().zip(batch) {
            if code != if present(blob) { 0 } else { NOT_FOUND } {
                return Err(
                    format!("unexpected audit status {code} for {}", blob.digest.hash).into(),
                );
            }
        }
    }
    Ok(())
}

#[derive(Default)]
struct Lane {
    attempts: usize,
    ns: Vec<u64>,
    errors: BTreeMap<String, usize>,
    late_successes: usize,
    late_errors: usize,
}

async fn lane(
    mut client: Client,
    keys: &[Blob],
    offset: usize,
    ended: &Cell<Option<Instant>>,
) -> Result<Lane> {
    let mut lane = Lane::default();
    while ended.get().is_none() {
        if lane.attempts == MAX_ATTEMPTS {
            return Err("foreground attempt cap reached".into());
        }
        let blob = &keys[(lane.attempts + offset) % keys.len()];
        lane.attempts += 1;
        let start = Instant::now();
        let failure = match read(&mut client, &[blob], READ).await? {
            Ok(code) if code[0] == 0 => None,
            Ok(code) => Some(format!("item_{}", code[0])),
            Err(status) => Some(format!("rpc_{}", status.code() as i32)),
        };
        let finish = Instant::now();
        if ended.get().is_some_and(|boundary| finish >= boundary) {
            if failure.is_some() {
                lane.late_errors += 1;
            } else {
                lane.late_successes += 1;
            }
        } else if let Some(code) = failure {
            *lane.errors.entry(code).or_default() += 1;
        } else {
            lane.ns.push((finish - start).as_nanos() as u64);
        }
    }
    Ok(lane)
}

pub async fn foreground(
    fixture: &Fixture,
    client: &Client,
    mut evidence: impl FnMut() -> Result<Option<u64>>,
) -> Result<Value> {
    let before = evidence()?;
    let start = Instant::now();
    let ended = Cell::new(None);
    let edge = async {
        sleep_until((start + Duration::from_millis(WINDOW_MS)).into()).await;
        ended.set(Some(Instant::now()));
        evidence()
    };
    let [a, b] = &fixture.groups;
    let (after, l0, l1, l2, l3) = tokio::try_join!(biased;
        edge,
        lane(client.clone(), a, 0, &ended),
        lane(client.clone(), b, 0, &ended),
        lane(client.clone(), a, 127, &ended),
        lane(client.clone(), b, 127, &ended),
    )?;
    let elapsed = (ended.get().expect("timer completed") - start).as_nanos() as u64;
    let mut errors = BTreeMap::new();
    let mut samples = Vec::new();
    let mut late_errors = 0;
    let mut by_lane = Vec::with_capacity(LANES);
    for lane in [l0, l1, l2, l3] {
        let error_count = lane.errors.values().sum::<usize>();
        if lane.attempts != lane.ns.len() + error_count + lane.late_successes + lane.late_errors {
            return Err("foreground attempt accounting disagrees".into());
        }
        by_lane.push(
            json!({"attempts": lane.attempts, "successes": lane.ns.len(),
            "lateSuccesses": lane.late_successes, "lateErrors": lane.late_errors}),
        );
        late_errors += lane.late_errors;
        samples.extend(lane.ns);
        for (code, count) in lane.errors {
            *errors.entry(code).or_insert(0) += count;
        }
    }
    samples.sort_unstable();
    let percentile = |rank: usize| {
        (!samples.is_empty()).then(|| samples[(samples.len() * rank).div_ceil(100) - 1])
    };
    Ok(json!({
        "elapsedNs": elapsed, "successes": samples.len(), "errors": errors.values().sum::<usize>(),
        "errorsByCode": errors, "successesPerSecond": samples.len() as f64 * 1e9 / elapsed as f64,
        "latency": {"p50_ns": percentile(50), "p95_ns": percentile(95), "p99_ns": percentile(99)},
        "lateErrors": late_errors, "insufficientLatencySamples": samples.len() < 100, "byLane": by_lane,
        "segmentLengthAtStart": before, "segmentLengthAtEnd": after
    }))
}
