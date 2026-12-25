//! Fixed mixed traffic against a fresh four-group router.
use super::{Result, api, workload};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    net::SocketAddrV4,
    time::{Duration, Instant},
};
use tonic::{Code, Request, Status};
use workload::Client;

const GROUPS: usize = 4;
const READERS: usize = 4;
const WRITERS: usize = 2;
const SEEDS_PER_GROUP: usize = 8;
const READ_ITEMS: usize = GROUPS * SEEDS_PER_GROUP;
const WRITE_ITEMS: usize = GROUPS;
const RPC: Duration = Duration::from_secs(4);
const PHASE: Duration = Duration::from_secs(15);
const NAME: &str = "forge-readwidth-mixed-v1";

struct Blob {
    digest: api::Digest,
    data: Vec<u8>,
}

struct Corpus {
    groups: [Vec<Blob>; GROUPS],
    bytes: usize,
    rounds: usize,
}

impl Corpus {
    fn build(quick: bool) -> Result<Self> {
        let bytes = if quick { 8 << 10 } else { 32 << 10 };
        let rounds = if quick { 8 } else { 64 };
        let count = SEEDS_PER_GROUP + WRITERS * rounds;
        let mut groups: [Vec<Blob>; GROUPS] = std::array::from_fn(|_| Vec::with_capacity(count));
        for nonce in 0..4096u64 {
            let mut data = vec![0; bytes];
            let (first, rest) = data.split_at_mut(8);
            first.copy_from_slice(&(nonce | (0x4d58 << 48)).to_le_bytes());
            let mut state = nonce ^ 0x5a88_ef40_fc33_1d2b;
            for word in rest.as_chunks_mut::<8>().0 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *word = state.to_le_bytes();
            }
            let hash = Sha256::digest(&data);
            let group = &mut groups[usize::from(hash[0]) % GROUPS];
            if group.len() < count {
                group.push(Blob {
                    digest: api::Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: bytes as i64,
                    },
                    data,
                });
            }
            if groups.iter().all(|group| group.len() == count) {
                return Ok(Self {
                    groups,
                    bytes,
                    rounds,
                });
            }
        }
        Err("could not balance mixed corpus across four groups".into())
    }

    fn read(&self, lane: usize, round: usize) -> [&Blob; READ_ITEMS] {
        std::array::from_fn(|position| {
            let index = (position * 5 + lane + round) % READ_ITEMS;
            &self.groups[index % GROUPS][index / GROUPS]
        })
    }

    fn write(&self, lane: usize, round: usize) -> [&Blob; WRITE_ITEMS] {
        let index = SEEDS_PER_GROUP + lane * self.rounds + round;
        std::array::from_fn(|position| &self.groups[(position + lane + round) % GROUPS][index])
    }

    fn fingerprint(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(NAME.as_bytes());
        for group in &self.groups {
            for blob in group {
                hash.update(blob.digest.hash.as_bytes());
            }
        }
        format!("{:x}", hash.finalize())
    }
}

#[derive(Default)]
struct Outcome {
    // The mask preserves individual acknowledgements in a partially refused batch.
    acknowledged: u32,
    refusals: Vec<String>,
    error: Option<String>,
}

impl Outcome {
    fn failed(&mut self, reason: String) {
        self.error.get_or_insert(reason);
    }

    fn reject(&mut self, layer: &str, code: Code, message: &str) {
        let message: String = message.chars().take(120).collect();
        let reason = format!("{layer} {code:?} {message}").trim_end().to_owned();
        if code == Code::ResourceExhausted {
            self.refusals.push(reason);
        } else {
            self.failed(reason);
        }
    }

    fn complete(&self) -> bool {
        self.refusals.is_empty() && self.error.is_none()
    }

    fn accepted(&self, index: usize) -> bool {
        self.acknowledged & (1 << index) != 0
    }

    fn require_complete(&self, stage: &str) -> Result<()> {
        if self.complete() {
            return Ok(());
        }
        let cause = self.error.as_ref().or_else(|| self.refusals.first());
        Err(format!(
            "{stage}: {}",
            cause.map_or("incomplete reply", String::as_str)
        )
        .into())
    }
}

fn verify_reads(expected: &[&Blob], reply: &[api::batch_read_blobs_response::Response]) -> Outcome {
    let mut outcome = Outcome::default();
    if expected.len() != reply.len() {
        outcome.failed("wrong read response count".into());
        return outcome;
    }
    for (index, (blob, item)) in expected.iter().zip(reply).enumerate() {
        if item.digest.as_ref() != Some(&blob.digest) || item.compressor != 0 {
            outcome.failed(format!(
                "read item {index}: wrong digest, order or compressor"
            ));
            continue;
        }
        let code = item
            .status
            .as_ref()
            .map_or(Code::Ok, |s| Code::from_i32(s.code));
        if code == Code::Ok && item.data.as_ref() == blob.data {
            outcome.acknowledged |= 1 << index;
        } else if code == Code::Ok || !item.data.is_empty() {
            outcome.failed(format!("read item {index}: unexpected bytes"));
        } else {
            outcome.reject(
                "item",
                code,
                item.status.as_ref().map_or("", |s| &s.message),
            );
        }
    }
    outcome
}

fn verify_writes(
    expected: &[&Blob],
    reply: &[api::batch_update_blobs_response::Response],
) -> Outcome {
    let mut outcome = Outcome::default();
    if expected.len() != reply.len() {
        outcome.failed("wrong write response count".into());
        return outcome;
    }
    for (index, (blob, item)) in expected.iter().zip(reply).enumerate() {
        if item.digest.as_ref() != Some(&blob.digest) {
            outcome.failed(format!(
                "write item {index}: wrong acknowledgement digest or order"
            ));
            continue;
        }
        let code = item
            .status
            .as_ref()
            .map_or(Code::Ok, |s| Code::from_i32(s.code));
        if code == Code::Ok {
            outcome.acknowledged |= 1 << index;
        } else {
            outcome.reject(
                "item",
                code,
                item.status.as_ref().map_or("", |s| &s.message),
            );
        }
    }
    outcome
}

fn request<T>(payload: T) -> Request<T> {
    let mut request = Request::new(payload);
    request.set_timeout(RPC);
    request
}

async fn rpc<T>(
    call: impl Future<Output = std::result::Result<T, Status>>,
    check: impl FnOnce(T) -> Outcome,
) -> Outcome {
    match tokio::time::timeout(RPC, call).await {
        Ok(Ok(reply)) => check(reply),
        result => {
            let mut outcome = Outcome::default();
            match result {
                Ok(Err(status)) => outcome.reject("rpc", status.code(), status.message()),
                _ => outcome.failed("rpc DeadlineExceeded mixed client deadline".into()),
            }
            outcome
        }
    }
}

async fn read(client: &mut Client, blobs: &[&Blob]) -> Outcome {
    let request = request(api::BatchReadBlobsRequest {
        digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        digest_function: 1,
        ..Default::default()
    });
    rpc(client.batch_read_blobs(request), |response| {
        verify_reads(blobs, &response.into_inner().responses)
    })
    .await
}

async fn write(client: &mut Client, blobs: &[&Blob]) -> Outcome {
    let request = request(api::BatchUpdateBlobsRequest {
        requests: blobs
            .iter()
            .map(|blob| api::batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.data.clone(),
                compressor: 0,
            })
            .collect(),
        digest_function: 1,
        ..Default::default()
    });
    rpc(client.batch_update_blobs(request), |response| {
        verify_writes(blobs, &response.into_inner().responses)
    })
    .await
}

struct Sample {
    lane: usize,
    round: usize,
    start: Duration,
    end: Duration,
    outcome: Outcome,
}

#[derive(Clone, Copy)]
enum Traffic {
    Read,
    Write,
}

async fn lane(
    mut client: Client,
    corpus: &Corpus,
    kind: Traffic,
    lane: usize,
    clock: Instant,
) -> Vec<Sample> {
    let mut samples = Vec::with_capacity(corpus.rounds);
    for round in 0..corpus.rounds {
        let start = clock.elapsed();
        let outcome = match kind {
            Traffic::Read => read(&mut client, &corpus.read(lane, round)).await,
            Traffic::Write => write(&mut client, &corpus.write(lane, round)).await,
        };
        samples.push(Sample {
            lane,
            round,
            start,
            end: clock.elapsed(),
            outcome,
        });
    }
    samples
}

fn latency<'a>(samples: impl Iterator<Item = &'a Sample>) -> Value {
    let mut times: Vec<_> = samples.map(|s| s.end - s.start).collect();
    times.sort_unstable();
    let millis = |p: usize| {
        (times.len() * p)
            .div_ceil(100)
            .checked_sub(1)
            .map(|i| times[i].as_secs_f64() * 1000.0)
    };
    json!({"samples": times.len(), "p50": millis(50), "p95": millis(95), "p99": millis(99)})
}

fn intersect(left: &Sample, right: &Sample) -> bool {
    left.start.max(right.start) < left.end.min(right.end)
}

fn overlap_count(samples: &[Sample], opposite: &[Sample]) -> usize {
    samples
        .iter()
        .filter(|s| opposite.iter().any(|other| intersect(s, other)))
        .count()
}

fn report(samples: &[Sample], overlaps: usize, corpus: &Corpus, seconds: f64) -> Value {
    let mut refusals = BTreeMap::new();
    let mut errors = BTreeMap::new();
    for sample in samples {
        for reason in &sample.outcome.refusals {
            *refusals.entry(reason).or_insert(0usize) += 1;
        }
        if let Some(reason) = &sample.outcome.error {
            *errors.entry(reason).or_insert(0usize) += 1;
        }
    }
    let verified_calls = samples.iter().filter(|s| s.outcome.complete()).count();
    let verified_items: usize = samples
        .iter()
        .map(|s| s.outcome.acknowledged.count_ones() as usize)
        .sum();
    json!({
        "attemptedCalls": samples.len(), "verifiedCalls": verified_calls,
        "refusedCalls": samples.iter().filter(|s| !s.outcome.refusals.is_empty()).count(),
        "refusalReasons": refusals, "errorReasons": errors,
        "callsOverlappingOtherTraffic": overlaps,
        "verifiedItems": verified_items,
        "verifiedCallsPerSecond": verified_calls as f64 / seconds,
        "verifiedItemsPerSecond": verified_items as f64 / seconds,
        "verifiedPayloadMiBPerSecond": (verified_items * corpus.bytes) as f64 / (1 << 20) as f64 / seconds,
        "attemptLatencyMs": latency(samples.iter()),
        "verifiedLatencyMs": latency(samples.iter().filter(|s| s.outcome.complete())),
    })
}

async fn readbacks(client: &mut Client, corpus: &Corpus, writes: &[Sample]) -> Result<usize> {
    let mut acknowledged = Vec::new();
    for sample in writes {
        let blobs = corpus.write(sample.lane, sample.round);
        acknowledged.extend(
            blobs
                .into_iter()
                .enumerate()
                .filter_map(|(index, blob)| sample.outcome.accepted(index).then_some(blob)),
        );
    }
    for batch in acknowledged.chunks(READ_ITEMS) {
        read(client, batch)
            .await
            .require_complete("post-write exact readback")?;
    }
    Ok(acknowledged.len())
}

async fn phase(router: SocketAddrV4, quick: bool) -> Result<Value> {
    let corpus = Corpus::build(quick)?;
    let mut setup = workload::connect(router).await?;
    write(&mut setup, &corpus.read(0, 0))
        .await
        .require_complete("read corpus seed")?;

    let mut clients = Vec::with_capacity(READERS + WRITERS);
    for index in 0..(READERS + WRITERS) {
        let mut client = workload::connect(router).await?;
        let blobs = corpus.read(index, 0);
        if index < READERS {
            read(&mut client, &blobs)
                .await
                .require_complete("reader warmup")?;
        } else {
            // Exercise BatchUpdateBlobs on both writer channels using seeded keys only.
            write(&mut client, &blobs[..WRITE_ITEMS])
                .await
                .require_complete("writer warmup")?;
        }
        clients.push(client);
    }
    let [r0, r1, r2, r3, w0, w1]: [Client; READERS + WRITERS] =
        clients.try_into().map_err(|_| "wrong mixed client count")?;
    let clock = Instant::now();
    let (r0, r1, r2, r3, w0, w1) = tokio::join!(
        lane(r0, &corpus, Traffic::Read, 0, clock),
        lane(r1, &corpus, Traffic::Read, 1, clock),
        lane(r2, &corpus, Traffic::Read, 2, clock),
        lane(r3, &corpus, Traffic::Read, 3, clock),
        lane(w0, &corpus, Traffic::Write, 0, clock),
        lane(w1, &corpus, Traffic::Write, 1, clock),
    );
    let seconds = clock.elapsed().as_secs_f64();
    let reads: Vec<_> = [r0, r1, r2, r3].into_iter().flatten().collect();
    let writes: Vec<_> = [w0, w1].into_iter().flatten().collect();
    let read_overlap = overlap_count(&reads, &writes);
    let write_overlap = overlap_count(&writes, &reads);
    let passed = read_overlap > 0
        && write_overlap > 0
        && [&reads, &writes].into_iter().all(|samples| {
            samples.iter().all(|s| s.outcome.error.is_none())
                && samples.iter().any(|s| s.outcome.complete())
        });
    let mut result = json!({
        "workload": NAME, "traceSha256": corpus.fingerprint(), "quick": quick,
        "groups": GROUPS, "readClients": READERS, "writeClients": WRITERS,
        "callsPerClient": corpus.rounds, "blobBytes": corpus.bytes,
        "readItemsPerCall": READ_ITEMS, "writeItemsPerCall": WRITE_ITEMS,
        "seconds": seconds,
        "reads": report(&reads, read_overlap, &corpus, seconds),
        "writes": report(&writes, write_overlap, &corpus, seconds),
    });
    match readbacks(&mut setup, &corpus, &writes).await {
        Ok(items) => {
            result["postWriteVerifiedItems"] = json!(items);
            result["passed"] = json!(passed);
        }
        Err(error) => {
            result["postWriteError"] = json!(error.to_string());
            result["passed"] = json!(false);
        }
    }
    Ok(result)
}

pub(super) async fn run(router: SocketAddrV4, quick: bool) -> Result<Value> {
    if !router.ip().is_loopback() || router.port() == 0 {
        return Err("mixed workload requires an active IPv4 loopback address".into());
    }
    tokio::time::timeout(PHASE, phase(router, quick))
        .await
        .map_err(|_| "mixed phase deadline exceeded")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn unique_writes_and_balanced_reads_fit_existing_owner_caps() {
        for quick in [true, false] {
            let corpus = Corpus::build(quick).unwrap();
            let seeds = corpus.read(0, 0);
            let mut keys: BTreeSet<_> = seeds.iter().map(|b| &b.digest.hash).collect();
            assert_eq!(keys.len(), READ_ITEMS);
            let count_groups = |batch: &[&Blob]| {
                let mut counts = [0; GROUPS];
                for b in batch {
                    let first = u8::from_str_radix(&b.digest.hash[..2], 16).unwrap();
                    counts[usize::from(first) % GROUPS] += 1;
                }
                counts
            };
            for lane in 0..READERS {
                for round in 0..corpus.rounds {
                    let read = corpus.read(lane, round);
                    assert_eq!(count_groups(&read), [SEEDS_PER_GROUP; GROUPS]);
                    assert_eq!(
                        read.iter().map(|b| &b.digest.hash).collect::<BTreeSet<_>>(),
                        keys
                    );
                }
            }
            for lane in 0..WRITERS {
                for round in 0..corpus.rounds {
                    let write = corpus.write(lane, round);
                    assert_eq!(count_groups(&write), [1; GROUPS]);
                    assert!(write.iter().all(|b| keys.insert(&b.digest.hash)));
                }
            }
            for group in &corpus.groups {
                assert!(group.len() <= 256);
                assert!(group.len() * corpus.bytes < 8 << 20);
                let parts: usize = group
                    .iter()
                    .map(|b| forge_storage::split(&b.data).count())
                    .sum();
                assert!(parts <= 1024);
            }
        }
    }

    #[test]
    fn mixed_item_refusal_cannot_hide_wrong_bytes_or_digest() {
        let corpus = Corpus::build(true).unwrap();
        let expected = corpus.write(0, 0);
        let refuse = crate::wire::google::rpc::Status {
            code: Code::ResourceExhausted as i32,
            message: "owner capacity".into(),
            ..Default::default()
        };
        let mut write: Vec<_> = expected
            .iter()
            .map(|blob| api::batch_update_blobs_response::Response {
                digest: Some(blob.digest.clone()),
                ..Default::default()
            })
            .collect();
        write[0].status = Some(refuse.clone());
        let outcome = verify_writes(&expected, &write);
        assert_eq!(outcome.refusals, ["item ResourceExhausted owner capacity"]);
        assert_eq!(outcome.acknowledged, 0b1110);
        write.swap(2, 3);
        let outcome = verify_writes(&expected, &write);
        assert!(outcome.error.is_some());
        assert_eq!(outcome.acknowledged, 0b0010);

        let mut read: Vec<_> = expected
            .iter()
            .map(|blob| api::batch_read_blobs_response::Response {
                digest: Some(blob.digest.clone()),
                data: blob.data.clone().into(),
                ..Default::default()
            })
            .collect();
        read[0].status = Some(refuse);
        read[0].data = Default::default();
        read[1].data = vec![0u8; corpus.bytes].into();
        let outcome = verify_reads(&expected, &read);
        assert_eq!(outcome.refusals.len(), 1);
        assert!(outcome.error.is_some());
        assert_eq!(outcome.acknowledged, 0b1100);
        assert!(verify_reads(&expected, &read[1..]).error.is_some());
    }

    #[test]
    fn overlap_uses_actual_call_intervals_and_latency_uses_nearest_rank() {
        let sample = |start, end| Sample {
            lane: 0,
            round: 0,
            start: Duration::from_millis(start),
            end: Duration::from_millis(end),
            outcome: Outcome::default(),
        };
        let reads = [sample(0, 3), sample(3, 7), sample(7, 8)];
        let writes = [sample(1, 3), sample(5, 6)];
        assert!(!intersect(&reads[1], &writes[0]));
        let corpus = Corpus::build(true).unwrap();
        let result = report(&reads, overlap_count(&reads, &writes), &corpus, 0.008);
        assert_eq!(result["callsOverlappingOtherTraffic"], 2);
        assert_eq!(result["attemptLatencyMs"]["p50"], 3.0);
        assert_eq!(result["attemptLatencyMs"]["p99"], 4.0);
    }
}
