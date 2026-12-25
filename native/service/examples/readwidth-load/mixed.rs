//! Fixed mixed traffic against a fresh four-group router.
use super::{Result, api, workload};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    net::SocketAddrV4,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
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
    key: [u8; 32],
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
                    key: hash.into(),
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

fn overlap_count(samples: &[Sample], opposite: &[Sample], successful_only: bool) -> usize {
    samples
        .iter()
        .filter(|s| {
            (!successful_only || s.outcome.complete())
                && opposite.iter().any(|other| {
                    (!successful_only || other.outcome.complete()) && intersect(s, other)
                })
        })
        .count()
}

fn traffic_passed(reads: &[Sample], writes: &[Sample]) -> bool {
    overlap_count(reads, writes, true) > 0
        && reads
            .iter()
            .chain(writes)
            .all(|s| s.outcome.error.is_none())
}

fn success_metrics(
    report: &mut Value,
    samples: &[Sample],
    corpus: &Corpus,
    seconds: f64,
    label: &str,
) {
    let calls = samples.iter().filter(|s| s.outcome.complete()).count();
    let items: usize = samples
        .iter()
        .map(|s| s.outcome.acknowledged.count_ones() as usize)
        .sum();
    report[format!("{label}Calls")] = json!(calls);
    report[format!("{label}Items")] = json!(items);
    report[format!("{label}CallsPerSecond")] = json!(calls as f64 / seconds);
    report[format!("{label}ItemsPerSecond")] = json!(items as f64 / seconds);
    report[format!("{label}PayloadMiBPerSecond")] =
        json!((items * corpus.bytes) as f64 / (1 << 20) as f64 / seconds);
    report[format!("{label}LatencyMs")] = latency(samples.iter().filter(|s| s.outcome.complete()));
}

fn report(samples: &[Sample], opposite: &[Sample]) -> Value {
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
    json!({
        "attemptedCalls": samples.len(),
        "refusedCalls": samples.iter().filter(|s| !s.outcome.refusals.is_empty()).count(),
        "refusalReasons": refusals, "errorReasons": errors,
        "callsOverlappingOtherTraffic": overlap_count(samples, opposite, false),
        "successfulCallsOverlappingOtherTraffic": overlap_count(samples, opposite, true),
        "attemptLatencyMs": latency(samples.iter()),
    })
}

fn write_report(
    writes: &[Sample],
    reads: &[Sample],
    corpus: &Corpus,
    seconds: f64,
    readback: Result<usize>,
) -> Value {
    let mut report = report(writes, reads);
    success_metrics(&mut report, writes, corpus, seconds, "acknowledged");
    match readback {
        Ok(items) => {
            report["postWriteVerifiedItems"] = json!(items);
            success_metrics(&mut report, writes, corpus, seconds, "verified");
        }
        Err(error) => report["postWriteError"] = json!(error.to_string()),
    }
    report
}

fn acknowledged<'a>(corpus: &'a Corpus, writes: &[Sample]) -> Vec<&'a Blob> {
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
    acknowledged
}

async fn readbacks(client: &mut Client, acknowledged: &[&Blob]) -> Result<usize> {
    for batch in acknowledged.chunks(READ_ITEMS) {
        read(client, batch)
            .await
            .require_complete("post-write exact readback")?;
    }
    Ok(acknowledged.len())
}

pub(super) struct MeasuredRun {
    pub(super) report: Value,
    pub(super) acknowledgements: Vec<[u8; 32]>,
    clock: Instant,
    reads: Vec<Sample>,
    writes: Vec<Sample>,
}

impl MeasuredRun {
    pub(super) fn startup_overlap(&self, launched: Instant, ready: Instant) -> Duration {
        let start = launched.saturating_duration_since(self.clock);
        let end = ready.saturating_duration_since(self.clock);
        self.reads
            .iter()
            .filter(|read| read.outcome.complete())
            .flat_map(|read| {
                self.writes
                    .iter()
                    .filter(|write| write.outcome.complete())
                    .map(move |write| {
                        end.min(read.end)
                            .min(write.end)
                            .saturating_sub(start.max(read.start).max(write.start))
                    })
            })
            .max()
            .unwrap_or_default()
    }
}

async fn phase(
    router: SocketAddrV4,
    quick: bool,
    measured: Option<oneshot::Sender<Instant>>,
) -> Result<MeasuredRun> {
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
    let traffic = async {
        tokio::join!(
            lane(r0, &corpus, Traffic::Read, 0, clock),
            lane(r1, &corpus, Traffic::Read, 1, clock),
            lane(r2, &corpus, Traffic::Read, 2, clock),
            lane(r3, &corpus, Traffic::Read, 3, clock),
            lane(w0, &corpus, Traffic::Write, 0, clock),
            lane(w1, &corpus, Traffic::Write, 1, clock),
        )
    };
    let ((r0, r1, r2, r3, w0, w1), start_signal) = tokio::join!(
        biased;
        traffic,
        async {
            // Run after the measured lanes have each been polled once. Setup
            // and readbacks cannot send the owner restart rendezvous.
            measured.map_or(Ok(()), |sender| sender.send(clock))
        },
    );
    start_signal.map_err(|_| "mixed restart observer cancelled")?;
    let seconds = clock.elapsed().as_secs_f64();
    let reads: Vec<_> = [r0, r1, r2, r3].into_iter().flatten().collect();
    let writes: Vec<_> = [w0, w1].into_iter().flatten().collect();
    let mut read_stats = report(&reads, &writes);
    success_metrics(&mut read_stats, &reads, &corpus, seconds, "verified");
    let acknowledged = acknowledged(&corpus, &writes);
    let readback = readbacks(&mut setup, &acknowledged).await;
    let passed = readback.is_ok() && traffic_passed(&reads, &writes);
    let write_stats = write_report(&writes, &reads, &corpus, seconds, readback);
    let report = json!({
        "workload": NAME, "traceSha256": corpus.fingerprint(), "quick": quick,
        "groups": GROUPS, "readClients": READERS, "writeClients": WRITERS,
        "callsPerClient": corpus.rounds, "blobBytes": corpus.bytes,
        "readItemsPerCall": READ_ITEMS, "writeItemsPerCall": WRITE_ITEMS,
        "seconds": seconds, "reads": read_stats, "writes": write_stats,
        "postWriteVerifiedItems": write_stats["postWriteVerifiedItems"],
        "postWriteError": write_stats["postWriteError"],
        "passed": passed,
    });
    let acknowledgements = acknowledged.iter().map(|blob| blob.key).collect();
    Ok(MeasuredRun {
        report,
        acknowledgements,
        clock,
        reads,
        writes,
    })
}

pub(super) async fn run(router: SocketAddrV4, quick: bool) -> Result<Value> {
    Ok(run_measured(router, quick, None).await?.report)
}

pub(super) async fn run_for_restart(
    router: SocketAddrV4,
    quick: bool,
    measured: oneshot::Sender<Instant>,
) -> Result<MeasuredRun> {
    run_measured(router, quick, Some(measured)).await
}

async fn run_measured(
    router: SocketAddrV4,
    quick: bool,
    measured: Option<oneshot::Sender<Instant>>,
) -> Result<MeasuredRun> {
    if !router.ip().is_loopback() || router.port() == 0 {
        return Err("mixed workload requires an active IPv4 loopback address".into());
    }
    tokio::time::timeout(PHASE, phase(router, quick, measured))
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
        let result = report(&reads, &writes);
        assert_eq!(result["callsOverlappingOtherTraffic"], 2);
        assert_eq!(result["attemptLatencyMs"]["p50"], 3.0);
        assert_eq!(result["attemptLatencyMs"]["p99"], 4.0);
    }
    #[test]
    fn overlapping_refusals_do_not_satisfy_the_mixed_gate() {
        let sample = |start, end, refused| Sample {
            lane: 0,
            round: 0,
            start: Duration::from_millis(start),
            end: Duration::from_millis(end),
            outcome: Outcome {
                acknowledged: if refused { 0 } else { 0b1111 },
                refusals: if refused {
                    vec!["rpc ResourceExhausted".into()]
                } else {
                    vec![]
                },
                error: None,
            },
        };
        let reads = [sample(0, 3, true), sample(3, 6, false)];
        let mut writes = [sample(0, 3, false), sample(3, 6, true)];
        assert_eq!(overlap_count(&reads, &writes, false), 2);
        assert_eq!(overlap_count(&reads, &writes, true), 0);
        assert!(!traffic_passed(&reads, &writes));

        writes[1] = sample(4, 5, false);
        assert_eq!(overlap_count(&reads, &writes, true), 1);
        assert!(traffic_passed(&reads, &writes));
    }

    #[test]
    fn restart_requires_a_three_way_intersection_of_successful_measured_intervals() {
        let start = Instant::now();
        let clock = start + Duration::from_millis(20);
        let at = |offset| start + Duration::from_millis(offset);
        let sample = |begin, end, refused| Sample {
            lane: 0,
            round: 0,
            start: Duration::from_millis(begin),
            end: Duration::from_millis(end),
            outcome: Outcome {
                refusals: if refused {
                    vec!["rpc ResourceExhausted".into()]
                } else {
                    vec![]
                },
                ..Default::default()
            },
        };
        let mut run = MeasuredRun {
            report: Value::Null,
            acknowledgements: vec![],
            clock,
            reads: vec![sample(0, 10, false)],
            writes: vec![sample(3, 7, false)],
        };
        // An owner can start and return during warmup with the invocation
        // already active. Warmup is outside the measured clock.
        assert_eq!(run.startup_overlap(at(2), at(19)), Duration::ZERO);
        assert_eq!(
            run.startup_overlap(at(23), at(25)),
            Duration::from_millis(2)
        );
        assert_eq!(run.startup_overlap(at(27), at(29)), Duration::ZERO);
        assert_eq!(run.startup_overlap(at(30), at(34)), Duration::ZERO);

        // Each RPC intersects startup independently. They never overlap one
        // another, even though another refused read would span both.
        run.reads = vec![sample(1, 4, false), sample(2, 9, true)];
        run.writes = vec![sample(4, 8, false)];
        assert_eq!(run.startup_overlap(at(22), at(28)), Duration::ZERO);
    }

    #[test]
    fn failed_readback_preserves_acknowledgements_without_verified_write_metrics() {
        let corpus = Corpus::build(true).unwrap();
        let writes = [
            Sample {
                lane: 0,
                round: 0,
                start: Duration::ZERO,
                end: Duration::from_millis(1),
                outcome: Outcome {
                    acknowledged: 0b1111,
                    ..Default::default()
                },
            },
            Sample {
                lane: 1,
                round: 0,
                start: Duration::ZERO,
                end: Duration::from_millis(2),
                outcome: Outcome {
                    acknowledged: 0b0111,
                    refusals: vec!["item ResourceExhausted".into()],
                    error: None,
                },
            },
        ];
        let failed = write_report(&writes, &[], &corpus, 2.0, Err("wrong payload".into()));
        assert_eq!(failed["acknowledgedCalls"], 1);
        assert_eq!(failed["acknowledgedItems"], 7);
        assert_eq!(failed["acknowledgedItemsPerSecond"], 3.5);
        assert_eq!(failed["postWriteError"], "wrong payload");
        assert!(
            failed
                .as_object()
                .unwrap()
                .keys()
                .all(|key| !key.starts_with("verified"))
        );

        let passed = write_report(&writes, &[], &corpus, 2.0, Ok(7));
        assert_eq!(passed["postWriteVerifiedItems"], 7);
        assert_eq!(passed["verifiedCalls"], 1);
        assert_eq!(passed["verifiedItemsPerSecond"], 3.5);

        let keys: Vec<_> = acknowledged(&corpus, &writes)
            .into_iter()
            .map(|blob| blob.key)
            .collect();
        let expected: Vec<_> = corpus
            .write(0, 0)
            .into_iter()
            .chain(corpus.write(1, 0).into_iter().take(3))
            .map(|blob| blob.key)
            .collect();
        assert_eq!(keys, expected);
    }
}
