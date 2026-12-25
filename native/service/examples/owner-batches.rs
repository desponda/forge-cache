//! Fixed-volume REAPI owner write replay. Run each cell on its own disposable
//! loopback store with enough capacity to retain every acknowledged digest.
//! See --help for the workload and timing boundaries.
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

use api::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, Digest,
    FindMissingBlobsRequest, batch_update_blobs_request, compressor, digest_function,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    env,
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{Code, Request, transport::Endpoint};
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Client = api::content_addressable_storage_client::ContentAddressableStorageClient<
    tonic::transport::Channel,
>;

const USAGE: &str = "owner-batches PORT duplicate|fresh|repeat ITEMS_PER_CALL LANES TOTAL_ITEMS\n\
    ITEMS_PER_CALL is 1 or 8 (repeat requires 8). LANES is 1 or 4. TOTAL_ITEMS is a multiple of 32 in 32..=4096.\n\
    Every item sends 128 KiB. duplicate cycles eight seeded digests; fresh uses one new digest per item; repeat uses one new digest repeated eight times per request.\n\
    Start each cell on a fresh disposable store. Summed write windows of up to 128 items exclude request preparation, connections, preflight, warmup and exact postflight reads.";
const BYTES: usize = 128 * 1024;
const GRANULARITY: usize = 32;
const WINDOW: usize = 128;
const HOT: usize = 8;
const FIRST: u64 = 0x6261_7463_6865_7300;
const LIMIT: Duration = Duration::from_secs(5);
const RUN_LIMIT: Duration = Duration::from_secs(300);
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const IDENTITY: i32 = compressor::Value::Identity as i32;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Duplicate,
    Fresh,
    Repeat,
}

struct Plan {
    port: u16,
    mode: Mode,
    items: usize,
    lanes: usize,
    total: usize,
}

impl Plan {
    fn parse(args: &[&str]) -> Result<Self> {
        let [port, mode, items, lanes, total] = args else {
            return Err(USAGE.into());
        };
        let plan = Self {
            port: port.parse()?,
            mode: match *mode {
                "duplicate" => Mode::Duplicate,
                "fresh" => Mode::Fresh,
                "repeat" => Mode::Repeat,
                _ => return Err(USAGE.into()),
            },
            items: items.parse()?,
            lanes: lanes.parse()?,
            total: total.parse()?,
        };
        if plan.port == 0
            || !matches!(plan.items, 1 | 8)
            || !matches!(plan.lanes, 1 | 4)
            || !(GRANULARITY..=4096).contains(&plan.total)
            || !plan.total.is_multiple_of(GRANULARITY)
            || (plan.mode == Mode::Repeat && plan.items != 8)
        {
            return Err(USAGE.into());
        }
        Ok(plan)
    }

    fn fixture(&self, position: usize) -> usize {
        match self.mode {
            Mode::Duplicate => position % HOT,
            Mode::Fresh => position,
            Mode::Repeat => position / self.items,
        }
    }

    fn name(&self) -> &'static str {
        match self.mode {
            Mode::Duplicate => "duplicate",
            Mode::Fresh => "fresh",
            Mode::Repeat => "repeat",
        }
    }
}

fn mix(mut word: u64) -> u64 {
    word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    word ^ (word >> 31)
}

fn payload(fixture: usize) -> Vec<u8> {
    let id = FIRST + fixture as u64;
    let mut data = vec![0; BYTES];
    let (words, _) = data.as_chunks_mut::<8>();
    words[0] = id.to_le_bytes();
    let mut state = mix(id);
    for word in &mut words[1..] {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        *word = mix(state).to_le_bytes();
    }
    data
}

fn digest(fixture: usize) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(payload(fixture))),
        size_bytes: BYTES as i64,
    }
}

fn bounded<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(LIMIT);
    request
}

async fn connect(endpoint: &Endpoint) -> Result<Client> {
    let channel = timeout(LIMIT, endpoint.connect()).await??;
    Ok(Client::new(channel).max_decoding_message_size(BYTES + (16 << 10)))
}

struct Batch {
    first: usize,
    message: BatchUpdateBlobsRequest,
}

fn batch(first: usize, fixtures: impl Iterator<Item = usize>, digests: &[Digest]) -> Batch {
    let requests = fixtures
        .map(|id| batch_update_blobs_request::Request {
            digest: Some(digests[id].clone()),
            data: payload(id),
            compressor: IDENTITY,
        })
        .collect();
    Batch {
        first,
        message: BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests,
            digest_function: SHA256,
        },
    }
}

// REAPI replies can be reordered. Match multiplicity and full digests, even
// when every position names the same blob. A malformed reply proves no item.
fn statuses(expected: &[Digest], reply: BatchUpdateBlobsResponse) -> Option<Vec<i32>> {
    if reply.responses.len() != expected.len() {
        return None;
    }
    let mut codes = vec![None; expected.len()];
    for item in reply.responses {
        let key = item.digest.as_ref()?;
        let position = expected
            .iter()
            .zip(&codes)
            .position(|(digest, code)| digest == key && code.is_none())?;
        let code = item.status.as_ref().map_or(0, |status| status.code);
        if !(0..=16).contains(&code) {
            return None;
        }
        codes[position] = Some(code);
    }
    codes.into_iter().collect()
}

enum Outcome {
    Items(Vec<i32>),
    Rpc(i32),
    Malformed,
}

struct Call {
    first: usize,
    elapsed: Duration,
    outcome: Outcome,
}

async fn write(client: &mut Client, batch: Batch) -> Call {
    let expected: Vec<_> = batch
        .message
        .requests
        .iter()
        .map(|item| item.digest.clone().expect("generated request digest"))
        .collect();
    let start = Instant::now();
    let response = timeout(LIMIT, client.batch_update_blobs(bounded(batch.message))).await;
    let elapsed = start.elapsed();
    let outcome = match response {
        Ok(Ok(response)) => {
            statuses(&expected, response.into_inner()).map_or(Outcome::Malformed, Outcome::Items)
        }
        Ok(Err(status)) => Outcome::Rpc(status.code() as i32),
        Err(_) => Outcome::Rpc(Code::DeadlineExceeded as i32),
    };
    Call {
        first: batch.first,
        elapsed,
        outcome,
    }
}

async fn missing(client: &mut Client, digests: &[Digest], expect_missing: bool) -> Result<()> {
    for page in digests.chunks(GRANULARITY) {
        let reply = timeout(
            LIMIT,
            client.find_missing_blobs(bounded(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: page.to_vec(),
                digest_function: SHA256,
            })),
        )
        .await??
        .into_inner();
        let mut actual = reply.missing_blob_digests;
        let mut expected = if expect_missing {
            page.to_vec()
        } else {
            Vec::new()
        };
        actual.sort_unstable_by(|a, b| a.hash.cmp(&b.hash));
        expected.sort_unstable_by(|a, b| a.hash.cmp(&b.hash));
        if actual != expected {
            return Err(
                "preflight presence mismatch; fresh store and exact missing digests required"
                    .into(),
            );
        }
    }
    Ok(())
}

async fn verify(client: &mut Client, fixture: usize, digest: &Digest) -> Result<bool> {
    let reply = timeout(
        LIMIT,
        client.batch_read_blobs(bounded(BatchReadBlobsRequest {
            instance_name: String::new(),
            digests: vec![digest.clone()],
            acceptable_compressors: vec![IDENTITY],
            digest_function: SHA256,
        })),
    )
    .await??
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        return Ok(false);
    };
    Ok(item.digest.as_ref() == Some(digest)
        && item.compressor == IDENTITY
        && item.status.as_ref().is_none_or(|status| status.code == 0)
        && item.data == payload(fixture))
}

async fn window(
    plan: &Plan,
    clients: &[Client],
    digests: &[Digest],
    offset: usize,
) -> Result<(Duration, Vec<Call>)> {
    let mut queues: Vec<_> = clients
        .iter()
        .cloned()
        .map(|client| (client, Vec::new()))
        .collect();
    let end = (offset + WINDOW).min(plan.total);
    for (index, first) in (offset..end).step_by(plan.items).enumerate() {
        let fixtures = (first..first + plan.items).map(|position| plan.fixture(position));
        queues[index % plan.lanes]
            .1
            .push(batch(first, fixtures, digests));
    }
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    for (mut client, batches) in queues {
        tasks.spawn(async move {
            let mut calls = Vec::with_capacity(batches.len());
            for batch in batches {
                calls.push(write(&mut client, batch).await);
            }
            calls
        });
    }
    let mut calls = Vec::with_capacity((end - offset) / plan.items);
    while let Some(result) = tasks.join_next().await {
        calls.extend(result?);
    }
    Ok((start.elapsed(), calls))
}

#[derive(Default)]
struct Totals {
    elapsed: Duration,
    timings: Vec<u64>,
    success_timings: Vec<u64>,
    item_codes: BTreeMap<i32, usize>,
    rpc_errors: BTreeMap<i32, usize>,
    malformed_calls: usize,
}

impl Totals {
    fn record(&mut self, call: Call, plan: &Plan, accepted: &mut [bool]) {
        let ns = call.elapsed.as_nanos() as u64;
        self.timings.push(ns);
        match call.outcome {
            Outcome::Items(codes) => {
                if codes.iter().all(|&code| code == 0) {
                    self.success_timings.push(ns);
                }
                for (slot, code) in codes.into_iter().enumerate() {
                    *self.item_codes.entry(code).or_default() += 1;
                    if code == 0 {
                        accepted[plan.fixture(call.first + slot)] = true;
                    }
                }
            }
            Outcome::Rpc(code) => *self.rpc_errors.entry(code).or_default() += 1,
            Outcome::Malformed => self.malformed_calls += 1,
        }
    }
}

fn p99(samples: &mut [u64]) -> Option<u64> {
    samples.sort_unstable();
    samples
        .get((samples.len() * 99).div_ceil(100).saturating_sub(1))
        .copied()
}

async fn run(plan: Plan) -> Result<()> {
    let distinct = plan.fixture(plan.total - 1) + 1;
    let digests: Vec<_> = (0..distinct).map(digest).collect();
    let mut fingerprint = Sha256::new();
    for key in &digests {
        fingerprint.update(key.hash.as_bytes());
    }
    let endpoint =
        Endpoint::from_shared(format!("http://127.0.0.1:{}", plan.port))?.connect_timeout(LIMIT);
    let mut audit = connect(&endpoint).await?;
    missing(&mut audit, &digests, true).await?;
    if plan.mode == Mode::Duplicate {
        let seed = write(&mut audit, batch(0, 0..HOT, &digests)).await;
        if !matches!(seed.outcome, Outcome::Items(codes) if codes == [0; HOT]) {
            return Err("preflight failed to seed every hot digest".into());
        }
    }

    let mut clients = Vec::with_capacity(plan.lanes);
    for _ in 0..plan.lanes {
        let mut client = connect(&endpoint).await?;
        // Establish each HTTP/2 connection with a real RPC. Fresh cells use a
        // sentinel outside the planned corpus rather than probe the first key.
        if plan.mode == Mode::Duplicate {
            missing(&mut client, &digests, false).await?;
        } else {
            missing(&mut client, &[digest(distinct)], true).await?;
        }
        clients.push(client);
    }

    let mut totals = Totals::default();
    let mut accepted = vec![false; distinct];
    for offset in (0..plan.total).step_by(WINDOW) {
        let (elapsed, calls) = window(&plan, &clients, &digests, offset).await?;
        totals.elapsed += elapsed;
        for call in calls {
            totals.record(call, &plan, &mut accepted);
        }
    }
    drop(clients);
    let mut verified = 0;
    let mut audit_rpc_errors = 0;
    let mut audit_integrity_errors = 0;
    for (id, (&ack, key)) in accepted.iter().zip(&digests).enumerate() {
        if ack {
            match verify(&mut audit, id, key).await {
                Ok(true) => verified += 1,
                Ok(false) => audit_integrity_errors += 1,
                Err(_) => audit_rpc_errors += 1,
            }
        }
    }
    let acknowledged: usize = accepted.into_iter().filter(|ack| *ack).count();
    let accepted_items = totals.item_codes.get(&0).copied().unwrap_or_default();
    let calls = totals.timings.len();
    let seconds = totals.elapsed.as_secs_f64();
    let passed = calls == plan.total / plan.items
        && accepted_items == plan.total
        && acknowledged == distinct
        && verified == distinct;
    println!(
        "{}",
        json!({
            "workload": "owner-batches-v1", "port": plan.port, "mode": plan.name(),
            "items_per_call": plan.items, "lanes": plan.lanes, "object_bytes": BYTES,
            "window_items": WINDOW, "total_items": plan.total,
            "fixture_first": FIRST, "corpus_sha256": format!("{:x}", fingerprint.finalize()),
            "distinct_planned": distinct, "distinct_acknowledged": acknowledged,
            "distinct_verified": verified, "verified_bytes": verified * BYTES,
            "audit_rpc_errors": audit_rpc_errors, "audit_integrity_errors": audit_integrity_errors,
            "calls": calls, "submitted_logical_bytes": plan.total * BYTES,
            "successful_calls": totals.success_timings.len(),
            "accepted_items": accepted_items, "accepted_logical_bytes": accepted_items * BYTES,
            "unknown_items": plan.total - totals.item_codes.values().sum::<usize>(),
            "item_status_counts": totals.item_codes, "rpc_errors_by_code": totals.rpc_errors,
            "malformed_calls": totals.malformed_calls, "timed_window_ns": totals.elapsed.as_nanos() as u64,
            "accepted_bytes_per_second": (accepted_items * BYTES) as f64 / seconds,
            "rpc_p99_ns": p99(&mut totals.timings),
            "successful_rpc_p99_ns": p99(&mut totals.success_timings), "passed": passed,
        })
    );
    if !passed {
        return Err("write or audit evidence did not match the workload".into());
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    if args == ["--help"] {
        println!("{USAGE}");
        return std::process::ExitCode::SUCCESS;
    }
    let result = match Plan::parse(&args) {
        Ok(plan) => match timeout(RUN_LIMIT, run(plan)).await {
            Ok(result) => result,
            Err(_) => Err("300 second run deadline exceeded".into()),
        },
        Err(error) => Err(error),
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("owner-batches: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use api::batch_update_blobs_response::Response;
    use wire::google::rpc::Status;

    #[test]
    fn same_volume_and_independent_digest_shapes() {
        for lanes in ["1", "4"] {
            for (mode, size, unique) in [
                ("duplicate", "1", 8),
                ("duplicate", "8", 8),
                ("fresh", "1", 32),
                ("fresh", "8", 32),
                ("repeat", "8", 4),
            ] {
                let plan = Plan::parse(&["19000", mode, size, lanes, "32"]).unwrap();
                assert_eq!(plan.total * BYTES, 4 * 1024 * 1024);
                let ids: Vec<_> = (0..32).map(|position| plan.fixture(position)).collect();
                assert_eq!(
                    ids.iter().collect::<std::collections::HashSet<_>>().len(),
                    unique
                );
                if mode == "repeat" {
                    assert_eq!(
                        &ids[..16],
                        &[0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1]
                    );
                }
                assert_eq!((GRANULARITY / plan.items) % plan.lanes, 0);
            }
        }
        assert!(Plan::parse(&["19000", "repeat", "1", "1", "32"]).is_err());
        assert!(Plan::parse(&["19000", "fresh", "8", "4", "31"]).is_err());
        assert!(Plan::parse(&["19000", "fresh", "8", "4", "4128"]).is_err());
    }

    #[test]
    fn reply_checks_exact_multiplicity_and_retains_item_refusals() {
        let keys = [digest(0), digest(0), digest(1)];
        let item = |index: usize, code| Response {
            digest: Some(keys[index].clone()),
            status: Some(Status {
                code,
                ..Status::default()
            }),
        };
        let response = |responses| BatchUpdateBlobsResponse { responses };
        assert_eq!(
            statuses(&keys, response(vec![item(2, 0), item(0, 8), item(0, 0)])),
            Some(vec![8, 0, 0]),
        );
        assert_eq!(
            statuses(&keys, response(vec![item(0, 0), item(2, 0)])),
            None
        );
        assert_eq!(
            statuses(&keys, response(vec![item(0, 0), item(2, 0), item(2, 0)])),
            None,
        );
        let mut wrong_size = item(0, 0);
        wrong_size.digest.as_mut().unwrap().size_bytes -= 1;
        assert_eq!(
            statuses(&keys, response(vec![item(0, 0), wrong_size, item(2, 0)])),
            None,
        );
    }

    #[test]
    fn partial_item_success_keeps_distinct_ack_separate_from_item_count() {
        let plan = Plan::parse(&["19000", "repeat", "8", "4", "32"]).unwrap();
        let mut accepted = [false; 4];
        let mut totals = Totals::default();
        for (first, outcome) in [
            (0, Outcome::Items(vec![0, 8, 0, 8, 8, 8, 8, 8])),
            (8, Outcome::Rpc(4)),
            (16, Outcome::Malformed),
            (24, Outcome::Items(vec![0; 8])),
        ] {
            totals.record(
                Call {
                    first,
                    elapsed: Duration::from_nanos(25),
                    outcome,
                },
                &plan,
                &mut accepted,
            );
        }
        assert_eq!(accepted, [true, false, false, true]);
        assert_eq!(totals.item_codes, BTreeMap::from([(0, 10), (8, 6)]));
        assert_eq!(totals.rpc_errors, BTreeMap::from([(4, 1)]));
        assert_eq!(totals.malformed_calls, 1);
        assert_eq!(totals.timings, [25; 4]);
        assert_eq!(totals.success_timings, [25]);
    }
}
