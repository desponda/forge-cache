//! Deterministic write and readback workload for an existing loopback REAPI endpoint.
//! Audit targets one direct owner in the initial equal-weight placement.
//! `audit-append` audits one physical group against the independent weighted
//! two-group placement after cutover; it does not accept dual-assignment state.
//! Audit new-only traffic on groups 0 and 1. For pre-existing data, use group
//! 1 to check moved copies and `verify` on old owners to require full retention.
//! With `guest-lab`, `verify-owner PORT FIRST COUNT` reads one owner on the
//! first private triple from its corresponding router guest link.
//! `singleton` measures separate warm read and duplicate write phases.
#![forbid(unsafe_code)]

#[path = "guest-load/audit_append.rs"]
mod audit_append;
#[path = "guest-load/routing.rs"]
mod routing;
#[path = "guest-load/scale.rs"]
mod scale;
#[path = "guest-load/singleton.rs"]
mod singleton;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    tonic::include_proto!("api");
}

use api::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest, batch_update_blobs_request, compressor,
    content_addressable_storage_client, digest_function,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::HashMap,
    env,
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};
use tokio::time::{Instant as Deadline, timeout_at};
use tonic::{Code, Request, transport::Endpoint};
use wire::{build::bazel::remote::execution::v2 as api, google::rpc};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Client =
    content_addressable_storage_client::ContentAddressableStorageClient<tonic::transport::Channel>;

#[derive(Clone, Copy)]
enum Target {
    Loopback,
    #[cfg(feature = "guest-lab")]
    Owner(OwnerLink),
}

#[cfg(feature = "guest-lab")]
#[derive(Clone, Copy)]
struct OwnerLink {
    source: Ipv4Addr,
    destination: SocketAddrV4,
}

#[cfg(feature = "guest-lab")]
impl OwnerLink {
    fn matches(self, local: std::net::SocketAddr, peer: std::net::SocketAddr) -> bool {
        local.ip() == self.source && peer == std::net::SocketAddr::V4(self.destination)
    }

    async fn connect(self) -> std::io::Result<hyper_util::rt::TokioIo<tokio::net::TcpStream>> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        socket.bind(SocketAddrV4::new(self.source, 0).into())?;
        let stream = socket.connect(self.destination.into()).await?;
        if !self.matches(stream.local_addr()?, stream.peer_addr()?) {
            return Err(std::io::Error::other(
                "unexpected guest owner socket endpoints",
            ));
        }
        Ok(hyper_util::rt::TokioIo::new(stream))
    }

    fn record(self, report: &mut serde_json::Value) {
        // Every connection, including a reconnect, checks both actual socket
        // endpoints against this link before it can deliver any RPC.
        report["workload"] = json!("guest-load-verify-owner-v1");
        report["mode"] = json!("verify-owner");
        report["port"] = json!(self.destination.port());
        report["sourceIp"] = json!(self.source.to_string());
        report["destinationIp"] = json!(self.destination.ip().to_string());
    }
}

const USAGE: &str = "guest-load seed|verify PORT FIRST COUNT (PORT 1..=65535, COUNT 1..=1048576)\n       guest-load audit PORT FIRST COUNT GROUP GROUPS (zero-based GROUP, GROUPS 1, 2 or 4)\n       guest-load audit-append PORT FIRST COUNT GROUP WEIGHT (GROUP 0 or 1, WEIGHT 1..=256)\n       guest-load verify-moved PORT\n       guest-load scale seed|verify PORT FIRST COUNT CLIENTS (1..=4)\n       guest-load singleton PORT CALLS LANES (LANES 1 or 4)\n       guest-load headroom --help\n       guest-load route --help";
const BLOB_BYTES: usize = 128 * 1024;
const BATCH_ITEMS: usize = 16;
const MAX_COUNT: u64 = 1 << 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const PHASE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const IDENTITY: i32 = compressor::Value::Identity as i32;
const MAX_GROUPS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Seed,
    Verify,
    Audit(Shard),
    AuditAppend(AppendShard),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Shard {
    group: usize,
    groups: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AppendShard {
    group: usize,
    weight: u16,
}

struct Options {
    mode: Mode,
    port: u16,
    first: u64,
    count: u64,
}

impl Options {
    fn parse(args: &[&str]) -> Result<Self> {
        let [mode, port, first, count, placement @ ..] = args else {
            return Err(USAGE.into());
        };
        let mode = match (*mode, placement) {
            ("seed", []) => Mode::Seed,
            ("verify", []) => Mode::Verify,
            ("audit", [group, groups]) => {
                let group = group.parse()?;
                let groups = groups.parse()?;
                if !matches!(groups, 1 | 2 | MAX_GROUPS) || group >= groups {
                    return Err(USAGE.into());
                }
                Mode::Audit(Shard { group, groups })
            }
            ("audit-append", [group, weight]) => {
                let group = group.parse()?;
                let weight: u16 = weight.parse()?;
                if group > 1 || !(1..=256).contains(&weight) {
                    return Err(USAGE.into());
                }
                Mode::AuditAppend(AppendShard { group, weight })
            }
            _ => return Err(USAGE.into()),
        };
        let port = port.parse()?;
        let first: u64 = first.parse()?;
        let count = count.parse()?;
        if port == 0 || !(1..=MAX_COUNT).contains(&count) || first.checked_add(count - 1).is_none()
        {
            return Err(USAGE.into());
        }
        Ok(Self {
            mode,
            port,
            first,
            count,
        })
    }
}

#[cfg(feature = "guest-lab")]
fn verify_owner_options(args: &[&str]) -> Result<(Options, OwnerLink)> {
    const USAGE: &str = "guest-load verify-owner PORT FIRST COUNT (PORT 19101, 19102 or 19103)";
    let [port, first, count] = args else {
        return Err(USAGE.into());
    };
    let options = Options::parse(&["verify", port, first, count])?;
    let (owner, router) = match options.port {
        19101 => (2, 1),
        19102 => (6, 5),
        19103 => (10, 9),
        _ => return Err(USAGE.into()),
    };
    let link = OwnerLink {
        source: Ipv4Addr::new(192, 0, 2, router),
        destination: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, owner), options.port),
    };
    Ok((options, link))
}

#[derive(Clone)]
struct Blob {
    index: u64,
    digest_bytes: [u8; 32],
    first_digest_byte: u8,
    digest: Digest,
    data: Vec<u8>,
}

fn mix(mut word: u64) -> u64 {
    word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

impl Blob {
    fn at(index: u64) -> Self {
        Self::from_data(index, Self::generate(index))
    }

    fn generate(index: u64) -> Vec<u8> {
        let mut data = vec![0; BLOB_BYTES];
        let (words, _) = data.as_chunks_mut::<8>();
        words[0] = index.to_le_bytes();
        // Each object starts from a separately mixed index. Fill the whole
        // payload so an index prefix attached to a shared suffix cannot
        // dominate the storage measurement. Keep this corpus stable.
        let mut state = mix(index ^ 0x2ba3a77479e9b28d);
        for word in &mut words[1..] {
            state = state.wrapping_add(0x9e3779b97f4a7c15);
            *word = mix(state).to_le_bytes();
        }
        data
    }

    fn from_data(index: u64, data: Vec<u8>) -> Self {
        let hash = Sha256::digest(&data);
        let hash_hex = format!("{hash:x}");
        let digest_bytes: [u8; 32] = hash.into();
        let digest = Digest {
            hash: hash_hex,
            size_bytes: BLOB_BYTES as i64,
        };
        Self {
            index,
            digest_bytes,
            first_digest_byte: digest_bytes[0],
            digest,
            data,
        }
    }
}

struct Replies<'a> {
    remaining: HashMap<&'a str, &'a Blob>,
}

impl<'a> Replies<'a> {
    fn new(expected: &'a [Blob], count: usize) -> Result<Self> {
        if expected.len() != count {
            return Err(format!("expected {} replies, received {count}", expected.len()).into());
        }
        let remaining: HashMap<_, _> = expected
            .iter()
            .map(|blob| (blob.digest.hash.as_str(), blob))
            .collect();
        if remaining.len() != expected.len() {
            return Err("generated duplicate digests within a batch".into());
        }
        Ok(Self { remaining })
    }

    fn item(&mut self, digest: Option<Digest>) -> Result<&'a Blob> {
        let digest = digest.ok_or("reply has no digest")?;
        let blob = self
            .remaining
            .remove(digest.hash.as_str())
            .ok_or_else(|| format!("unexpected or duplicate reply digest {}", digest.hash))?;
        if digest != blob.digest {
            return Err(format!("blob {} returned the wrong digest size", blob.index).into());
        }
        Ok(blob)
    }
}

fn check_ok(blob: &Blob, status: Option<rpc::Status>) -> Result<()> {
    // Forge emits an absent google.rpc.Status for successful items.
    if let Some(status) = status
        && status.code != Code::Ok as i32
    {
        return Err(format!(
            "blob {} failed with status {} ({})",
            blob.index, status.code, status.message
        )
        .into());
    }
    Ok(())
}

fn check_seed(expected: &[Blob], reply: BatchUpdateBlobsResponse) -> Result<()> {
    let mut replies = Replies::new(expected, reply.responses.len())?;
    for item in reply.responses {
        check_ok(replies.item(item.digest)?, item.status)?;
    }
    Ok(())
}

#[derive(Default, Debug, PartialEq, Eq)]
struct ReadCounts {
    present: u64,
    not_found: u64,
    placement: [u64; MAX_GROUPS],
}

impl ReadCounts {
    fn add(&mut self, batch: Self) {
        self.present += batch.present;
        self.not_found += batch.not_found;
        for (total, count) in self.placement.iter_mut().zip(batch.placement) {
            *total += count;
        }
    }
}

fn check_read(
    expected: &[Blob],
    reply: BatchReadBlobsResponse,
    shard: Option<Shard>,
    append: Option<&audit_append::Plan>,
) -> Result<ReadCounts> {
    if shard.is_some() && append.is_some() {
        return Err("only one placement audit may be selected".into());
    }
    let mut replies = Replies::new(expected, reply.responses.len())?;
    let mut counts = ReadCounts::default();
    for item in reply.responses {
        let blob = replies.item(item.digest)?;
        if item.compressor != IDENTITY {
            return Err(format!("blob {} returned non-identity encoding", blob.index).into());
        }
        let placement = if let Some(shard) = shard {
            // Independent oracle for the equal-weight initial topology.
            Some((
                usize::from(blob.first_digest_byte) % shard.groups,
                shard.group,
            ))
        } else {
            append.map(|plan| (plan.route(&blob.digest_bytes), plan.group()))
        };
        if let Some((group, requested_group)) = placement {
            counts.placement[group] += 1;
            if group != requested_group {
                let status = item.status.map(|s| s.code);
                if status != Some(Code::NotFound as i32) || !item.data.is_empty() {
                    return Err(format!(
                        "blob {} belongs to group {group}, but owner in group {requested_group} returned status {status:?} and {} bytes (expected empty NOT_FOUND)",
                        blob.index, item.data.len()
                    )
                    .into());
                }
                counts.not_found += 1;
                continue;
            }
        }
        check_ok(blob, item.status)?;
        if item.data.as_ref() != blob.data {
            return Err(format!("blob {} returned incorrect bytes", blob.index).into());
        }
        counts.present += 1;
    }
    Ok(counts)
}

async fn run_batch(
    client: &mut Client,
    mode: Mode,
    expected: &mut [Blob],
    deadline: Deadline,
    append: Option<&audit_append::Plan>,
) -> Result<(Duration, ReadCounts)> {
    let limit = deadline.min(Deadline::now() + RPC_TIMEOUT);
    match mode {
        Mode::Seed => {
            let mut request = Request::new(BatchUpdateBlobsRequest {
                digest_function: SHA256,
                requests: expected
                    .iter_mut()
                    .map(|blob| batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: std::mem::take(&mut blob.data),
                        compressor: IDENTITY,
                    })
                    .collect(),
                ..Default::default()
            });
            request.set_timeout(limit.saturating_duration_since(Deadline::now()));
            let start = Instant::now();
            let reply = timeout_at(limit, client.batch_update_blobs(request)).await??;
            let elapsed = start.elapsed();
            check_seed(expected, reply.into_inner())?;
            Ok((elapsed, ReadCounts::default()))
        }
        Mode::Verify | Mode::Audit(_) | Mode::AuditAppend(_) => {
            let shard = match mode {
                Mode::Audit(shard) => Some(shard),
                _ => None,
            };
            let append = match mode {
                Mode::AuditAppend(_) => Some(append.ok_or("missing append placement oracle")?),
                _ => None,
            };
            let mut request = Request::new(BatchReadBlobsRequest {
                digest_function: SHA256,
                digests: expected.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            });
            request.set_timeout(limit.saturating_duration_since(Deadline::now()));
            let start = Instant::now();
            let reply = timeout_at(limit, client.batch_read_blobs(request)).await??;
            let elapsed = start.elapsed();
            let counts = check_read(expected, reply.into_inner(), shard, append)?;
            Ok((elapsed, counts))
        }
    }
}

fn percentile_ms(sorted: &[Duration], percentile: usize) -> f64 {
    let rank = (sorted.len() * percentile).div_ceil(100);
    sorted[rank - 1].as_secs_f64() * 1000.0
}

async fn run(options: Options, target: Target) -> Result<()> {
    let append = match options.mode {
        Mode::AuditAppend(shard) => Some(audit_append::Plan::new(shard.group, shard.weight)?),
        _ => None,
    };
    let address = match target {
        Target::Loopback => SocketAddrV4::new(Ipv4Addr::LOCALHOST, options.port),
        #[cfg(feature = "guest-lab")]
        Target::Owner(link) => link.destination,
    };
    let endpoint =
        Endpoint::from_shared(format!("http://{address}"))?.connect_timeout(CONNECT_TIMEOUT);
    let channel = tokio::time::timeout(CONNECT_TIMEOUT, async {
        match target {
            Target::Loopback => endpoint.connect().await,
            #[cfg(feature = "guest-lab")]
            Target::Owner(link) => {
                endpoint
                    .connect_with_connector(tower::service_fn(move |_| link.connect()))
                    .await
            }
        }
    })
    .await??;
    let mut client = Client::new(channel)
        .max_decoding_message_size(4 << 20)
        .max_encoding_message_size(4 << 20);
    let start = Instant::now();
    let deadline = Deadline::now() + PHASE_TIMEOUT;
    let mut samples = Vec::with_capacity(options.count.div_ceil(BATCH_ITEMS as u64) as usize);
    let mut completed = 0;
    let mut reads = ReadCounts::default();
    while completed < options.count {
        let first = options.first + completed;
        let count = (options.count - completed).min(BATCH_ITEMS as u64);
        let mut expected: Vec<_> = (0..count).map(|offset| Blob::at(first + offset)).collect();
        let result = if Deadline::now() >= deadline {
            Err("phase deadline expired".into())
        } else {
            run_batch(
                &mut client,
                options.mode,
                &mut expected,
                deadline,
                append.as_ref(),
            )
            .await
        };
        let (sample, batch_reads) = result.map_err(|error| {
            format!(
                "{:?} failed in batch {}..={} after {completed}/{} verified item replies: {error}",
                options.mode,
                first,
                first + (count - 1),
                options.count,
            )
        })?;
        samples.push(sample);
        reads.add(batch_reads);
        completed += count;
    }
    let elapsed = start.elapsed();
    samples.sort_unstable();
    let mode = match options.mode {
        Mode::Seed => "seed",
        Mode::Verify => "verify",
        Mode::Audit(_) => "audit",
        Mode::AuditAppend(_) => "audit-append",
    };
    let mut report = json!({
            "workload": "guest-load-v1",
            "mode": mode,
            "port": options.port,
            "first": options.first,
            "count": completed,
            "blobBytes": BLOB_BYTES,
            "totalBytes": completed * BLOB_BYTES as u64,
            "batchItems": BATCH_ITEMS,
            "rpcCalls": samples.len(),
            "elapsedMs": elapsed.as_secs_f64() * 1000.0,
            "rpcMs": {
                "p50": percentile_ms(&samples, 50),
                "p95": percentile_ms(&samples, 95),
                "p99": percentile_ms(&samples, 99),
            }
    });
    if let Mode::Audit(shard) = options.mode {
        let placement = &reads.placement[..shard.groups];
        let skew = placement.iter().max().unwrap() - placement.iter().min().unwrap();
        report["group"] = json!(shard.group);
        report["groups"] = json!(shard.groups);
        report["present"] = json!(reads.present);
        report["notFound"] = json!(reads.not_found);
        report["verifiedBytes"] = json!(reads.present * BLOB_BYTES as u64);
        report["expectedGroupCounts"] = json!(placement);
        report["expectedPlacementSkewItems"] = json!(skew);
    }
    if let Some(plan) = append {
        let selected = reads.placement[plan.group()];
        report["groups"] = json!(2);
        report["group"] = json!(plan.group());
        report["weight"] = json!(plan.weight());
        report["bucketCounts"] = json!(plan.bucket_counts());
        report["present"] = json!(reads.present);
        report["notFound"] = json!(reads.not_found);
        report["verifiedBytes"] = json!(reads.present * BLOB_BYTES as u64);
        report["expectedGroupCounts"] = json!(reads.placement[..2]);
        report["expectedPresent"] = json!(selected);
        report["expectedAbsent"] = json!(completed - selected);
        report["passed"] = json!(reads.present + reads.not_found == completed);
        report["expectation"] = json!("selected-final-group-only");
    }
    #[cfg(feature = "guest-lab")]
    if let Target::Owner(link) = target {
        link.record(&mut report);
    }
    println!("{report}");
    Ok(())
}

async fn run_single(args: &[&str]) -> Result<()> {
    #[cfg(feature = "guest-lab")]
    if let ["verify-owner", tail @ ..] = args {
        let (options, link) = verify_owner_options(tail)?;
        return run(options, Target::Owner(link)).await;
    }
    run(Options::parse(args)?, Target::Loopback).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let mut source = env::args().skip(1);
    let args: Vec<_> = source.by_ref().take(7).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let result = if let ["scale", tail @ ..] = args.as_slice() {
        scale::run(tail).await
    } else if let ["singleton", tail @ ..] = args.as_slice() {
        singleton::run(tail).await
    } else if let ["headroom", tail @ ..] = args.as_slice() {
        scale::run_headroom(tail, source.next().is_some()).await
    } else if let ["verify-moved", tail @ ..] = args.as_slice() {
        audit_append::run_moved(tail).await
    } else if let ["route", tail @ ..] = args.as_slice() {
        routing::run(tail, source.next().is_some()).await
    } else {
        run_single(&args).await
    };
    if let Err(error) = result {
        eprintln!("guest-load: {error}");
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use api::{
        batch_read_blobs_response::Response as ReadItem,
        batch_update_blobs_response::Response as WriteItem,
    };

    #[test]
    fn validates_argument_bounds() {
        let options = Options::parse(&["verify", "65535", "18446744073709551615", "1"]).unwrap();
        assert_eq!(
            (options.mode, options.port, options.first, options.count),
            (Mode::Verify, u16::MAX, u64::MAX, 1)
        );
        for args in [
            ["other", "1", "0", "1"],
            ["seed", "0", "0", "1"],
            ["seed", "1", "18446744073709551615", "2"],
            ["seed", "1", "0", "0"],
            ["seed", "1", "0", "1048577"],
            ["seed", "example.com", "0", "1"],
        ] {
            assert!(Options::parse(&args).is_err());
        }
        assert!(Options::parse(&["seed", "1", "0", "1", "extra"]).is_err());
    }

    #[cfg(feature = "guest-lab")]
    #[test]
    fn verify_owner_selects_only_the_fixed_first_triple_and_reads() {
        for (port, owner, router) in [
            ("19101", "192.0.2.2", "192.0.2.1"),
            ("19102", "192.0.2.6", "192.0.2.5"),
            ("19103", "192.0.2.10", "192.0.2.9"),
        ] {
            let (direct, link) = verify_owner_options(&[port, "1024", "19"]).unwrap();
            assert_eq!(
                (direct.mode, direct.port, direct.first, direct.count),
                (Mode::Verify, port.parse().unwrap(), 1024, 19)
            );
            assert_eq!(link.destination.to_string(), format!("{owner}:{port}"));
            assert_eq!(link.source.to_string(), router);
            let local = format!("{router}:49152").parse().unwrap();
            let peer = format!("{owner}:{port}").parse().unwrap();
            assert!(link.matches(local, peer));
            assert!(!link.matches("127.0.0.1:49152".parse().unwrap(), peer));
            assert!(!link.matches(local, format!("{owner}:19000").parse().unwrap()));
            assert!(!link.matches(local, format!("{router}:{port}").parse().unwrap()));
            let mut report = json!({"workload":"guest-load-v1", "mode":"verify", "port":19000});
            link.record(&mut report);
            assert_eq!(
                report,
                json!({
                    "workload":"guest-load-verify-owner-v1", "mode":"verify-owner", "port":direct.port,
                    "sourceIp":router, "destinationIp":owner,
                })
            );
        }
        for args in [
            ["19100", "0", "1"],
            ["19104", "0", "1"],
            ["192.0.2.2:19101", "0", "1"],
            ["19101", "0", "0"],
            ["19101", "0", "1048577"],
            ["19101", "18446744073709551615", "2"],
        ] {
            assert!(verify_owner_options(&args).is_err(), "accepted {args:?}");
        }
        assert!(verify_owner_options(&["19101", "0"]).is_err());
        assert!(verify_owner_options(&["19101", "0", "1", "seed"]).is_err());
    }

    #[test]
    fn existing_parser_keeps_direct_owner_out_of_other_modes() {
        let seed = Options::parse(&["seed", "19101", "0", "1"]).unwrap();
        assert_eq!((seed.mode, seed.port), (Mode::Seed, 19101));
        let verify = Options::parse(&["verify", "19101", "0", "1"]).unwrap();
        assert_eq!((verify.mode, verify.port), (Mode::Verify, 19101));
        assert!(Options::parse(&["verify-owner", "19101", "0", "1"]).is_err());
    }

    #[cfg(not(feature = "guest-lab"))]
    #[tokio::test]
    async fn verify_owner_is_unavailable_without_guest_lab() {
        assert_eq!(
            run_single(&["verify-owner", "19101", "0", "1"])
                .await
                .unwrap_err()
                .to_string(),
            USAGE
        );
    }

    #[test]
    fn audit_accepts_only_valid_initial_group_arguments() {
        for (group, groups, expected) in [("0", "1", 0), ("1", "2", 1), ("3", "4", 3)] {
            let options = Options::parse(&["audit", "1234", "42", "8", group, groups]).unwrap();
            assert_eq!(
                options.mode,
                Mode::Audit(Shard {
                    group: expected,
                    groups: groups.parse().unwrap(),
                })
            );
        }
        for (group, groups) in [("0", "0"), ("0", "3"), ("0", "8"), ("-1", "2"), ("4", "4")] {
            assert!(Options::parse(&["audit", "1234", "42", "8", group, groups]).is_err());
        }
        assert!(Options::parse(&["audit", "1234", "42", "8", "0"]).is_err());
        assert!(Options::parse(&["audit", "1234", "42", "8", "0", "1", "extra"]).is_err());
    }

    #[test]
    fn audit_append_accepts_only_two_groups_and_a_valid_weight() {
        for group in ["0", "1"] {
            for weight in ["1", "256"] {
                let options =
                    Options::parse(&["audit-append", "1234", "42", "8", group, weight]).unwrap();
                assert!(matches!(options.mode, Mode::AuditAppend(_)));
            }
        }
        for (group, weight) in [
            ("2", "1"),
            ("-1", "1"),
            ("0", "0"),
            ("1", "257"),
            ("0", "weight"),
        ] {
            assert!(Options::parse(&["audit-append", "1234", "42", "8", group, weight,]).is_err());
        }
        assert!(Options::parse(&["audit-append", "1234", "42", "8", "0"]).is_err());
        assert!(Options::parse(&["audit-append", "1234", "42", "8", "0", "1", "extra",]).is_err());
    }

    #[test]
    fn corpus_is_stable_and_differs_across_the_payload() {
        let first = Blob::at(42);
        let later = Blob::at(43);
        assert_eq!(first.data.len(), BLOB_BYTES);
        assert_eq!(first.data[..8], 42u64.to_le_bytes());
        assert_eq!(
            first.digest.hash,
            "426a3050f1b617195d0a949b9959657475350659ee68740521506d3db8ce973a"
        );
        assert_eq!(first.data, Blob::at(42).data);
        assert_ne!(first.data[8..], later.data[8..]);
        for (a, b) in first
            .data
            .chunks_exact(16 * 1024)
            .zip(later.data.chunks_exact(16 * 1024))
        {
            assert_ne!(a, b);
        }
        assert_ne!(first.digest, later.digest);
    }

    #[test]
    fn seed_requires_one_success_for_each_exact_digest() {
        let blobs = [Blob::at(5), Blob::at(6)];
        let item = |index: usize| WriteItem {
            digest: Some(blobs[index].digest.clone()),
            ..Default::default()
        };
        let check = |responses| check_seed(&blobs, BatchUpdateBlobsResponse { responses });
        assert!(check(vec![item(1), item(0)]).is_ok());
        assert!(check(vec![item(0), item(0)]).is_err());
        assert!(check(vec![item(0)]).is_err());
        assert!(check(vec![item(0), item(1), item(1)]).is_err());
        let mut bad_size = item(0);
        bad_size.digest.as_mut().unwrap().size_bytes -= 1;
        assert!(check(vec![bad_size, item(1)]).is_err());
        let mut refused = item(0);
        refused.status = Some(rpc::Status {
            code: Code::ResourceExhausted as i32,
            ..Default::default()
        });
        assert!(check(vec![refused, item(1)]).is_err());
    }

    #[test]
    fn verify_rejects_missing_or_corrupt_bytes_even_with_the_requested_digest() {
        let blob = Blob::at(100);
        let item = || ReadItem {
            digest: Some(blob.digest.clone()),
            data: blob.data.clone().into(),
            ..Default::default()
        };
        let check = |response| {
            check_read(
                std::slice::from_ref(&blob),
                BatchReadBlobsResponse {
                    responses: vec![response],
                },
                None,
                None,
            )
        };
        assert!(check(item()).is_ok());
        for bad in [
            ReadItem {
                digest: None,
                ..item()
            },
            ReadItem {
                compressor: 1,
                ..item()
            },
            ReadItem {
                data: Blob::at(101).data.into(),
                ..item()
            },
            ReadItem {
                data: item().data.slice(1..),
                ..item()
            },
            ReadItem {
                status: Some(rpc::Status {
                    code: Code::NotFound as i32,
                    ..Default::default()
                }),
                ..item()
            },
        ] {
            assert!(check(bad).is_err());
        }
    }

    fn read_item(blob: &Blob, found: bool) -> ReadItem {
        ReadItem {
            digest: Some(blob.digest.clone()),
            data: if found {
                blob.data.clone().into()
            } else {
                Default::default()
            },
            status: (!found).then(|| rpc::Status {
                code: Code::NotFound as i32,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn audit_checks_independent_known_placement_and_aggregates_batch_counts() {
        let blobs: Vec<_> = (42..48).map(Blob::at).collect();
        // Independently computed first-byte residues for fixture indices 42–47.
        let known_groups = [2, 1, 2, 0, 3, 1];
        for (groups, placement) in [(1, [6, 0, 0, 0]), (2, [3, 3, 0, 0]), (4, [1, 2, 2, 1])] {
            for (group, &present) in placement[..groups].iter().enumerate() {
                let mut counts = ReadCounts::default();
                for (batch, group_ids) in blobs.chunks(3).zip(known_groups.chunks(3)) {
                    let responses = batch
                        .iter()
                        .zip(group_ids)
                        .rev()
                        .map(|(blob, assigned)| read_item(blob, assigned % groups == group))
                        .collect();
                    counts.add(
                        check_read(
                            batch,
                            BatchReadBlobsResponse { responses },
                            Some(Shard { group, groups }),
                            None,
                        )
                        .unwrap(),
                    );
                }
                assert_eq!(
                    counts,
                    ReadCounts {
                        present,
                        not_found: 6 - present,
                        placement,
                    }
                );
            }
        }
    }

    #[test]
    fn audit_rejects_unexpected_hits_and_malformed_or_duplicate_misses() {
        let blobs = [Blob::at(42), Blob::at(43), Blob::at(45)];
        let hit = || read_item(&blobs[0], true);
        let miss = || read_item(&blobs[1], false);
        let other_miss = || read_item(&blobs[2], false);
        let check = |responses| {
            check_read(
                &blobs,
                BatchReadBlobsResponse { responses },
                Some(Shard {
                    group: 2,
                    groups: 4,
                }),
                None,
            )
        };
        assert!(check(vec![hit(), miss(), other_miss()]).is_ok());
        for bad in [
            read_item(&blobs[1], true),
            ReadItem {
                status: None,
                ..miss()
            },
            ReadItem {
                status: Some(rpc::Status {
                    code: Code::Unavailable as i32,
                    ..Default::default()
                }),
                ..miss()
            },
            ReadItem {
                data: hit().data,
                ..miss()
            },
            ReadItem {
                compressor: 1,
                ..miss()
            },
            ReadItem {
                digest: None,
                ..miss()
            },
            ReadItem {
                digest: read_item(&Blob::at(46), false).digest,
                ..miss()
            },
        ] {
            assert!(check(vec![hit(), bad, other_miss()]).is_err());
        }
        let mut wrong_size = miss();
        wrong_size.digest.as_mut().unwrap().size_bytes -= 1;
        assert!(check(vec![hit(), wrong_size, other_miss()]).is_err());
        assert!(check(vec![hit(), miss(), miss()]).is_err());
        assert!(check(vec![hit(), miss()]).is_err());
        assert!(check(vec![read_item(&blobs[0], false), miss(), other_miss()]).is_err());
        let wrong_bytes = ReadItem {
            data: blobs[1].data.clone().into(),
            ..hit()
        };
        assert!(check(vec![wrong_bytes, miss(), other_miss()]).is_err());
    }

    #[test]
    fn appended_audit_checks_moving_and_staying_keys_on_both_groups() {
        let oracle = audit_append::Plan::new(0, 1).unwrap();
        let mut examples: [Option<Blob>; 2] = [None, None];
        for index in 0..256 {
            let blob = Blob::at(index);
            let group = oracle.route(&blob.digest_bytes);
            examples[group].get_or_insert(blob);
            if examples.iter().all(Option::is_some) {
                break;
            }
        }
        let [Some(staying), Some(moving)] = examples else {
            panic!("failed to construct both weighted placement classes");
        };
        let blobs = [staying, moving];
        assert_eq!(oracle.route(&blobs[0].digest_bytes), 0);
        assert_eq!(oracle.route(&blobs[1].digest_bytes), 1);

        for group in 0..2 {
            let plan = audit_append::Plan::new(group, 1).unwrap();
            let responses = blobs
                .iter()
                .map(|blob| read_item(blob, plan.route(&blob.digest_bytes) == group))
                .collect();
            let counts = check_read(
                &blobs,
                BatchReadBlobsResponse { responses },
                None,
                Some(&plan),
            )
            .unwrap();
            assert_eq!(counts.present, 1);
            assert_eq!(counts.not_found, 1);
            assert_eq!(counts.placement[..2], [1, 1]);
        }
    }

    #[test]
    fn appended_audit_rejects_wrong_presence_and_malformed_misses() {
        let oracle = audit_append::Plan::new(1, 1).unwrap();
        let mut staying = None;
        let mut moving = None;
        for index in 0..256 {
            let blob = Blob::at(index);
            match oracle.route(&blob.digest_bytes) {
                0 => staying.get_or_insert(blob),
                1 => moving.get_or_insert(blob),
                _ => unreachable!(),
            };
            if staying.is_some() && moving.is_some() {
                break;
            }
        }
        let [Some(staying), Some(moving)] = [staying, moving] else {
            panic!("failed to construct both weighted placement classes");
        };
        let blobs = [staying, moving];
        let check = |staying_reply, moving_reply| {
            check_read(
                &blobs,
                BatchReadBlobsResponse {
                    responses: vec![staying_reply, moving_reply],
                },
                None,
                Some(&oracle),
            )
        };

        assert!(check(read_item(&blobs[0], true), read_item(&blobs[1], true)).is_err());
        assert!(check(read_item(&blobs[0], false), read_item(&blobs[1], false)).is_err());
        assert!(
            check(
                ReadItem {
                    status: None,
                    ..read_item(&blobs[0], false)
                },
                read_item(&blobs[1], true),
            )
            .is_err()
        );
        assert!(
            check(
                ReadItem {
                    data: blobs[0].data.clone().into(),
                    ..read_item(&blobs[0], false)
                },
                read_item(&blobs[1], true),
            )
            .is_err()
        );
    }

    #[test]
    fn reports_nearest_rank_rpc_percentiles() {
        let samples = (1..=100).map(Duration::from_millis).collect::<Vec<_>>();
        for percentile in [50, 95, 99] {
            assert_eq!(percentile_ms(&samples, percentile), percentile as f64);
            assert_eq!(percentile_ms(&samples[..1], percentile), 1.0);
        }
    }
}
