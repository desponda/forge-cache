//! Bounded two-router loopback workload with routed REAPI observations.
#![forbid(unsafe_code)]

#[path = "quorum-load/receipts.rs"]
mod receipts;
#[path = "quorum-load/rpc.rs"]
mod rpc;
#[path = "quorum-load/wave.rs"]
mod wave;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    env,
    error::Error,
    io::{self, Write},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use tonic::transport::Channel;
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
const VERSION: &str = "forge-quorum-load-v1";
const MAX_ITEMS: usize = 4096;
const BYTES: usize = 4 << 10;
const BATCH: usize = 16;
const RUN_LIMIT: Duration = Duration::from_secs(180);
const USAGE: &str = "usage: quorum-load PORT_A PORT_B FIRST COUNT CLIENTS\n\
    Use two distinct IPv4 loopback router ports, 2-8 total client lanes and\n\
    CLIENTS <= COUNT <= 4096. FIRST selects deterministic 4 KiB fixture objects.\n\
    Use an isolated disposable namespace with fresh owner stores and no other\n\
    writers. For a quorum trial, independently confirm both routers share the\n\
    intended catalog and pinned owners before starting.\n\
    Evidence scope: routed REAPI only. Backend identity, owner-store freshness\n\
    and physical uniqueness are unverified. Both routers must report every key\n\
    missing before the first write wave. Ordinary clusters can pass, and routed\n\
    missing can hide pre-staged owner bytes. Passing runs verify acknowledged\n\
    items across routers before and after one explicit duplicate replay.\n\
    Writes use batches of at most 16. Time limits are 4s to connect, 10s per RPC\n\
    and 180s overall. A partial result can pass. Inspect acknowledgements and\n\
    refusals before comparing runs. See quorum-load/README.md for the corpus\n\
    and the independent setup and audit procedure.";

struct Options {
    ports: [u16; 2],
    first: u64,
    count: usize,
    clients: usize,
}

impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let [a, b, first, count, clients] = args else {
            return Err(USAGE.into());
        };
        let ports = [a.parse()?, b.parse()?];
        let first: u64 = first.parse()?;
        let count = count.parse()?;
        let clients = clients.parse()?;
        if ports.contains(&0)
            || ports[0] == ports[1]
            || !(2..=8).contains(&clients)
            || !(clients..=MAX_ITEMS).contains(&count)
            || first.checked_add(count as u64 - 1).is_none()
        {
            return Err(USAGE.into());
        }
        Ok(Self {
            ports,
            first,
            count,
            clients,
        })
    }

    fn lanes(&self) -> Vec<Vec<usize>> {
        let mut start = 0;
        (0..self.clients)
            .map(|lane| {
                let count =
                    self.count / self.clients + usize::from(lane < self.count % self.clients);
                let end = start + count;
                let items = (start..end).collect();
                start = end;
                items
            })
            .collect()
    }
}

struct Blob {
    digest: api::Digest,
    data: Vec<u8>,
}

impl Blob {
    fn new(id: u64) -> Self {
        let mut data = b"forge-quorum-load-v1\0".to_vec();
        data.extend(id.to_le_bytes());
        let mut state = id ^ 0x0874_9f73_2a8d_a4ea;
        while data.len() < BYTES {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let x = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            let word = (x ^ (x >> 31)).to_le_bytes();
            data.extend_from_slice(&word[..word.len().min(BYTES - data.len())]);
        }
        Self {
            digest: api::Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: BYTES as i64,
            },
            data,
        }
    }
}

async fn observe_missing_on_both(channels: &[Channel; 2], blobs: &[Blob]) -> Result<()> {
    let (left, right) = tokio::join!(
        rpc::require_routed_missing(channels[0].clone(), blobs),
        rpc::require_routed_missing(channels[1].clone(), blobs)
    );
    left.map_err(|error| format!("router A missing-set preflight: {error}"))?;
    right.map_err(|error| format!("router B missing-set preflight: {error}"))?;
    Ok(())
}

async fn run(options: Options) -> Result<Value> {
    let blobs: Arc<[Blob]> = (0..options.count)
        .map(|offset| Blob::new(options.first + offset as u64))
        .collect();
    let unique: HashSet<_> = blobs.iter().map(|blob| &blob.digest.hash).collect();
    if unique.len() != blobs.len() {
        return Err("fixture produced a duplicate digest".into());
    }
    let (left, right) = tokio::join!(
        rpc::connect(options.ports[0]),
        rpc::connect(options.ports[1])
    );
    let channels = [left?, right?];
    observe_missing_on_both(&channels, &blobs).await?;

    let lanes = options.lanes();
    let first_write = wave::run(&channels, &blobs, &lanes, wave::Operation::Write, false).await?;
    // Verify the routed result of the first write before a replay can make a
    // missing object readable. Only acknowledged IDs enter later waves.
    let accepted: Vec<Vec<_>> = lanes
        .iter()
        .map(|lane| {
            lane.iter()
                .copied()
                .filter(|index| first_write.confirmed.contains(index))
                .collect()
        })
        .collect();
    let audit = wave::run(&channels, &blobs, &accepted, wave::Operation::Read, true).await?;
    let original_verified = first_write.confirmed == audit.confirmed && !audit.fatal();
    let duplicate = if original_verified && !first_write.fatal() && first_write.both_progressed() {
        Some(wave::run(&channels, &blobs, &accepted, wave::Operation::Write, true).await?)
    } else {
        None
    };
    let final_audit = if duplicate.is_some() {
        // Verify across the duplicate writer even when it returned a refusal.
        Some(wave::run(&channels, &blobs, &accepted, wave::Operation::Read, false).await?)
    } else {
        None
    };
    let passed = duplicate
        .as_ref()
        .is_some_and(|phase| !phase.fatal() && phase.both_progressed())
        && final_audit
            .as_ref()
            .is_some_and(|phase| !phase.fatal() && phase.confirmed == first_write.confirmed);
    Ok(json!({
        "workload": VERSION, "ports": options.ports, "first": options.first,
        "count": options.count, "clients": options.clients, "batch_items": BATCH, "blob_bytes": BYTES,
        "evidence": {
            "scope": "routed_reapi",
            "backend_identity": "unverified",
            "prewrite_visibility": "missing_on_both_routers",
            "owner_store_freshness": "unverified",
            "physical_uniqueness": "unverified",
        },
        "passed": passed,
        "fresh_write": first_write.report(options.ports, wave::Operation::Write),
        "fresh_cross_read": audit.report(options.ports, wave::Operation::Read),
        "duplicate_write": duplicate.map(|phase| phase.report(options.ports, wave::Operation::Write)),
        "duplicate_cross_read": final_audit.map(|phase| phase.report(options.ports, wave::Operation::Read)),
    }))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    async fn execute() -> Result<bool> {
        let args: Vec<_> = env::args().skip(1).take(receipts::MAX_ARGS + 1).collect();
        if args == ["--help"] {
            println!("{USAGE}\n\n{}", receipts::USAGE);
            return Ok(true);
        }
        let report = tokio::time::timeout(RUN_LIMIT, async {
            match args.as_slice() {
                [mode, rest @ ..] if mode == "receipts" => {
                    receipts::run(rest, receipts::Mode::Batches).await
                }
                [mode, rest @ ..] if mode == "singletons" => {
                    receipts::run(rest, receipts::Mode::Singletons).await
                }
                _ => run(Options::parse(&args)?).await,
            }
        })
        .await
        .map_err(|_| "180-second fixture deadline; outstanding writes may have committed")??;
        let mut out = io::stdout().lock();
        serde_json::to_writer(&mut out, &report)?;
        writeln!(out)?;
        Ok(report["passed"] == true)
    }
    match execute().await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("quorum-load: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_plan_covers_once_balanced_and_ports_are_distinct() {
        let args = |a: &str, b: &str, first: &str, count: &str, clients: &str| {
            [a, b, first, count, clients].map(str::to_owned)
        };
        let plan = Options::parse(&args("1234", "1235", "0", "19", "4")).unwrap();
        let lanes = plan.lanes();
        assert_eq!(lanes.iter().map(Vec::len).collect::<Vec<_>>(), [5, 5, 5, 4]);
        assert!(lanes.into_iter().flatten().eq(0..19));
        for args in [
            args("0", "1235", "0", "19", "4"),
            args("1235", "1235", "0", "19", "4"),
            args("1234", "1235", "18446744073709551615", "2", "2"),
            args("1234", "1235", "0", "2", "3"),
            args("1234", "1235", "0", "4097", "2"),
        ] {
            assert!(Options::parse(&args).is_err());
        }
        assert!(Options::parse(&args("1234", "1235", "18446744073709551614", "2", "2")).is_ok());
    }

    #[test]
    fn v1_corpus_keeps_exact_digest_size_and_id_boundary() {
        for (id, expected) in [
            (
                0,
                "7147816e2988029fb21b6b455bb4e9760286cd952f918664c7b762ddc6ec08fe",
            ),
            (
                1,
                "dc2e8145816097fb5d2a8fdde49bb59b796785acc54717c2b6d24384b0483ff4",
            ),
            (
                u64::MAX,
                "82ddd21155ef9ffb547313e5ca6ada386ab99056b43f71a6b0a6d8c1fb20c50e",
            ),
        ] {
            let blob = Blob::new(id);
            assert_eq!(blob.data.len(), 4096);
            assert_eq!(blob.digest.size_bytes, 4096);
            assert_eq!(blob.digest.hash, expected);
        }
    }
}
