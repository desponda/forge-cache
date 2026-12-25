//! Bounded two-router loopback load. See --help for the fixture contract.
#![forbid(unsafe_code)]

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
    Two distinct IPv4 loopback routers, 2-8 total client lanes, 1-4096 objects,\n\
    at least one object per lane. FIRST selects unused fixture IDs. Both routers\n\
    must serve the same quorum namespace. Runs one fresh write and one explicit\n\
    duplicate replay per acknowledged item with cross-router verification.";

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

async fn fresh_on_both(channels: &[Channel; 2], blobs: &[Blob]) -> Result<()> {
    let (left, right) = tokio::join!(
        rpc::fresh(channels[0].clone(), blobs),
        rpc::fresh(channels[1].clone(), blobs)
    );
    left.map_err(|error| format!("router A freshness or pinned-owner check: {error}"))?;
    right.map_err(|error| format!("router B freshness or pinned-owner check: {error}"))?;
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
    fresh_on_both(&channels, &blobs).await?;

    let lanes = options.lanes();
    let fresh = wave::run(&channels, &blobs, &lanes, wave::Operation::Write, false).await?;
    // The original publication must be readable before any replay can mask
    // a missing acknowledged copy. Only acknowledged IDs enter later waves.
    let accepted: Vec<Vec<_>> = lanes
        .iter()
        .map(|lane| {
            lane.iter()
                .copied()
                .filter(|index| fresh.confirmed.contains(index))
                .collect()
        })
        .collect();
    let audit = wave::run(&channels, &blobs, &accepted, wave::Operation::Read, true).await?;
    let original_verified = fresh.confirmed == audit.confirmed && !audit.fatal();
    let duplicate = if original_verified && !fresh.fatal() && fresh.both_progressed() {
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
            .is_some_and(|phase| !phase.fatal() && phase.confirmed == fresh.confirmed);
    Ok(json!({
        "workload": VERSION, "ports": options.ports, "first": options.first,
        "count": options.count, "clients": options.clients, "batch_items": BATCH, "blob_bytes": BYTES,
        "passed": passed,
        "fresh_write": fresh.report(options.ports, wave::Operation::Write),
        "fresh_cross_read": audit.report(options.ports, wave::Operation::Read),
        "duplicate_write": duplicate.map(|phase| phase.report(options.ports, wave::Operation::Write)),
        "duplicate_cross_read": final_audit.map(|phase| phase.report(options.ports, wave::Operation::Read)),
    }))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    async fn execute() -> Result<bool> {
        let args: Vec<_> = env::args().skip(1).take(6).collect();
        if args == ["--help"] {
            println!("{USAGE}");
            return Ok(true);
        }
        let options = Options::parse(&args)?;
        let report = tokio::time::timeout(RUN_LIMIT, run(options))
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
}
