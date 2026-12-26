//! Deterministic routed and direct REAPI evidence for a two-router growth trial.
#![forbid(unsafe_code)]

#[path = "quorum-growth-probe/corpus.rs"]
mod corpus;
#[path = "quorum-growth-probe/direct.rs"]
mod direct;
#[cfg(feature = "guest-lab")]
#[allow(dead_code)]
#[path = "../src/guest.rs"]
mod guest;
#[path = "quorum-growth-probe/outage.rs"]
mod outage;
#[path = "quorum-growth-probe/pending_loss.rs"]
mod pending_loss;
#[path = "quorum-growth-probe/placement.rs"]
mod placement;
#[cfg(all(target_os = "linux", feature = "guest-lab"))]
#[path = "quorum-growth-probe/pooled.rs"]
mod pooled;
#[path = "quorum-growth-probe/rpc.rs"]
mod rpc;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use corpus::{BYTES, Record};
use rpc::Router;
use serde_json::{Value, json};
use std::{
    env,
    error::Error,
    io::{self, Write},
    ops::RangeInclusive,
    process::ExitCode,
    time::{Duration, Instant},
};
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const SCHEMA: &str = "forge-quorum-growth-probe-v1";
const MAX_COUNT: u64 = 4096;
const PREFLIGHT_ITEMS: u64 = 32;
const RUN_LIMIT: Duration = Duration::from_secs(600);
const USAGE: &str = "usage: quorum-growth-probe seed|verify|traffic|restage ROUTER_A_PORT ROUTER_B_PORT FIRST COUNT\n\
    quorum-growth-probe outage ROUTER_A_PORT ROUTER_B_PORT\n\
    quorum-growth-probe pending-loss PHASE ORDER ROUTER_A_PORT ROUTER_B_PORT BEFORE [AFTER]\n\
    quorum-growth-probe direct OLD_PORTS NEW_PORTS WEIGHT FIRST COUNT\n\
    quorum-growth-probe guest-direct WEIGHT FIRST COUNT (guest-lab only)\n\
    quorum-growth-probe guest-pool seed|verify FIRST COUNT | outage | respawn|continuity PID READY_LOG (Linux guest-lab only)\n\
    Direct takes two comma-separated triples of distinct owner ports. It\n\
    verifies three exact copies on each key's current group. moved_items\n\
    counts keys assigned to the incoming group, including later writes.\n\
    Guest-direct uses the fixed guest links for owners 19101 through 19106.\n\
    Other modes use IPv4 loopback ports. Use 1..=4096 guest-load-v1 indices. Routed modes\n\
    take two distinct router ports. Seed and traffic require a fresh routed\n\
    blob range on both routers. Seed\n\
    writes each blob and action through the router selected by ID parity and\n\
    verifies both routers. Verify only reads both routers. Traffic verifies\n\
    each write on the opposite router and flushes per-ID JSONL. Use disjoint\n\
    ranges for seed and traffic. Restage verifies an existing cohort,\n\
    resends only the CAS payload and checks both routes again.\n\
    Outage uses fresh IDs 256 through 263 after\n\
    one equal-weight append, with a 90-second workload deadline.\n\
    Pending-loss phases are trigger, continue, audit and final. Final checks\n\
    the committed status and all seven payloads and upload statuses on both routers.\n\
    Deadlines are 4 seconds per connection, 10 seconds per RPC and 600 seconds\n\
    for the workload. The collector must drain stdout. Confirm catalog identity\n\
    separately.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Seed,
    Restage,
    Verify,
    Traffic,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Seed => "seed",
            Self::Verify => "verify",
            Self::Restage => "restage",
            Self::Traffic => "traffic",
        }
    }
}

struct Options {
    mode: Mode,
    ports: [u16; 2],
    first: u64,
    count: u64,
}

impl Options {
    fn parse(args: &[&str]) -> Result<Self> {
        let &[mode, port_a, port_b, first, count] = args else {
            return Err(failure(USAGE).into());
        };
        Self::with_ports(mode, router_ports(port_a, port_b)?, first, count)
    }

    fn with_ports(mode: &str, ports: [u16; 2], first: &str, count: &str) -> Result<Self> {
        let mode = match mode {
            "seed" => Mode::Seed,
            "verify" => Mode::Verify,
            "restage" => Mode::Restage,
            "traffic" => Mode::Traffic,
            _ => return Err(failure(USAGE).into()),
        };
        let first = decimal(first)?;
        let count = decimal(count)?;
        if !valid_range(first, count) {
            return Err(failure(USAGE).into());
        }
        Ok(Self {
            mode,
            ports,
            first,
            count,
        })
    }
}

enum Command {
    Routed(Options),
    Direct(direct::Options),
    Outage([u16; 2]),
    PendingLoss(pending_loss::Options),
    #[cfg(all(target_os = "linux", feature = "guest-lab"))]
    PoolRespawn(u32, std::path::PathBuf, bool),
}

impl Command {
    fn parse(args: &[&str]) -> Result<Self> {
        match args {
            #[cfg(all(target_os = "linux", feature = "guest-lab"))]
            ["guest-pool", mode @ ("seed" | "verify"), first, count] => Ok(Self::Routed(
                Options::with_ports(mode, [pooled::PORT; 2], first, count)?,
            )),
            #[cfg(all(target_os = "linux", feature = "guest-lab"))]
            ["guest-pool", "outage"] => Ok(Self::Outage([pooled::PORT; 2])),
            #[cfg(all(target_os = "linux", feature = "guest-lab"))]
            ["guest-pool", mode @ ("respawn" | "continuity"), parent, log] => {
                Ok(Self::PoolRespawn(
                    u32::try_from(decimal(parent)?)?,
                    (*log).into(),
                    *mode == "continuity",
                ))
            }
            ["guest-pool", ..] => {
                Err(failure("invalid guest-pool command or missing Linux guest-lab build").into())
            }
            ["pending-loss", rest @ ..] => {
                Ok(Self::PendingLoss(pending_loss::Options::parse(rest)?))
            }
            ["direct", rest @ ..] => Ok(Self::Direct(direct::Options::parse(rest)?)),
            ["outage", a, b] => Ok(Self::Outage(router_ports(a, b)?)),
            #[cfg(feature = "guest-lab")]
            ["guest-direct", rest @ ..] => Ok(Self::Direct(direct::Options::parse_guest(rest)?)),
            #[cfg(not(feature = "guest-lab"))]
            ["guest-direct", ..] => Err(failure("guest-direct requires a guest-lab build").into()),
            _ => Ok(Self::Routed(Options::parse(args)?)),
        }
    }

    fn from_env() -> Result<Self> {
        let raw: Vec<_> = env::args_os().skip(1).take(8).collect();
        let args = raw
            .iter()
            .map(|arg| arg.to_str().ok_or_else(|| failure(USAGE)))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Self::parse(&args)
    }

    async fn run(self) -> Result<()> {
        match self {
            Self::Routed(options) => run(options).await,
            Self::Direct(options) => direct::run(options).await,
            Self::Outage(ports) => outage::run(ports).await,
            Self::PendingLoss(options) => pending_loss::run(options).await,
            #[cfg(all(target_os = "linux", feature = "guest-lab"))]
            Self::PoolRespawn(parent, log, continuous) => {
                pooled::respawn(parent, &log, continuous).await
            }
        }
    }
}

fn router_ports(a: &str, b: &str) -> Result<[u16; 2]> {
    let ports = [u16::try_from(decimal(a)?)?, u16::try_from(decimal(b)?)?];
    if ports.contains(&0) || ports[0] == ports[1] {
        return Err(failure(USAGE).into());
    }
    Ok(ports)
}

fn valid_range(first: u64, count: u64) -> bool {
    (1..=MAX_COUNT).contains(&count) && first.checked_add(count - 1).is_some()
}

fn decimal(input: &str) -> Result<u64> {
    if input.is_empty() || !input.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(failure(USAGE).into());
    }
    Ok(input.parse()?)
}

fn failure(message: impl Into<String>) -> io::Error {
    io::Error::other(message.into())
}

fn micros(start: Instant) -> u64 {
    start.elapsed().as_micros() as u64
}

fn emit(mut row: Value) -> Result<()> {
    row["schema"] = json!(SCHEMA);
    let mut output = io::stdout().lock();
    writeln!(output, "{row}")?;
    output.flush()?;
    Ok(())
}

fn freshness_pages(first: u64, count: u64) -> impl Iterator<Item = RangeInclusive<u64>> {
    // Options have already checked the last ID. Work in offsets so even
    // a final page ending at u64::MAX needs no one-past-the-end ID.
    (0..count)
        .step_by(PREFLIGHT_ITEMS as usize)
        .map(move |offset| {
            let last = (offset + PREFLIGHT_ITEMS).min(count) - 1;
            (first + offset)..=(first + last)
        })
}

async fn require_fresh(options: &Options, routers: &mut [Router; 2]) -> Result<()> {
    let [a, b] = routers;
    for page in freshness_pages(options.first, options.count) {
        let digests: Vec<_> = page.map(|id| Record::new(id).digest).collect();
        tokio::try_join!(a.require_missing(&digests), b.require_missing(&digests))?;
    }
    Ok(())
}

async fn run(options: Options) -> Result<()> {
    let started = Instant::now();
    let [a, b] = options.ports;
    let (a, b) = tokio::try_join!(Router::connect(a), Router::connect(b))?;
    let mut routers = [a, b];
    match options.mode {
        Mode::Seed | Mode::Traffic => require_fresh(&options, &mut routers).await?,
        Mode::Restage => {
            // Admit no writes until both routes have proved the entire existing
            // cohort, including its actions. Never reuse a fresh seed receipt.
            let [a, b] = &mut routers;
            for offset in 0..options.count {
                let record = Record::new(options.first + offset);
                tokio::try_join!(a.verify(&record), b.verify(&record))?;
            }
        }
        Mode::Verify => {}
    }

    for offset in 0..options.count {
        let id = options.first + offset;
        let record = Record::new(id);
        exercise(&options, &mut routers, &record, id, started)
            .await
            .map_err(|err| failure(format!("{} ID {id}: {err}", options.mode.name())))?;
    }

    let routes_per_item = if options.mode == Mode::Traffic { 1 } else { 2 };
    emit(json!({
        "event": "summary",
        "mode": options.mode.name(),
        "first": options.first,
        "count": options.count,
        "ports": options.ports,
        "verified_items": options.count,
        "verified_routes": routes_per_item * options.count,
        "verified_bytes": routes_per_item * options.count * BYTES as u64,
        "elapsed_us": micros(started),
        "passed": true,
    }))
}

async fn exercise(
    options: &Options,
    routers: &mut [Router; 2],
    record: &Record,
    id: u64,
    started: Instant,
) -> Result<()> {
    let writer = (id % 2) as usize;
    let other = 1 - writer;
    let write_port = options.ports[writer];
    let read_port = options.ports[other];
    if options.mode == Mode::Traffic {
        emit(json!({
            "event": "traffic_begin",
            "id": id,
            "write_port": write_port,
            "read_port": read_port,
            "sha256": record.digest.hash,
            "size_bytes": record.digest.size_bytes,
            "begin_us": micros(started),
        }))?;
    }
    let write_start_us = micros(started);
    let mut cas_ack_us = 0;
    let mut action_ack_us = 0;
    if options.mode != Mode::Verify {
        routers[writer].write_blob(record).await?;
        cas_ack_us = micros(started);
        if options.mode != Mode::Restage {
            routers[writer].write_action(record).await?;
            action_ack_us = micros(started);
        }
    }

    if options.mode == Mode::Traffic {
        routers[other].verify(record).await?;
        let verified_us = micros(started);
        emit(json!({
            "event": "traffic_verified",
            "id": id,
            "write_port": write_port,
            "read_port": read_port,
            "sha256": record.digest.hash,
            "action_sha256": record.action.hash,
            "size_bytes": record.digest.size_bytes,
            "write_start_us": write_start_us,
            "cas_ack_us": cas_ack_us,
            "action_ack_us": action_ack_us,
            "verified_us": verified_us,
            "cas_us": cas_ack_us - write_start_us,
            "action_us": action_ack_us - cas_ack_us,
            "lookup_us": verified_us - action_ack_us,
        }))?;
    } else {
        let [a, b] = routers;
        tokio::try_join!(a.verify(record), b.verify(record))?;
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let result = match Command::from_env() {
        Ok(command) => match tokio::time::timeout(RUN_LIMIT, command.run()).await {
            Ok(result) => result,
            Err(_) => Err(failure("quorum growth probe exceeded its workload deadline").into()),
        },
        Err(err) => Err(err),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preflight_pages_visit_each_id_once_through_a_short_final_page() {
        let first = u64::MAX - 1024;
        let pages: Vec<_> = freshness_pages(first, 1025).collect();
        assert_eq!(pages.len(), 33);
        for (page, ids) in pages[..32].iter().enumerate() {
            let start = first + (page as u64) * 32;
            assert_eq!(*ids.start(), start);
            assert_eq!(*ids.end(), start + 31);
        }
        assert_eq!(pages[32], u64::MAX..=u64::MAX);
        assert_eq!(freshness_pages(1024, 4096).count(), 128);
    }

    #[test]
    fn dispatch_preserves_routed_cli_and_requires_exact_direct_arguments() {
        let pair = [
            "direct",
            "19101,19102,19103",
            "19201,19202,19203",
            "2",
            "0",
            "256",
        ];
        assert!(matches!(Command::parse(&pair).unwrap(), Command::Direct(_)));
        assert!(Command::parse(&pair[..5]).is_err());
        assert!(Command::parse(&[pair.as_slice(), &["extra"]].concat()).is_err());
        assert!(matches!(
            Command::parse(&["verify", "19000", "19001", "0", "256"]).unwrap(),
            Command::Routed(_)
        ));
    }

    #[test]
    fn guest_direct_requires_explicit_build_and_exact_arguments() {
        let args = ["guest-direct", "2", "1024", "2"];
        #[cfg(feature = "guest-lab")]
        {
            assert!(matches!(Command::parse(&args).unwrap(), Command::Direct(_)));
            assert!(Command::parse(&args[..3]).is_err());
            assert!(Command::parse(&["guest-direct", "2", "1024", "2", "19101"]).is_err());
            assert!(Command::parse(&["guest-direct", "257", "0", "1"]).is_err());
            assert!(Command::parse(&["guest-direct", "2", "0", "4097"]).is_err());
        }
        #[cfg(not(feature = "guest-lab"))]
        {
            let error = Command::parse(&args).err().unwrap();
            assert_eq!(error.to_string(), "guest-direct requires a guest-lab build");
        }
    }

    #[test]
    fn outage_accepts_only_two_distinct_numeric_router_ports() {
        assert!(matches!(
            Command::parse(&["outage", "18101", "18102"]).unwrap(),
            Command::Outage([18101, 18102])
        ));
        for args in [
            &["outage", "18101"][..],
            &["outage", "18101", "18102", "256"],
            &["outage", "18101", "018101"],
            &["outage", "0", "18102"],
            &["outage", "18101", "65536"],
            &["outage", "localhost:18101", "18102"],
        ] {
            assert!(Command::parse(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn restage_is_an_explicit_existing_cohort_operation() {
        let options = Options::parse(&["restage", "19000", "19001", "0", "160"]).unwrap();
        assert_eq!(options.mode, Mode::Restage);
        assert_eq!(options.mode.name(), "restage");
        assert_eq!((options.first, options.count), (0, 160));
        assert!(Options::parse(&["restage", "19000", "19000", "0", "1"]).is_err());
    }

    #[test]
    fn rejects_overflows_duplicate_ports_and_out_of_range_counts() {
        for args in [
            ["traffic", "19000", "19000", "0", "1"],
            ["verify", "0", "19001", "0", "1"],
            ["verify", "19000", "65536", "0", "1"],
            ["seed", "19000", "19001", "0", "0"],
            ["seed", "19000", "19001", "0", "4097"],
            ["seed", "19000", "19001", "18446744073709551615", "2"],
        ] {
            assert!(Options::parse(&args).is_err(), "{args:?}");
        }
        let options =
            Options::parse(&["verify", "19000", "19001", "18446744073709551615", "1"]).unwrap();
        assert_eq!(options.first, u64::MAX);
    }
}
