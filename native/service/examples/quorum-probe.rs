//! Black-box REAPI oracle for a loopback quorum lab.
//!
//! quorum-probe seed|verify|action-hit|action-miss|unavailable|missing|read-only|owner-outage PORT FIRST COUNT
//! quorum-probe endpoint|endpoint-mid-read PORT CONTROL_PORT
//! quorum-probe race ROUTER_PORT SECOND_PORT COUNT
//! quorum-probe owner-audit|owner-absent OWNER_PORT FIRST COUNT
//!
//! action-miss requires GetActionResult itself to return NOT_FOUND. It makes
//! no statement about whether the original outputs remain in the CAS.
//!
//! Use the same primary ID range for seed, verify and read-only. Give
//! unavailable a fresh, disjoint primary range. After recovery run missing
//! on that range and on the read-only companion range reported in JSON.
//! A refused RPC does not establish durable absence. The caller controls
//! the faults and runs the post-recovery checks against the serving router.
#![forbid(unsafe_code)]

#[path = "quorum-probe/client.rs"]
mod client;
#[path = "quorum-probe/corpus.rs"]
mod corpus;
#[path = "quorum-probe/failover.rs"]
mod failover;
#[path = "quorum-probe/mid_read.rs"]
mod mid_read;
#[path = "quorum-probe/race.rs"]
mod race;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use client::{Client, RETRYABLE, Visibility, expect_error};
use corpus::{MAX_COUNT, MAX_ID, REFUSAL_BASE, Record};
use serde_json::{Value, json};
use std::{
    env,
    error::Error,
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};
use tokio::time::timeout;
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const USAGE: &str = "usage: quorum-probe seed|verify|action-hit|action-miss|unavailable|missing|read-only|owner-outage PORT FIRST COUNT\n       quorum-probe endpoint|endpoint-mid-read PORT CONTROL_PORT\n       quorum-probe race ROUTER_PORT SECOND_PORT COUNT\n       quorum-probe owner-audit|owner-absent OWNER_PORT FIRST COUNT";
const PHASE: Duration = Duration::from_secs(240);

fn failure(message: impl Into<String>) -> io::Error {
    io::Error::other(message.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Seed,
    Verify,
    ActionHit,
    ActionMiss,
    Unavailable,
    Missing,
    ReadOnly,
    OwnerOutage,
    OwnerAudit,
    OwnerAbsent,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Seed => "seed",
            Self::Verify => "verify",
            Self::ActionHit => "action-hit",
            Self::ActionMiss => "action-miss",
            Self::Unavailable => "unavailable",
            Self::Missing => "missing",
            Self::ReadOnly => "read-only",
            Self::OwnerOutage => "owner-outage",
            Self::OwnerAudit => "owner-audit",
            Self::OwnerAbsent => "owner-absent",
        }
    }
}

#[derive(Debug)]
struct Options {
    mode: Mode,
    port: u16,
    first: u64,
    count: u64,
}

impl Options {
    fn parse([mode, port, first, count]: [&str; 4]) -> Result<Self> {
        let mode = match mode {
            "seed" => Mode::Seed,
            "verify" => Mode::Verify,
            "action-hit" => Mode::ActionHit,
            "action-miss" => Mode::ActionMiss,
            "unavailable" => Mode::Unavailable,
            "missing" => Mode::Missing,
            "read-only" => Mode::ReadOnly,
            "owner-outage" => Mode::OwnerOutage,
            "owner-audit" => Mode::OwnerAudit,
            "owner-absent" => Mode::OwnerAbsent,
            _ => return Err(USAGE.into()),
        };
        let port = port_number(port)?;
        let first =
            number(first).ok_or_else(|| failure("FIRST must be a nonnegative decimal integer"))?;
        let count = count_number(count)?;
        let last = first
            .checked_add(count - 1)
            .ok_or_else(|| failure("record range overflow"))?;
        let max = if matches!(mode, Mode::Missing | Mode::OwnerAudit | Mode::OwnerAbsent) {
            MAX_ID
        } else {
            REFUSAL_BASE - 1
        };
        if last > max {
            return Err(failure(format!("record range ends above {max}")).into());
        }
        Ok(Self {
            mode,
            port,
            first,
            count,
        })
    }
}

enum Command {
    Range(Options),
    Race(race::Options),
    Endpoint {
        port: u16,
        control: u16,
        mid_read: bool,
    },
}

impl Command {
    fn parse(args: [&str; 4]) -> Result<Self> {
        if let ["race", first, second, count] = args {
            Ok(Self::Race(race::Options::parse(first, second, count)?))
        } else {
            Ok(Self::Range(Options::parse(args)?))
        }
    }

    fn from_env() -> Result<Self> {
        let mut args = env::args_os().skip(1);
        let [Some(mode), Some(port), Some(first), count, None] =
            std::array::from_fn(|_| args.next())
        else {
            return Err(USAGE.into());
        };
        let [Some(mode), Some(port), Some(first)] = [mode.to_str(), port.to_str(), first.to_str()]
        else {
            return Err(USAGE.into());
        };
        match (mode, count.as_deref()) {
            ("endpoint" | "endpoint-mid-read", None) => Ok(Self::Endpoint {
                mid_read: mode == "endpoint-mid-read",
                port: port_number(port)?,
                control: port_number(first)?,
            }),
            (_, Some(count)) => Self::parse([mode, port, first, count.to_str().ok_or(USAGE)?]),
            _ => Err(USAGE.into()),
        }
    }
}

fn number(text: &str) -> Option<u64> {
    if text.is_empty() || text.len() > 20 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn port_number(text: &str) -> Result<u16> {
    number(text)
        .and_then(|value| u16::try_from(value).ok())
        .filter(|&value| value != 0)
        .ok_or_else(|| failure("router ports must be in 1..=65535").into())
}

fn count_number(text: &str) -> Result<u64> {
    number(text)
        .filter(|value| (1..=MAX_COUNT).contains(value))
        .ok_or_else(|| failure(format!("COUNT must be in 1..={MAX_COUNT}")).into())
}

#[derive(Default)]
struct Evidence {
    verified_bytes: u64,
    verified_records: u64,
    missing_records: u64,
    refused_blob_writes: u64,
    refused_action_updates: u64,
    refused_action_reads: u64,
    retryable_presence_probes: u64,
}

fn check_action(
    label: &str,
    actual: std::result::Result<api::ActionResult, tonic::Status>,
    expected: &api::ActionResult,
) -> Result<()> {
    if &actual? != expected {
        return Err(failure(format!("{label} returned a different action result")).into());
    }
    Ok(())
}

async fn check_record(
    client: &mut Client,
    id: u64,
    mode: Mode,
    evidence: &mut Evidence,
) -> Result<()> {
    let record = Record::new(id);
    let result = record.result(false);
    match mode {
        Mode::Seed => {
            client.write_blobs(&record, false).await?;
            let before = record.result(true);
            check_action(
                "initial action update",
                client.update(&record.action, &before).await?,
                &before,
            )?;
            check_action(
                "initial action lookup",
                client.action(&record.action).await?,
                &before,
            )?;
            check_action(
                "replacement action update",
                client.update(&record.action, &result).await?,
                &result,
            )?;
        }
        Mode::Missing | Mode::OwnerAbsent | Mode::ActionMiss => {
            if mode != Mode::ActionMiss {
                client.check_blobs(&record, Visibility::Absent).await?;
            }
            expect_error(
                "GetActionResult",
                client.action(&record.action).await?,
                &[Code::NotFound],
            )?;
            evidence.missing_records += 1;
            return Ok(());
        }
        Mode::Unavailable => {
            const RETRY: &[Code] = &[Code::Unavailable, Code::DeadlineExceeded];
            client.write_blobs(&record, true).await?;
            expect_error(
                "UpdateActionResult",
                client.update(&record.action, &result).await?,
                RETRY,
            )?;
            expect_error(
                "GetActionResult",
                client.action(&record.action).await?,
                RETRY,
            )?;
            evidence.refused_blob_writes += 3;
            evidence.refused_action_updates += 1;
            evidence.refused_action_reads += 1;
            return Ok(());
        }
        Mode::OwnerOutage => {
            expect_error(
                "GetActionResult during total owner outage",
                client.action(&record.action).await?,
                RETRYABLE,
            )?;
            let companion = Record::new(REFUSAL_BASE + id);
            client
                .check_owner_outage(&record, &companion.stdout)
                .await?;
            client.write_blobs(&record, true).await?;
            expect_error(
                "overwrite of committed action during total owner outage",
                client.update(&record.action, &record.result(true)).await?,
                RETRYABLE,
            )?;
            evidence.refused_blob_writes += 3;
            evidence.refused_action_updates += 1;
            evidence.refused_action_reads += 1;
            // One missing-blob lookup and three exact upload queries.
            evidence.retryable_presence_probes += 4;
            return Ok(());
        }
        Mode::Verify | Mode::ActionHit | Mode::ReadOnly | Mode::OwnerAudit => (),
    }

    let visibility = if mode == Mode::ReadOnly {
        Visibility::Degraded
    } else {
        Visibility::Present
    };
    if mode != Mode::OwnerAudit {
        check_action(
            "final action lookup",
            client.action(&record.action).await?,
            &result,
        )?;
    }
    if mode == Mode::ActionHit {
        // Keep the measured request window free of client CAS calls.
        evidence.verified_records += 1;
        return Ok(());
    }
    evidence.retryable_presence_probes += client.check_blobs(&record, visibility).await?;
    if mode == Mode::OwnerAudit {
        expect_error(
            "owner GetActionResult",
            client.action(&record.action).await?,
            &[Code::NotFound],
        )?;
    }
    evidence.verified_records += 1;
    evidence.verified_bytes += record
        .blobs()
        .iter()
        .map(|blob| blob.data.len() as u64)
        .sum::<u64>();

    if mode == Mode::ReadOnly {
        let fresh = Record::new(REFUSAL_BASE + id);
        client.write_blobs(&fresh, true).await?;
        // The new action's dependencies cannot have been fully published.
        // The authority may either reject that closure or refuse admission.
        expect_error(
            "new UpdateActionResult during owner loss",
            client.update(&fresh.action, &fresh.result(false)).await?,
            &[
                Code::FailedPrecondition,
                Code::Unavailable,
                Code::DeadlineExceeded,
            ],
        )?;
        evidence.refused_blob_writes += 3;
        evidence.refused_action_updates += 1;
    }
    Ok(())
}

async fn run(options: Options) -> Result<Value> {
    let mut client = Client::connect(options.port).await?;
    let owner_identity = if matches!(options.mode, Mode::OwnerAudit | Mode::OwnerAbsent) {
        Some(client.pin_owner().await?)
    } else {
        None
    };
    if matches!(options.mode, Mode::Unavailable | Mode::OwnerOutage) {
        client.capabilities().await?;
    }
    let mut evidence = Evidence::default();
    for id in options.first..options.first + options.count {
        check_record(&mut client, id, options.mode, &mut evidence)
            .await
            .map_err(|error| failure(format!("{} record {id}: {error}", options.mode.name())))?;
    }
    if matches!(options.mode, Mode::Unavailable | Mode::OwnerOutage) {
        client.capabilities().await?;
    }
    if let Some(owner_identity) = owner_identity {
        let mut report = json!({
            "schema": "forge-quorum-probe-v1",
            "mode": options.mode.name(),
            "port": options.port,
            "owner_identity": owner_identity,
            "first": options.first,
            "count": options.count,
            "verified_records": evidence.verified_records,
            "verified_blobs": 3 * evidence.verified_records,
            "verified_bytes": evidence.verified_bytes,
            "missing_actions": evidence.verified_records + evidence.missing_records,
        });
        if options.mode == Mode::OwnerAbsent {
            report["missing_blobs"] = json!(3 * evidence.missing_records);
        }
        return Ok(report);
    }
    let refused_first = match options.mode {
        Mode::Unavailable | Mode::OwnerOutage => Some(options.first),
        Mode::ReadOnly => Some(REFUSAL_BASE + options.first),
        _ => None,
    };
    Ok(json!({
        "schema": "forge-quorum-probe-v1",
        "mode": options.mode.name(),
        "port": options.port,
        "first": options.first,
        "count": options.count,
        "verified_records": evidence.verified_records,
        "verified_bytes": evidence.verified_bytes,
        "missing_records": evidence.missing_records,
        "refused_first": refused_first,
        "refused_blob_writes": evidence.refused_blob_writes,
        "refused_action_updates": evidence.refused_action_updates,
        "refused_action_reads": evidence.refused_action_reads,
        "retryable_presence_probes": evidence.retryable_presence_probes,
    }))
}

async fn execute() -> Result<()> {
    let command = Command::from_env()?;
    let report = timeout(PHASE, async {
        match command {
            Command::Range(options) => run(options).await,
            Command::Race(options) => race::run(options).await,
            Command::Endpoint {
                port,
                control,
                mid_read: false,
            } => failover::run(port, control).await,
            Command::Endpoint {
                port,
                control,
                mid_read: true,
            } => mid_read::mid_read(port, control).await,
        }
    })
    .await
    .map_err(|_| failure("probe phase exceeded its deadline"))??;
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match execute().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("quorum-probe: {error}");
            ExitCode::FAILURE
        }
    }
}

#[path = "quorum-probe/tests.rs"]
#[cfg(test)]
mod tests;
