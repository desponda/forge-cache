//! Offline accounting for a single isolated guest trial.
//!
//! Run `guest-cost MANIFEST.json` or pipe a manifest into `guest-cost -`.
//! A valid manifest yields one JSON result on stdout. A validation error
//! exits unsuccessfully with a diagnostic on stderr and no result.
//! Each phase must cover the same interval on every device. Capture one
//! `disk-deltas BEFORE AFTER 0` JSON object per guest over that interval and
//! embed whole, successful `guest-load seed|verify` or `guest-load scale`
//! reports. Take disk snapshots on the same device and boot on both ends.
//! Establish fresh corpus and phase boundaries in the runner. The saved
//! deltas carry no snapshot timestamps, device IDs or boot IDs.
//!
//! Manifest schema (angle brackets stand for JSON values):
//! ```text
//! {"schema":"forge-guest-cost-input-v1","baseline":[<earlier seed report>],
//!  "phases":[{"phase":"cold-seed","kind":"seed","groups":1,
//!    "loads":[<seed report>],"devices":[
//!     {"guest":1,"role":"router","device":"vda","disk":<disk-deltas report>,
//!      "network":{"rx_bytes":2048,"tx_bytes":4096}},
//!     <owner records for guests 2, 3 and 4>]}]}
//! ```
//! Supply one device per numbered guest, with owners 2 through 1+3*groups.
//! Across phases, each recurring guest number must retain its device label,
//! including after a phase where the guest is absent. The label and role
//! describe the declared topology. Actual device identity and interval
//! alignment still require separate capture evidence.
//! `network` is optional or null. When present, supply phase byte deltas for
//! the guest's isolated experiment links, excluding loopback. Unknown network
//! or flush data makes the aggregate for that scope null. Zero remains zero.
//! Add the complete `guest-usage BEFORE AFTER` delta under `usage` with
//! its captured device guest `boot_id` to retain process counts separately.
//! A regressing VmHWM leaves both endpoints in the report and requires
//! `hwm_growth_kib: null`; that interval supplies no reliable peak.
//! To produce a scale comparison input, include one `scaleEvidence` bundle
//! on the matching single-load hits phase, with usage for every guest.
//! Aggregate RX and TX are endpoint accounting, which includes both ends
//! of internal links when both guests report. They are not host NIC counters.
//!
//! Phases are ordered. Set `baseline` to [] if there were no unmeasured seeds.
//! Baseline seed reports establish coverage but contribute no measured bytes.
//! A `seed` phase is fresh uploads only, with full three-copy replication.
//! A `hits` phase is verify-only on previously acknowledged ranges with no
//! concurrent growth, repair or writes. Repeated verifies count each visit.
//! A `mixed` phase permits concurrent/background work and either report mode,
//! including no client work. Mixed verifies do not count as stable hits.
//! All inputs refer to one router (port 19000) and one guest-load corpus.
//! Each load report must include positive elapsed time and ordered RPC
//! percentiles consistent with elapsed time and the batch count. The scaled
//! report must also include the completed RPC sample count, rates, and
//! internally consistent initial-group projections. Those projections
//! describe workload distribution under modulo placement.
//! Reject repeat seed ranges: acknowledgements for a retried/replayed range
//! cannot show which writes first introduced its bytes.
//!
//! Output gives owner and router block bytes separately, total guest block
//! bytes, and exact unique measured seed bytes counted once across replicas.
//! The three-copy logical reference for a seed phase is 3x unique input.
//! Block writes include the payload, metadata, filesystem and other I/O in
//! the window. The reference does not decompose those writes or imply
//! exactly that many physical data bytes. Mixed ratios include other work.
//! Hit phases retain observed writes even though there is no upload divisor.
//! The output does not measure host/device media writes or RAM-cache hits.
//! This guest lab shares a single physical host.
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../support/guest_evidence.rs"]
mod guest_evidence;
mod input;
#[cfg(test)]
mod tests;
mod usage;

use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    io::{self, Write},
    num::NonZeroU64,
    process::ExitCode,
};

use input::{byte_sum, invalid, label, number, require, text};

const USAGE: &str = "usage: guest-cost MANIFEST.json | guest-cost -";
const BLOB_BYTES: u64 = 128 << 10;
const BATCH_ITEMS: u64 = 16;
const MAX_ITEMS: u64 = 1 << 20;
const MAX_PHASES: usize = 32;
const MAX_LOADS: usize = 64;
const MAX_GROUPS: u64 = 4;
const REPLICAS: u64 = 3;

#[derive(Clone, Copy, Debug)]
struct Span {
    first: u64,
    last: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Seed,
    Verify,
}

#[derive(Debug)]
struct Load {
    mode: Mode,
    span: Span,
    count: u64,
    bytes: u64,
}

fn positive_metric(report: &Value, field: &str) -> io::Result<f64> {
    report[field]
        .as_f64()
        .filter(|value| value.is_finite() && *value > 0.0)
        .ok_or_else(|| invalid(format!("expected a positive finite {field}")))
}

fn check_rpc_timing(report: &Value, batches: u64, elapsed_ms: f64) -> io::Result<()> {
    let rpc = &report["rpcMs"];
    let p50 = positive_metric(rpc, "p50")?;
    let p95 = positive_metric(rpc, "p95")?;
    let p99 = positive_metric(rpc, "p99")?;
    let rank = |percentile: u64| (batches * percentile).div_ceil(100);
    require(
        p50 <= p95
            && p95 <= p99
            && p99 <= elapsed_ms
            && (rank(50) != rank(95) || p50 == p95)
            && (rank(95) != rank(99) || p95 == p99),
        "RPC percentiles disagree with order, sample ranks or elapsed time",
    )
}

fn check_scale_metrics(report: &Value, count: u64, elapsed_ms: f64) -> io::Result<()> {
    let seconds = elapsed_ms / 1000.0;
    for (field, total) in [
        ("itemsPerSecond", count),
        ("bytesPerSecond", count * BLOB_BYTES),
    ] {
        let expected = total as f64 / seconds;
        let reported = positive_metric(report, field)?;
        require(
            (reported / expected - 1.0).abs() <= 1e-12,
            "scaled workload rates disagree with completed totals and elapsed time",
        )?;
    }

    let distribution = &report["completedItemsByInitialGroup"];
    let four = input::list(distribution, "4", 4)?;
    let [a, b, c, d] = four else {
        return Err(invalid("expected four initial-group projections"));
    };
    let group_count = |value: &Value| {
        value
            .as_u64()
            .filter(|&value| value <= count)
            .ok_or_else(|| invalid("invalid initial-group item count"))
    };
    let (a, b, c, d) = (
        group_count(a)?,
        group_count(b)?,
        group_count(c)?,
        group_count(d)?,
    );
    require(
        distribution
            .as_object()
            .is_some_and(|fields| fields.len() == 3)
            && a + b + c + d == count
            && distribution["1"] == json!([count])
            && distribution["2"] == json!([a + c, b + d]),
        "scaled workload initial-group projections disagree",
    )
}

fn parse_load(report: &Value) -> io::Result<Load> {
    let mode = match text(report, "mode")? {
        "seed" => Mode::Seed,
        "verify" => Mode::Verify,
        _ => return Err(invalid("expected a seed or verify report")),
    };
    let first = number(report, "first")?;
    let count = number(report, "count")?;
    require((1..=MAX_ITEMS).contains(&count), "invalid guest-load count")?;
    let last = first
        .checked_add(count - 1)
        .ok_or_else(|| invalid("guest-load index range overflows u64"))?;
    let bytes = count * BLOB_BYTES;
    let batches = count.div_ceil(BATCH_ITEMS);
    require(
        number(report, "port")? == 19000
            && number(report, "blobBytes")? == BLOB_BYTES
            && number(report, "batchItems")? == BATCH_ITEMS
            && number(report, "totalBytes")? == bytes
            && number(report, "rpcCalls")? == batches,
        "guest-load router, payload or RPC counts differ from the workload",
    )?;
    let elapsed_ms = positive_metric(report, "elapsedMs")?;
    check_rpc_timing(report, batches, elapsed_ms)?;
    match text(report, "workload")? {
        "guest-load-v1" => {
            require(
                report["rpcMs"].get("samples").is_none()
                    && ["passed", "failures", "failedRpcCalls", "requestedCount"]
                        .iter()
                        .all(|field| report.get(field).is_none()),
                "unexpected scale fields in a serial guest-load report",
            )?;
        }
        "guest-load-scale-v1" => {
            require(
                report.as_object().is_some_and(|fields| fields.len() == 20)
                    && report["rpcMs"]
                        .as_object()
                        .is_some_and(|fields| fields.len() == 4)
                    && report["passed"] == true
                    && report["failures"].as_array().is_some_and(Vec::is_empty)
                    && number(report, "requestedCount")? == count
                    && number(report, "successfulRpcCalls")? == batches
                    && number(report, "failedRpcCalls")? == 0
                    && number(&report["rpcMs"], "samples")? == batches
                    && (1..=4).contains(&number(report, "clients")?),
                "incomplete or failed scaled guest-load report",
            )?;
            check_scale_metrics(report, count, elapsed_ms)?;
        }
        _ => return Err(invalid("unknown guest-load workload")),
    }
    Ok(Load {
        mode,
        span: Span { first, last },
        count,
        bytes,
    })
}

#[derive(Default)]
struct Corpus {
    spans: Vec<Span>,
}

impl Corpus {
    fn add_seed(&mut self, span: Span) -> io::Result<()> {
        let i = self.spans.partition_point(|prior| prior.last < span.first);
        require(
            self.spans.get(i).is_none_or(|next| next.first > span.last),
            "seed ranges overlap within the trial",
        )?;
        self.spans.insert(i, span);
        Ok(())
    }

    fn contains(&self, span: Span) -> bool {
        let start = self.spans.partition_point(|prior| prior.last < span.first);
        let mut next = span.first;
        for prior in &self.spans[start..] {
            if prior.first > next {
                break;
            }
            if prior.last >= span.last {
                return true;
            }
            next = prior.last + 1;
        }
        false
    }
}

#[derive(Clone, Copy, Debug)]
struct Network {
    rx_bytes: u64,
    tx_bytes: u64,
}

#[derive(Debug)]
struct Device<'a> {
    guest: u64,
    role: &'a str,
    device: &'a str,
    reads: u64,
    writes: u64,
    flushes: Option<u64>,
    network: Option<Network>,
    usage: Option<&'a Value>,
}

fn parse_device(record: &Value) -> io::Result<Device<'_>> {
    let guest = number(record, "guest")?;
    let role = text(record, "role")?;
    require(
        (guest == 1 && role == "router") || (guest >= 2 && role == "owner"),
        "guest number and device role disagree",
    )?;
    let device = label(record, "device")?;
    let disk = &record["disk"];
    require(
        disk.as_object().is_some_and(|fields| fields.len() == 5),
        "expected the five disk-deltas fields",
    )?;
    let reads = number(disk, "read_bytes")?;
    let writes = number(disk, "write_bytes")?;
    require(
        reads % 512 == 0
            && writes % 512 == 0
            && number(disk, "logical_bytes")? == 0
            && disk.get("write_amplification") == Some(&Value::Null),
        "expected aligned disk-deltas bytes with logical_bytes 0",
    )?;
    let flushes = match disk.get("flushes") {
        Some(Value::Null) => None,
        _ => Some(number(disk, "flushes")?),
    };
    let network = match record.get("network") {
        None | Some(Value::Null) => None,
        Some(net) => Some(Network {
            rx_bytes: number(net, "rx_bytes")?,
            tx_bytes: number(net, "tx_bytes")?,
        }),
    };
    let process = record.get("usage").filter(|value| !value.is_null());
    if let Some(process) = process {
        require(
            usage::boot_id(process)? == text(record, "boot_id")?,
            "device boot ID differs from its guest-usage delta",
        )?;
    }
    Ok(Device {
        guest,
        role,
        device,
        reads,
        writes,
        flushes,
        network,
        usage: process,
    })
}

fn ratio(writes: u64, unique: u64) -> Option<f64> {
    NonZeroU64::new(unique).map(|unique| writes as f64 / unique.get() as f64)
}

fn summarize_devices(devices: &[Device<'_>], unique: u64) -> io::Result<Value> {
    let sum = |field: fn(&Device<'_>) -> u64| byte_sum(devices.iter().map(field));
    let reads = sum(|d| d.reads)?;
    let writes = sum(|d| d.writes)?;
    let flushes = sum(|d| d.flushes.unwrap_or(0))?;
    let flush_guests = devices.iter().filter(|d| d.flushes.is_some()).count();
    let rx = sum(|d| d.network.map_or(0, |net| net.rx_bytes))?;
    let tx = sum(|d| d.network.map_or(0, |net| net.tx_bytes))?;
    let network_guests = devices.iter().filter(|d| d.network.is_some()).count();
    Ok(json!({
        "read_bytes": reads,
        "write_bytes": writes,
        "flushes": (flush_guests == devices.len()).then_some(flushes),
        "guests_with_flushes": flush_guests,
        "network": (network_guests == devices.len()).then(|| json!({"rx_bytes": rx, "tx_bytes": tx})),
        "guests_with_network": network_guests,
        "write_bytes_per_unique_seed_byte": ratio(writes, unique),
    }))
}

fn device_report(device: &Device<'_>) -> Value {
    let mut report = json!({
        "guest": device.guest,
        "role": device.role,
        "device": device.device,
        "read_bytes": device.reads,
        "write_bytes": device.writes,
        "flushes": device.flushes,
        "network": device.network.map(|net| json!({"rx_bytes": net.rx_bytes, "tx_bytes": net.tx_bytes})),
    });
    if let Some(process) = device.usage {
        report["usage"] = process.clone();
    }
    report
}

fn parse_loads(record: &Value, key: &str) -> io::Result<Vec<Load>> {
    input::list(record, key, MAX_LOADS)?
        .iter()
        .map(parse_load)
        .collect()
}

fn phase_report<'a>(
    phase: &'a Value,
    corpus: &mut Corpus,
    device_labels: &mut BTreeMap<u64, &'a str>,
) -> io::Result<Value> {
    let name = label(phase, "phase")?;
    let kind = text(phase, "kind")?;
    let groups = number(phase, "groups")?;
    require(
        (1..=MAX_GROUPS).contains(&groups),
        "expected 1 to 4 guest groups",
    )?;
    let loads = parse_loads(phase, "loads")?;
    require(
        match kind {
            "seed" => !loads.is_empty() && loads.iter().all(|load| load.mode == Mode::Seed),
            "hits" => !loads.is_empty() && loads.iter().all(|load| load.mode == Mode::Verify),
            "mixed" => true,
            _ => false,
        },
        "phase kind does not match its load reports",
    )?;
    for load in &loads {
        match load.mode {
            Mode::Seed => corpus.add_seed(load.span)?,
            Mode::Verify => require(
                corpus.contains(load.span),
                "verify range has no prior seed coverage",
            )?,
        }
    }
    let unique = byte_sum(
        loads
            .iter()
            .filter(|l| l.mode == Mode::Seed)
            .map(|l| l.bytes),
    )?;
    let verified_items = byte_sum(
        loads
            .iter()
            .filter(|l| l.mode == Mode::Verify)
            .map(|l| l.count),
    )?;
    let verified_bytes = byte_sum(
        loads
            .iter()
            .filter(|l| l.mode == Mode::Verify)
            .map(|l| l.bytes),
    )?;
    let guest_count = 1 + REPLICAS * groups;
    let mut devices: Vec<_> = input::list(phase, "devices", guest_count as usize)?
        .iter()
        .map(parse_device)
        .collect::<io::Result<_>>()?;
    devices.sort_unstable_by_key(|d| d.guest);
    require(
        devices.iter().map(|d| d.guest).eq(1..=guest_count),
        "expected one router device and every configured owner device",
    )?;
    for device in &devices {
        let previous = device_labels.entry(device.guest).or_insert(device.device);
        if *previous != device.device {
            return Err(invalid(format!(
                "device label changed for guest {} from {previous} to {}",
                device.guest, device.device,
            )));
        }
    }
    let scale = phase.get("scaleEvidence");
    if let Some(scale) = scale {
        let evidence = guest_evidence::Evidence::read(scale)?;
        require(
            kind == "hits"
                && evidence.owners == REPLICAS * groups
                && phase["loads"].as_array().is_some_and(
                    |rows| matches!(rows.as_slice(), [load] if load == &scale["verify"]),
                )
                && scale["verify"]["workload"] == "guest-load-scale-v1",
            "scale evidence must match the topology and sole verified hits load",
        )?;
        require(
            devices[0].usage.and_then(|v| v["boot_id"].as_str()) == Some(evidence.boot_id.as_str()),
            "router boot ID differs from scale evidence",
        )?;
        let mut boots = BTreeSet::new();
        for device in &devices {
            let usage = device
                .usage
                .ok_or_else(|| invalid("scale evidence requires every guest's usage delta"))?;
            require(
                boots.insert(usage::boot_id(usage)?),
                "guest boot ID reused within scale phase",
            )?;
        }
    }
    let three_copies = unique
        .checked_mul(REPLICAS)
        .ok_or_else(|| invalid("replica reference overflows u64"))?;
    let load_ranges: Vec<_> = loads
        .iter()
        .map(|l| {
            json!({
                "mode": if l.mode == Mode::Seed { "seed" } else { "verify" },
                "first": l.span.first,
                "count": l.count,
            })
        })
        .collect();

    let mut report = json!({
        "phase": name,
        "kind": kind,
        "groups": groups,
        "loads": load_ranges,
        "unique_seed_bytes": unique,
        "nominal_three_copy_payload_bytes": (kind == "seed").then_some(three_copies),
        "verified_items": verified_items,
        "verified_bytes": verified_bytes,
        "stable_hit_items": (kind == "hits").then_some(verified_items),
        "owners": summarize_devices(&devices[1..], unique)?,
        "router": summarize_devices(&devices[..1], unique)?,
        "all_guests": summarize_devices(&devices, unique)?,
        "devices": devices.iter().map(device_report).collect::<Vec<_>>(),
    });
    if let Some(scale) = scale {
        report["scaleEvidence"] = scale.clone();
    }
    Ok(report)
}

fn summarize(manifest: &Value) -> io::Result<Value> {
    require(
        manifest["schema"] == "forge-guest-cost-input-v1",
        "unknown input schema",
    )?;
    let baseline = parse_loads(manifest, "baseline")?;
    let mut corpus = Corpus::default();
    for load in &baseline {
        require(load.mode == Mode::Seed, "baseline requires seed reports")?;
        corpus.add_seed(load.span)?;
    }
    let phases = input::list(manifest, "phases", MAX_PHASES)?;
    require(!phases.is_empty(), "expected at least one phase")?;
    let mut names = BTreeSet::new();
    let mut device_labels = BTreeMap::new();
    let mut reports = Vec::with_capacity(phases.len());
    for phase in phases {
        let name = label(phase, "phase")?;
        require(names.insert(name), "duplicate phase name")?;
        let report = phase_report(phase, &mut corpus, &mut device_labels)
            .map_err(|error| invalid(format!("phase {name}: {error}")))?;
        reports.push(report);
    }
    require(
        reports
            .iter()
            .filter(|phase| phase.get("scaleEvidence").is_some())
            .count()
            <= 1,
        "expected at most one linked scale phase per manifest",
    )?;
    Ok(json!({"schema": "forge-guest-cost-v1", "phases": reports}))
}

fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        return Err(invalid(USAGE));
    };
    if path == "--help" {
        return writeln!(io::stdout().lock(), "{USAGE}");
    }
    let manifest = input::read(&path)?;
    let result = summarize(&manifest)?;
    writeln!(io::stdout().lock(), "{result}")
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("guest-cost: {error}");
            ExitCode::FAILURE
        }
    }
}
