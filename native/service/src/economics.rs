//! Operator-supplied measurement windows. See docs/CACHE_COST.md for the
//! single-window and matched-comparison commands.
//!
//! Input `forge-economics-input-v1` has this shape:
//! ```json
//! {
//!   "schema": "forge-economics-input-v1",
//!   "window": {"start_unix_seconds": 0, "end_unix_seconds": 3600},
//!   "successful_builds": 8,
//!   "failed_attempts": 2,
//!   "currency": "USD",
//!   "spend_micros": {"cache_total": 2000000, "worker_total": 10000000,
//!                    "cache_repair": 400000, "cache_location": 100000},
//!   "bytes": {"logical_ingest": 1024, "unique_ingest": 256, "replicated_payload": 768,
//!             "device_written": 1536, "local_traffic": 1200, "cross_zone_traffic": 300},
//!   "avoided_compute": {"estimated_micros": 5000000, "covered_successful_builds": 4}
//! }
//! ```
//!
//! Use the same window and accounting scope for every input. Cache and worker
//! spend are disjoint actual costs. Optional repair and location amounts are
//! disjoint parts of the cache total. Unknown spend and byte counters may
//! be null or omitted. Omit an unknown estimate.
//! Unique ingest is a subset of logical ingest. Replicated payload counts
//! payload bytes across all copies, including the first, during the window.
//! Local and cross-zone traffic are disjoint measured buckets. Avoided
//! compute applies only to its named build cohort.
//!
//! Output `forge-economics-report-v1` carries exact integer inputs, checked
//! totals and exact ratios. A null ratio means an input is unknown or the
//! denominator is zero.
//! Text ratios are rounded to three decimal places.

use serde_json::{Map, Value, json};
use std::{
    fs::File,
    io::{self, Read, Write},
    num::NonZeroU64,
    path::Path,
};

use crate::json_fields;

mod comparison;
#[cfg(test)]
mod device_tests;
mod devices;
mod html;
use comparison::{Comparison, Scope};

const INPUT_LIMIT: u64 = 16 * 1024;
const INPUT_SCHEMA: &str = "forge-economics-input-v1";
const REPORT_SCHEMA: &str = "forge-economics-report-v1";
const USAGE: &str = "usage: forge-service economics PATH [--json|--html] or economics compare BASELINE CANDIDATE [--json|--html]";

enum Format {
    Text,
    Json,
    Html,
}

pub(crate) fn run(args: &[String]) -> Result<(), String> {
    let (args, format) = match args.split_last() {
        Some((flag, rest)) if flag == "--json" => (rest, Format::Json),
        Some((flag, rest)) if flag == "--html" => (rest, Format::Html),
        _ => (args, Format::Text),
    };
    let mut stdout = io::stdout().lock();
    match args {
        [verb, baseline, candidate]
            if verb == "compare" && !baseline.starts_with('-') && !candidate.starts_with('-') =>
        {
            let baseline =
                read_file(Path::new(baseline)).map_err(|error| format!("baseline: {error}"))?;
            let candidate =
                read_file(Path::new(candidate)).map_err(|error| format!("candidate: {error}"))?;
            let comparison = Comparison::new(&baseline, &candidate)?;
            match format {
                Format::Text => comparison.write_text(&mut stdout).map_err(output_error)?,
                Format::Json => write_json(&mut stdout, &comparison.json())?,
                Format::Html => comparison.write_html(&mut stdout).map_err(output_error)?,
            }
        }
        [path] if path != "compare" && !path.starts_with('-') => {
            let report = read_file(Path::new(path))?;
            match format {
                Format::Text => report.write_text(&mut stdout).map_err(output_error)?,
                Format::Json => write_json(&mut stdout, &report.json())?,
                Format::Html => {
                    html::write_report(&mut stdout, &report, None).map_err(output_error)?
                }
            }
        }
        _ => return Err(USAGE.into()),
    }
    stdout.flush().map_err(output_error)
}

fn write_json(out: &mut impl Write, report: &Value) -> Result<(), String> {
    serde_json::to_writer(&mut *out, report).map_err(output_error)?;
    writeln!(out).map_err(output_error)
}

fn output_error(error: impl std::fmt::Display) -> String {
    format!("cannot write economics report: {error}")
}

fn read_file(path: &Path) -> Result<Report, String> {
    let read_error = |error| format!("cannot read economics input: {error}");
    // Inspect the opened descriptor. A path check alone cannot prevent
    // waiting for a writer if a named pipe takes the place of the input.
    #[cfg(unix)]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
        File::from(
            open(path, flags, Mode::empty())
                .map_err(io::Error::from)
                .map_err(read_error)?,
        )
    };
    #[cfg(not(unix))]
    let file = File::open(path).map_err(read_error)?;
    if !file.metadata().map_err(read_error)?.is_file() {
        return Err("economics input must be a regular file".into());
    }
    read_report(file)
}

fn read_report(reader: impl Read) -> Result<Report, String> {
    let mut bytes = Vec::new();
    reader
        .take(INPUT_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("cannot read economics input: {error}"))?;
    if bytes.len() as u64 > INPUT_LIMIT {
        return Err("economics input exceeds 16 KiB".into());
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| "economics input must be UTF-8")?;
    let value =
        serde_json::from_str(text).map_err(|error| format!("invalid economics JSON: {error}"))?;
    json_fields::unique(text)?;
    Report::parse(&value)
}

struct Fields<'a>(&'a Map<String, Value>);

impl<'a> Fields<'a> {
    fn read(value: Option<&'a Value>, label: &str, keys: &[&str]) -> Result<Self, String> {
        let fields = value
            .and_then(Value::as_object)
            .ok_or_else(|| format!("{label} must be an object"))?;
        if fields.keys().any(|key| !keys.contains(&key.as_str())) {
            return Err(format!("unknown field in {label}"));
        }
        Ok(Self(fields))
    }

    fn integer(&self, key: &str) -> Result<u64, String> {
        self.optional_integer(key)?
            .ok_or_else(|| format!("missing {key}"))
    }

    fn optional_integer(&self, key: &str) -> Result<Option<u64>, String> {
        self.0
            .get(key)
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_u64()
                    .ok_or_else(|| format!("{key} must be a nonnegative integer"))
            })
            .transpose()
    }
}

struct Spend {
    cache: Option<u64>,
    worker: Option<u64>,
    repair: Option<u64>,
    location: Option<u64>,
    total: Option<u64>,
}

struct Bytes {
    logical: Option<u64>,
    unique: Option<u64>,
    replicated: Option<u64>,
    device: Option<u64>,
    local: Option<u64>,
    cross_zone: Option<u64>,
    traffic: Option<u64>,
}

struct Estimate {
    micros: u64,
    covered_successes: u64,
}

struct Report {
    start: u64,
    end: u64,
    duration_seconds: u64,
    successes: u64,
    failures: u64,
    attempts: u64,
    currency: String,
    scope: Option<Scope>,
    spend: Spend,
    bytes: Bytes,
    device_io: Option<devices::Devices>,
    estimate: Option<Estimate>,
}

fn add(left: u64, right: u64, label: &str) -> Result<u64, String> {
    left.checked_add(right)
        .ok_or_else(|| format!("{label} exceeds the integer range"))
}

fn known_sum(left: Option<u64>, right: Option<u64>, label: &str) -> Result<Option<u64>, String> {
    left.zip(right)
        .map(|(left, right)| add(left, right, label))
        .transpose()
}

impl Report {
    fn parse(value: &Value) -> Result<Self, String> {
        let root = Fields::read(
            Some(value),
            "input",
            &[
                "schema",
                "window",
                "successful_builds",
                "failed_attempts",
                "currency",
                "scope",
                "spend_micros",
                "bytes",
                "device_io",
                "avoided_compute",
            ],
        )?;
        if root.0.get("schema").and_then(Value::as_str) != Some(INPUT_SCHEMA) {
            return Err(format!("expected schema {INPUT_SCHEMA}"));
        }
        let currency = root
            .0
            .get("currency")
            .and_then(Value::as_str)
            .filter(|code| code.len() == 3 && code.bytes().all(|byte| byte.is_ascii_uppercase()))
            .ok_or("currency must be a three-letter uppercase code")?;
        let window = Fields::read(
            root.0.get("window"),
            "window",
            &["start_unix_seconds", "end_unix_seconds"],
        )?;
        let start = window.integer("start_unix_seconds")?;
        let end = window.integer("end_unix_seconds")?;
        let duration_seconds = end
            .checked_sub(start)
            .filter(|&seconds| seconds != 0)
            .ok_or("window end must follow its start")?;
        let successes = root.integer("successful_builds")?;
        let failures = root.integer("failed_attempts")?;
        let attempts = add(successes, failures, "build attempts")?;

        let fields = Fields::read(
            root.0.get("spend_micros"),
            "spend_micros",
            &[
                "cache_total",
                "worker_total",
                "cache_repair",
                "cache_location",
            ],
        )?;
        let cache = fields.optional_integer("cache_total")?;
        let worker = fields.optional_integer("worker_total")?;
        let repair = fields.optional_integer("cache_repair")?;
        let location = fields.optional_integer("cache_location")?;
        let known_breakdown = add(
            repair.unwrap_or(0),
            location.unwrap_or(0),
            "cache breakdown",
        )?;
        if cache.is_some_and(|cache| known_breakdown > cache) {
            return Err("repair and location spend exceed actual cache spend".into());
        }
        let spend = Spend {
            cache,
            worker,
            repair,
            location,
            total: known_sum(cache, worker, "actual spend")?,
        };

        let fields = Fields::read(
            root.0.get("bytes"),
            "bytes",
            &[
                "logical_ingest",
                "unique_ingest",
                "replicated_payload",
                "device_written",
                "local_traffic",
                "cross_zone_traffic",
            ],
        )?;
        let logical = fields.optional_integer("logical_ingest")?;
        let unique = fields.optional_integer("unique_ingest")?;
        if unique
            .zip(logical)
            .is_some_and(|(unique, logical)| unique > logical)
        {
            return Err("unique ingest exceeds logical ingest".into());
        }
        let local = fields.optional_integer("local_traffic")?;
        let cross_zone = fields.optional_integer("cross_zone_traffic")?;
        let bytes = Bytes {
            logical,
            unique,
            replicated: fields.optional_integer("replicated_payload")?,
            device: fields.optional_integer("device_written")?,
            local,
            cross_zone,
            traffic: known_sum(local, cross_zone, "traffic bytes")?,
        };

        let estimate = if let Some(value) = root.0.get("avoided_compute") {
            let fields = Fields::read(
                Some(value),
                "avoided_compute",
                &["estimated_micros", "covered_successful_builds"],
            )?;
            let covered_successes = fields.integer("covered_successful_builds")?;
            if covered_successes == 0 || covered_successes > successes {
                return Err(
                    "avoided compute needs at least one covered successful build within the window"
                        .into(),
                );
            }
            Some(Estimate {
                micros: fields.integer("estimated_micros")?,
                covered_successes,
            })
        } else {
            None
        };

        Ok(Self {
            start,
            end,
            duration_seconds,
            successes,
            failures,
            attempts,
            currency: currency.to_owned(),
            scope: root.0.get("scope").map(Scope::parse).transpose()?,
            spend,
            device_io: root
                .0
                .get("device_io")
                .filter(|v| !v.is_null())
                .map(|v| devices::Devices::parse(v, duration_seconds, bytes.device))
                .transpose()?,
            bytes,
            estimate,
        })
    }

    fn json(&self) -> Value {
        let spend = &self.spend;
        let bytes = &self.bytes;
        let mut report = json!({
            "schema": REPORT_SCHEMA,
            "window": {
                "start_unix_seconds": self.start, "end_unix_seconds": self.end,
                "duration_seconds": self.duration_seconds,
            },
            "successful_builds": self.successes,
            "failed_attempts": self.failures,
            "build_attempts": self.attempts,
            "currency": self.currency,
            "spend_micros": {
                "cache_total": spend.cache, "worker_total": spend.worker, "actual_total": spend.total,
                "cache_repair": spend.repair, "cache_location": spend.location,
            },
            "bytes": {
                "logical_ingest": bytes.logical, "unique_ingest": bytes.unique,
                "replicated_payload": bytes.replicated, "device_written": bytes.device,
                "local_traffic": bytes.local, "cross_zone_traffic": bytes.cross_zone,
                "total_traffic": bytes.traffic,
            },
            "ratios": {
                "failed_per_attempt": ratio(Some(self.failures), Some(self.attempts)),
                "cache_micros_per_success": ratio(spend.cache, Some(self.successes)),
                "actual_micros_per_success": ratio(spend.total, Some(self.successes)),
                "unique_per_logical": ratio(bytes.unique, bytes.logical),
                "replicated_per_unique": ratio(bytes.replicated, bytes.unique),
                "device_written_per_logical": ratio(bytes.device, bytes.logical),
                "cross_zone_per_total_traffic": ratio(bytes.cross_zone, bytes.traffic),
            },
            "avoided_compute": self.estimate.as_ref().map(|estimate| json!({
                "estimated_micros": estimate.micros,
                "covered_successful_builds": estimate.covered_successes,
                "coverage": ratio(Some(estimate.covered_successes), Some(self.successes)),
            })),
        });
        if let Some(devices) = &self.device_io {
            report["device_io"] = devices.json(self);
        }
        if let Some(scope) = &self.scope {
            report["scope"] = scope.json();
        }
        report
    }

    fn write_text(&self, out: &mut impl Write) -> io::Result<()> {
        let spend = &self.spend;
        let bytes = &self.bytes;
        writeln!(
            out,
            "Window {} to {} (Unix seconds, {} s)",
            self.start, self.end, self.duration_seconds
        )?;
        writeln!(
            out,
            "Builds  {} successful, {} failed, {} attempts",
            self.successes, self.failures, self.attempts
        )?;
        writeln!(
            out,
            "Actual spend ({} micros)  {} cache, {} worker, {} total",
            self.currency,
            amount_text(spend.cache),
            amount_text(spend.worker),
            amount_text(spend.total),
        )?;
        writeln!(
            out,
            "Included in cache  {} repair, {} location",
            amount_text(spend.repair),
            amount_text(spend.location),
        )?;
        writeln!(
            out,
            "Micros per successful build  {} cache, {} actual total",
            ratio_text(spend.cache, Some(self.successes)),
            ratio_text(spend.total, Some(self.successes)),
        )?;
        writeln!(
            out,
            "Payload bytes  {} logical ingest, {} unique ingest, {} replicated, {} device written",
            amount_text(bytes.logical),
            amount_text(bytes.unique),
            amount_text(bytes.replicated),
            amount_text(bytes.device),
        )?;
        writeln!(
            out,
            "Byte ratios  {} unique/logical, {} replicated/unique, {} device written/logical",
            ratio_text(bytes.unique, bytes.logical),
            ratio_text(bytes.replicated, bytes.unique),
            ratio_text(bytes.device, bytes.logical),
        )?;
        writeln!(
            out,
            "Traffic bytes  {} local, {} cross-zone, {} total ({} cross-zone share)",
            amount_text(bytes.local),
            amount_text(bytes.cross_zone),
            amount_text(bytes.traffic),
            ratio_text(bytes.cross_zone, bytes.traffic),
        )?;
        if let Some(devices) = &self.device_io {
            devices.write_text(self, out)?;
        }
        if let Some(estimate) = &self.estimate {
            writeln!(
                out,
                "Avoided compute estimate  {} micros for {} of {} successful builds",
                estimate.micros, estimate.covered_successes, self.successes,
            )
        } else {
            writeln!(out, "Avoided compute estimate  unknown")
        }
    }
}

fn ratio_parts(numerator: Option<u64>, denominator: Option<u64>) -> Option<(u64, NonZeroU64)> {
    Some((numerator?, NonZeroU64::new(denominator?)?))
}

fn ratio(numerator: Option<u64>, denominator: Option<u64>) -> Option<Value> {
    ratio_parts(numerator, denominator)
        .map(|(numerator, denominator)| json!({ "numerator": numerator, "denominator": denominator.get() }))
}

fn ratio_text(numerator: Option<u64>, denominator: Option<u64>) -> String {
    formatted_ratio(numerator, denominator).unwrap_or_else(|| "unknown".into())
}

fn formatted_ratio(numerator: Option<u64>, denominator: Option<u64>) -> Option<String> {
    let (numerator, denominator) = ratio_parts(numerator, denominator)?;
    let denominator = u128::from(denominator.get());
    let scaled = (u128::from(numerator) * 1000 + denominator / 2) / denominator;
    Some(format!("{}.{:03}", scaled / 1000, scaled % 1000))
}

fn amount_text(amount: Option<u64>) -> String {
    amount.map_or_else(|| "unknown".into(), |amount| amount.to_string())
}

#[cfg(test)]
#[path = "economics/tests.rs"]
mod tests;
