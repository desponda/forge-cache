//! Validate four completed build-cost.sh receipts supplied in ABBA order.
//! Sum active build windows from distinct reported boots and one toolset.
//! Device counters remain observations supplied by each producer.

#![forbid(unsafe_code)]

use serde_json::{Map, Value, json};
use std::{
    env,
    io::{self, Read, Write},
    path::Path,
    process::ExitCode,
};

#[path = "disk-deltas/saved.rs"]
mod saved;

const USAGE: &str = "usage: build-pair FIRST.jsonl SECOND.jsonl THIRD.jsonl FOURTH.jsonl";
const BUILD_SCHEMA: &str = "forge-bazel-build-cost-v2";
const REPORT_LIMIT: usize = 8192;
const ROW_LIMIT: usize = 2048;
const METRICS: [&str; 7] = [
    "reads",
    "writes",
    "read_bytes",
    "write_bytes",
    "flushes",
    "busy_ms",
    "weighted_ms",
];
const PHASES: [(&str, u64, u64, u64); 5] = [
    ("control", 0, 64, 0),
    ("cold", 0, 64, 16_777_216),
    ("warm", 64, 0, 0),
    ("edit", 48, 16, 4_194_304),
    ("reopen", 64, 0, 0),
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Arm {
    One,
    Three,
}

impl Arm {
    fn read(value: &Value) -> io::Result<Self> {
        match value.as_str() {
            Some("one") => Ok(Self::One),
            Some("three") => Ok(Self::Three),
            _ => Err(invalid("expected one or three arm")),
        }
    }
}

#[derive(PartialEq, Eq)]
struct Window {
    elapsed_ms: u64,
    delta: [Option<u64>; METRICS.len()],
}

struct Report {
    arm: Arm,
    identity: Identity,
    original: String,
    edited: String,
    windows: Vec<Window>,
}

#[derive(PartialEq, Eq)]
struct Identity {
    boot: String,
    toolset: String,
}

impl Identity {
    fn read(row: &Value) -> io::Result<Self> {
        let boot = row["boot_id"]
            .as_str()
            .filter(|text| {
                text.len() == 36
                    && text.bytes().enumerate().all(|(i, byte)| {
                        if matches!(i, 8 | 13 | 18 | 23) {
                            byte == b'-'
                        } else {
                            hex_digit(byte)
                        }
                    })
            })
            .ok_or_else(|| invalid("expected a lowercase Linux boot UUID"))?;
        Ok(Self {
            boot: boot.to_owned(),
            toolset: fingerprint(&row["toolset_sha256"], "toolset")?.to_owned(),
        })
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn hex_digit(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}

fn fingerprint<'a>(value: &'a Value, field: &str) -> io::Result<&'a str> {
    value
        .as_str()
        .filter(|text| text.len() == 64 && text.bytes().all(hex_digit))
        .ok_or_else(|| invalid(format!("expected a lowercase {field} SHA-256")))
}

fn object<'a>(value: &'a Value, keys: &[&str]) -> io::Result<&'a Map<String, Value>> {
    value
        .as_object()
        .filter(|fields| fields.len() == keys.len() && keys.iter().all(|k| fields.contains_key(*k)))
        .ok_or_else(|| invalid(format!("expected exactly the fields {}", keys.join(", "))))
}

fn row(text: &str) -> io::Result<Value> {
    if text.len() > ROW_LIMIT {
        return Err(invalid("receipt row exceeds 2048 bytes"));
    }
    let value: Value = serde_json::from_str(text)?;
    // serde_json::Value keeps the last occurrence of a repeated object key.
    // Count keys in the already validated JSON, including escaped spellings.
    let mut bytes = text.bytes().peekable();
    let mut keys = 0;
    while let Some(byte) = bytes.next() {
        if byte != b'"' {
            continue;
        }
        while let Some(byte) = bytes.next() {
            match byte {
                b'\\' => {
                    bytes.next();
                }
                b'"' => break,
                _ => {}
            }
        }
        while bytes.peek().is_some_and(u8::is_ascii_whitespace) {
            bytes.next();
        }
        keys += usize::from(bytes.peek() == Some(&b':'));
    }
    fn count(value: &Value) -> usize {
        match value {
            Value::Object(fields) => fields.len() + fields.values().map(count).sum::<usize>(),
            Value::Array(items) => items.iter().map(count).sum(),
            _ => 0,
        }
    }
    if keys != count(&value) {
        return Err(invalid("duplicate receipt field"));
    }
    Ok(value)
}

fn decimal(value: &Value) -> io::Result<u64> {
    let text = value
        .as_str()
        .ok_or_else(|| invalid("expected a decimal counter string"))?;
    let number: u64 = text
        .parse()
        .map_err(|_| invalid("invalid device counter"))?;
    if number.to_string() != text {
        return Err(invalid("noncanonical device counter"));
    }
    Ok(number)
}

fn disk(value: &Value) -> io::Result<[Option<u64>; METRICS.len()]> {
    object(
        value,
        &["schema", "verified_builds", "delta", "per_verified_build"],
    )?;
    if value["schema"] != "forge-disk-window-v1" || value["verified_builds"] != "1" {
        return Err(invalid(
            "expected a disk-window receipt for one verified build",
        ));
    }
    let deltas = object(&value["delta"], &METRICS)?;
    let ratios = object(&value["per_verified_build"], &METRICS)?;
    let mut counters = [None; METRICS.len()];
    for (index, name) in METRICS.into_iter().enumerate() {
        let delta = &deltas[name];
        let ratio = &ratios[name];
        // disk-window emits null flush counts for older Linux stat widths.
        if name == "flushes" && delta.is_null() && ratio.is_null() {
            continue;
        }
        let number = decimal(delta)?;
        if matches!(name, "read_bytes" | "write_bytes") && number % 512 != 0 {
            return Err(invalid(format!("{name} must count whole 512-byte sectors")));
        }
        object(ratio, &["numerator", "denominator"])?;
        if ratio["numerator"] != *delta || ratio["denominator"] != "1" {
            return Err(invalid(format!(
                "inconsistent disk-window ratio for {name}"
            )));
        }
        counters[index] = Some(number);
    }
    Ok(counters)
}

fn parse(input: impl Read) -> io::Result<Report> {
    let mut text = String::new();
    input
        .take(REPORT_LIMIT as u64 + 1)
        .read_to_string(&mut text)?;
    if text.len() > REPORT_LIMIT || !text.ends_with('\n') || text.contains('\r') {
        return Err(invalid(
            "expected an LF-terminated receipt of at most 8192 bytes",
        ));
    }
    let mut rows = text.split_terminator('\n');
    let mut windows = Vec::with_capacity(PHASES.len());
    let mut fingerprints = Vec::with_capacity(PHASES.len());
    let mut arm = None;
    let mut identity = None;
    for (phase, hits, locals, new_bytes) in PHASES {
        let record = row(rows.next().ok_or_else(|| invalid("missing build phase"))?)?;
        object(
            &record,
            &[
                "schema",
                "arm",
                "boot_id",
                "toolset_sha256",
                "status",
                "phase",
                "elapsed_ms",
                "hits",
                "local_executions",
                "new_output_bytes",
                "artifacts_sha256",
                "disk",
            ],
        )?;
        let current = Arm::read(&record["arm"])?;
        let current_identity = Identity::read(&record)?;
        if identity
            .as_ref()
            .is_some_and(|prior| prior != &current_identity)
        {
            return Err(invalid("boot or toolset changed across build phases"));
        }
        identity = Some(current_identity);
        if arm.replace(current).is_some_and(|prior| prior != current)
            || record["schema"] != BUILD_SCHEMA
            || record["status"] != "verified"
            || record["phase"] != phase
            || record["hits"].as_u64() != Some(hits)
            || record["local_executions"].as_u64() != Some(locals)
            || record["new_output_bytes"].as_u64() != Some(new_bytes)
        {
            return Err(invalid(format!("invalid {phase} build receipt")));
        }
        let elapsed_ms = record["elapsed_ms"]
            .as_u64()
            .filter(|elapsed| *elapsed > 0)
            .ok_or_else(|| invalid("expected positive elapsed milliseconds"))?;
        let fingerprint = fingerprint(&record["artifacts_sha256"], "artifact")?;
        fingerprints.push(fingerprint.to_owned());
        windows.push(Window {
            elapsed_ms,
            delta: disk(&record["disk"])?,
        });
    }
    let passed = row(rows
        .next()
        .ok_or_else(|| invalid("missing passed receipt"))?)?;
    object(
        &passed,
        &[
            "schema",
            "arm",
            "status",
            "verified_builds",
            "boot_id",
            "toolset_sha256",
        ],
    )?;
    let arm = arm.ok_or_else(|| invalid("missing arm"))?;
    let identity = identity.ok_or_else(|| invalid("missing run identity"))?;
    if rows.next().is_some()
        || passed["schema"] != BUILD_SCHEMA
        || passed["status"] != "passed"
        || Arm::read(&passed["arm"])? != arm
        || Identity::read(&passed)? != identity
        || passed["verified_builds"].as_u64() != Some(PHASES.len() as u64)
    {
        return Err(invalid(
            "expected exactly one final passed receipt for five builds",
        ));
    }
    let [control, cold, warm, edited, reopen]: [String; 5] = fingerprints
        .try_into()
        .map_err(|_| invalid("wrong fingerprint count"))?;
    if control != cold || cold != warm || edited != reopen || cold == edited {
        return Err(invalid(
            "artifact fingerprints differ from the phase sequence",
        ));
    }
    Ok(Report {
        arm,
        identity,
        original: cold,
        edited,
        windows,
    })
}

fn sum(first: &Report, second: &Report) -> Value {
    let mut phases = Map::new();
    for (index, &(phase, ..)) in PHASES.iter().enumerate().skip(1) {
        let a = &first.windows[index];
        let b = &second.windows[index];
        let elapsed = u128::from(a.elapsed_ms) + u128::from(b.elapsed_ms);
        let mut fields = Map::from_iter([
            ("verified_builds".into(), json!(2)),
            ("elapsed_ms".into(), json!(elapsed.to_string())),
        ]);
        for (slot, name) in METRICS.into_iter().enumerate() {
            let total = a.delta[slot]
                .zip(b.delta[slot])
                .map(|(a, b)| (u128::from(a) + u128::from(b)).to_string());
            fields.insert(name.into(), json!(total));
        }
        phases.insert(phase.into(), Value::Object(fields));
    }
    Value::Object(phases)
}

fn pair(reports: [Report; 4]) -> io::Result<Value> {
    let [a, b, c, d] = &reports;
    if a.arm == b.arm || b.arm != c.arm || a.arm != d.arm {
        return Err(invalid(
            "expected two one and two three receipts in ABBA order",
        ));
    }
    for (index, report) in reports.iter().enumerate() {
        if report.identity.toolset != a.identity.toolset {
            return Err(invalid("toolset differs across trials"));
        }
        if reports[..index]
            .iter()
            .any(|prior| prior.identity.boot == report.identity.boot)
        {
            return Err(invalid("duplicate boot across trials"));
        }
        if report.original != a.original || report.edited != a.edited {
            return Err(invalid("artifact fingerprints differ across trials"));
        }
        // Formatting, arm labels or a changed control row cannot make a
        // repeated set of active build measurements count as another trial.
        if reports[..index]
            .iter()
            .any(|prior| prior.windows[1..] == report.windows[1..])
        {
            return Err(invalid("duplicate active build measurements"));
        }
    }
    let (one, three) = if a.arm == Arm::One {
        (sum(a, d), sum(b, c))
    } else {
        (sum(b, c), sum(a, d))
    };
    Ok(json!({
        "schema": "forge-bazel-build-pair-v1",
        "arms": { "one": one, "three": three }
    }))
}

fn load(path: &Path) -> io::Result<Report> {
    let read = || {
        let file = saved::open(path, "expected a regular receipt file")?;
        parse(file)
    };
    read().map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))
}

fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(a), Some(b), Some(c), Some(d), None) = (
        args.next(),
        args.next(),
        args.next(),
        args.next(),
        args.next(),
    ) else {
        return Err(invalid(USAGE));
    };
    let summary = pair([
        load(Path::new(&a))?,
        load(Path::new(&b))?,
        load(Path::new(&c))?,
        load(Path::new(&d))?,
    ])?;
    writeln!(io::stdout().lock(), "{summary}")
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("build-pair: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(arm: &str, tag: u64, hashes: [char; 2], flushes: bool) -> Vec<Value> {
        let mut rows = Vec::new();
        let boot = format!("00000000-0000-4000-8000-{tag:012x}");
        let toolset = "e".repeat(64);
        // Keep the test oracle independent from PHASES and METRICS.
        let phases = [
            ("control", 0, 64, 0, hashes[0]),
            ("cold", 0, 64, 1 << 24, hashes[0]),
            ("warm", 64, 0, 0, hashes[0]),
            ("edit", 48, 16, 1 << 22, hashes[1]),
            ("reopen", 64, 0, 0, hashes[1]),
        ];
        for (index, (phase, hits, local, new_bytes, artifact)) in phases.into_iter().enumerate() {
            let sample = tag + index as u64;
            let measurements = [
                ("reads", Some(sample)),
                ("writes", Some(sample + 1)),
                ("read_bytes", Some(512 * sample)),
                ("write_bytes", Some(1024 * sample)),
                ("flushes", flushes.then_some(2 * sample)),
                ("busy_ms", Some(3 * sample)),
                ("weighted_ms", Some(4 * sample)),
            ];
            let delta: Map<_, _> = measurements
                .into_iter()
                .map(|(key, n)| (key.into(), json!(n.map(|n| n.to_string()))))
                .collect();
            let per_build: Map<_, _> = measurements
                .into_iter()
                .map(|(key, n)| {
                    let ratio = n.map(|n| json!({"numerator":n.to_string(),"denominator":"1"}));
                    (key.into(), json!(ratio))
                })
                .collect();
            rows.push(json!({
                "schema":"forge-bazel-build-cost-v2", "arm":arm, "status":"verified",
                "boot_id":boot, "toolset_sha256":toolset,
                "phase":phase, "elapsed_ms": 10 * sample, "hits":hits, "local_executions":local,
                "new_output_bytes":new_bytes, "artifacts_sha256":artifact.to_string().repeat(64),
                "disk":{
                    "schema":"forge-disk-window-v1", "verified_builds":"1",
                    "delta":delta, "per_verified_build":per_build
                }
            }));
        }
        rows.push(json!({
            "schema":"forge-bazel-build-cost-v2", "arm":arm, "status":"passed",
            "boot_id":boot, "toolset_sha256":toolset, "verified_builds":5
        }));
        rows
    }

    fn encode(rows: &[Value]) -> String {
        rows.iter().map(|r| format!("{r}\n")).collect()
    }

    fn parsed(arm: &str, tag: u64) -> Report {
        parse(encode(&receipt(arm, tag, ['a', 'b'], true)).as_bytes()).unwrap()
    }

    #[test]
    #[cfg(unix)]
    fn receipts_are_opened_in_nonblocking_mode() {
        use rustix::fs::{OFlags, fcntl_getfl};
        assert_eq!(
            saved::input_flags(),
            (OFlags::NONBLOCK | OFlags::NOFOLLOW).bits() as i32
        );
        let path = std::env::current_exe().unwrap();
        let file = saved::open(&path, "expected a regular receipt file").unwrap();
        assert!(fcntl_getfl(&file).unwrap().contains(OFlags::NONBLOCK));
    }

    #[test]
    fn published_receipts_reproduce_cold_and_edited_totals() {
        let report = pair([
            parse(&include_bytes!("build-pair/01-one.jsonl")[..]).unwrap(),
            parse(&include_bytes!("build-pair/02-three.jsonl")[..]).unwrap(),
            parse(&include_bytes!("build-pair/03-three.jsonl")[..]).unwrap(),
            parse(&include_bytes!("build-pair/04-one.jsonl")[..]).unwrap(),
        ])
        .unwrap();
        // Each total covers two cold and two edited builds. Divide by two
        // for the mean per cold + edit pair in BAZEL_BUILD_COST.md.
        for (arm, writes, bytes, flushes, busy) in [
            ("one", 4_347, 59_809_792, 1_094, 3_958),
            ("three", 13_802, 183_304_192, 3_012, 10_706),
        ] {
            let counts = &report["arms"][arm];
            let sum = |field: &str| {
                ["cold", "edit"]
                    .iter()
                    .map(|phase| {
                        counts[*phase][field]
                            .as_str()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap()
                    })
                    .sum::<u64>()
            };
            assert_eq!(sum("writes"), writes);
            assert_eq!(sum("write_bytes"), bytes);
            assert_eq!(sum("flushes"), flushes);
            assert_eq!(sum("busy_ms"), busy);
            for phase in ["warm", "reopen"] {
                assert_eq!(counts[phase]["write_bytes"], "0");
                assert_eq!(counts[phase]["writes"], "2");
                assert_eq!(counts[phase]["flushes"], "2");
            }
        }
    }

    #[test]
    fn sums_active_windows_in_either_abba_order() {
        let forward = pair([
            parsed("one", 10),
            parsed("three", 20),
            parsed("three", 30),
            parsed("one", 40),
        ])
        .unwrap();
        let reverse = pair([
            parsed("three", 20),
            parsed("one", 10),
            parsed("one", 40),
            parsed("three", 30),
        ])
        .unwrap();
        assert_eq!(forward, reverse);
        assert_eq!(forward["schema"], "forge-bazel-build-pair-v1");
        assert_eq!(
            forward["arms"]["one"]["cold"],
            json!({
                "verified_builds":2, "elapsed_ms":"520", "reads":"52", "writes":"54",
                "read_bytes":"26624", "write_bytes":"53248", "flushes":"104",
                "busy_ms":"156", "weighted_ms":"208"
            })
        );
        assert_eq!(forward["arms"]["three"]["reopen"]["elapsed_ms"], "580");
        assert_eq!(forward["arms"]["one"].as_object().unwrap().len(), 4);
        assert!(forward["arms"]["one"].get("control").is_none());
    }

    #[test]
    fn rejects_report_reuse_order_and_cross_arm_artifact_mismatch() {
        assert!(
            pair([
                parsed("one", 10),
                parsed("one", 20),
                parsed("three", 30),
                parsed("three", 40),
            ])
            .is_err()
        );
        let mut repeated = receipt("one", 10, ['a', 'b'], true);
        repeated[0]["elapsed_ms"] = json!(9000);
        for row in &mut repeated {
            row["boot_id"] = json!("00000000-0000-4000-8000-000000000028");
        }
        assert!(
            pair([
                parsed("one", 10),
                parsed("three", 20),
                parsed("three", 30),
                parse(encode(&repeated).as_bytes()).unwrap(),
            ])
            .is_err()
        );
        let wrong_bytes = receipt("three", 30, ['a', 'c'], true);
        assert!(
            pair([
                parsed("one", 10),
                parsed("three", 20),
                parse(encode(&wrong_bytes).as_bytes()).unwrap(),
                parsed("one", 40),
            ])
            .is_err()
        );
    }

    #[test]
    fn refuses_spliced_phases_even_with_identical_artifacts() {
        let original = receipt("one", 10, ['a', 'b'], true);
        let other_boot = receipt("one", 40, ['a', 'b'], true);
        for index in [1, 5] {
            let mut mixed = original.clone();
            mixed[index] = other_boot[index].clone();
            assert!(parse(encode(&mixed).as_bytes()).is_err());
        }
    }

    #[test]
    fn refuses_another_toolset_or_the_same_boot_with_different_measurements() {
        let compare = |last| {
            pair([
                parsed("one", 10),
                parsed("three", 20),
                parsed("three", 30),
                last,
            ])
        };
        for (key, value) in [
            ("boot_id", json!("00000000-0000-4000-8000-00000000000a")),
            ("toolset_sha256", json!("d".repeat(64))),
        ] {
            let mut other = receipt("one", 40, ['a', 'b'], true);
            for row in &mut other {
                row[key] = value.clone();
            }
            assert!(compare(parse(encode(&other).as_bytes()).unwrap()).is_err());
        }
    }

    #[test]
    fn refuses_incomplete_failed_or_malformed_rows() {
        let valid = receipt("one", 10, ['a', 'b'], true);
        for (index, pointer, bad) in [
            (0, "/hits", json!(1)),
            (0, "/hits", json!("0")),
            (0, "/boot_id", json!("00000000-0000-4000-8000-00000000000A")),
            (0, "/toolset_sha256", json!("e".repeat(63))),
            (1, "/elapsed_ms", json!(0)),
            (2, "/new_output_bytes", json!(1)),
            (3, "/status", json!("failed")),
            (4, "/artifacts_sha256", json!("a".repeat(64))),
            (5, "/verified_builds", json!(4)),
            (2, "/disk", Value::Null),
            (2, "/disk/verified_builds", json!("2")),
            (2, "/disk/delta/reads", json!("012")),
            (2, "/disk/delta/reads", json!(null)),
            (2, "/disk/per_verified_build/writes/numerator", json!("12")),
            (2, "/disk/per_verified_build/writes/denominator", json!(1)),
        ] {
            let mut rows = valid.clone();
            *rows[index].pointer_mut(pointer).unwrap() = bad;
            assert!(parse(encode(&rows).as_bytes()).is_err(), "{pointer}");
        }
        let mut unknown = valid.clone();
        unknown[0]["disk"]["delta"]["unknown"] = json!("0");
        assert!(parse(encode(&unknown).as_bytes()).is_err());
        let mut unknown = valid.clone();
        unknown[0]["extra"] = json!("0");
        assert!(parse(encode(&unknown).as_bytes()).is_err());
        let mut missing = valid.clone();
        missing[0].as_object_mut().unwrap().remove("hits");
        assert!(parse(encode(&missing).as_bytes()).is_err());
        assert!(parse(encode(&valid[..5]).as_bytes()).is_err());
        assert!(parse(format!("{}\n", encode(&valid)).as_bytes()).is_err());
        assert!(parse(encode(&valid).trim_end().as_bytes()).is_err());
        assert!(parse(io::repeat(b' ')).is_err());
        assert!(row(&" ".repeat(2049)).is_err());
    }

    #[test]
    fn rejects_repeated_field_even_when_one_key_is_escaped() {
        let valid = encode(&receipt("one", 10, ['a', 'b'], true));
        let duplicate = valid.replacen("\"hits\":0", r#""hi\u0074s":99,"hits":0"#, 1);
        assert_ne!(valid, duplicate);
        assert_eq!(
            parse(duplicate.as_bytes()).err().unwrap().to_string(),
            "duplicate receipt field"
        );
        let nested = valid.replacen("\"numerator\":", "\"numerator\":\"0\",\"numerator\":", 1);
        assert_ne!(valid, nested);
        assert_eq!(
            parse(nested.as_bytes()).err().unwrap().to_string(),
            "duplicate receipt field"
        );
    }

    #[test]
    fn keeps_wide_sums_exact_and_preserves_unobserved_flushes() {
        let mut first = receipt("one", 10, ['a', 'b'], false);
        for (label, pointer) in [
            ("delta", "/reads"),
            ("per_verified_build", "/reads/numerator"),
        ] {
            *first[1]["disk"][label].pointer_mut(pointer).unwrap() = json!(u64::MAX.to_string());
        }
        let report = sum(
            &parse(encode(&first).as_bytes()).unwrap(),
            &parsed("one", 40),
        );
        assert_eq!(report["cold"]["reads"], "18446744073709551656");
        assert!(report["cold"]["flushes"].is_null());
    }
}
