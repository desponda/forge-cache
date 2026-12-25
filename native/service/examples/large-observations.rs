//! Validate captured serial and overlap envelope drills from large_cluster.
//! Run the ignored test individually on a disposable Linux volume with
//! --exact --ignored --nocapture --test-threads=1. Check its exit status and
//! retain the complete output as envelope.log or overlap.log.
//!
//! cargo run --locked --offline --manifest-path native/service/Cargo.toml \
//!   --example large-observations -- envelope envelope.log
//! cargo run --locked --offline --manifest-path native/service/Cargo.toml \
//!   --example large-observations -- overlap overlap.log
//! cargo run --locked --offline --manifest-path native/service/Cargo.toml \
//!   --example large-observations -- combined sequential-drills.log
//! cargo test --locked --offline --manifest-path native/service/Cargo.toml \
//!   --example large-observations
//!
//! The verifier checks consistency of the test receipts. The overlap receipt
//! carries an owner count, while serial read phases also carry distinct owner
//! roles and PIDs. Neither receipt is an independent owner identity attestation.

#![forbid(unsafe_code)]

use serde_json::{Value, json};
use std::{fs::File, io::Read, path::Path, process::ExitCode};

type Result<T> = std::result::Result<T, String>;

const LOG_LIMIT: u64 = 2 << 20;
const RECORD_LIMIT: usize = 8 << 10;
const OBJECT: u64 = 128 << 20;
const FRAME: u64 = 32 << 10;
const BOUNDARY: u64 = 16 << 20;
const SAMPLE_SCHEMA: &str = "forge-large-cluster-envelope-v1";
const RESULT_SCHEMA: &str = "forge-large-cluster-envelope-result-v1";
const OVERLAP_SCHEMA: &str = "forge-large-cluster-upload-overlap-v1";
const ROLES: [&str; 4] = ["router", "owner-0", "owner-1", "owner-2"];
const ENVELOPE_TEST: &str =
    "test envelope::large_cluster_observes_128_mib_process_and_scratch_envelope ... ";
const OVERLAP_TEST: &str = "test envelope::large_cluster_observes_overlapping_upload_scratch ... ";
const USAGE: &str = "usage: large-observations envelope|overlap|combined LOG";
const SERIAL: [&str; 6] = [
    SAMPLE_SCHEMA,
    SAMPLE_SCHEMA,
    SAMPLE_SCHEMA,
    SAMPLE_SCHEMA,
    SAMPLE_SCHEMA,
    RESULT_SCHEMA,
];

#[derive(Clone, Copy)]
enum Mode {
    Envelope,
    Overlap,
    Combined,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Envelope => "envelope",
            Self::Overlap => "overlap",
            Self::Combined => "combined",
        }
    }

    fn schemas(self, first: &str) -> &'static [&'static str] {
        match self {
            Self::Envelope => &SERIAL,
            Self::Overlap => &[OVERLAP_SCHEMA],
            Self::Combined if first == OVERLAP_SCHEMA => &[
                OVERLAP_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                RESULT_SCHEMA,
            ],
            Self::Combined => &[
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                SAMPLE_SCHEMA,
                RESULT_SCHEMA,
                OVERLAP_SCHEMA,
            ],
        }
    }
}

fn bounded_log(path: &Path) -> Result<Vec<u8>> {
    let metadata = path.metadata().map_err(|e| format!("inspect log: {e}"))?;
    if !metadata.is_file() || metadata.len() > LOG_LIMIT {
        return Err("expected a regular log file of at most 2 MiB".into());
    }
    let file = File::open(path).map_err(|e| format!("open log: {e}"))?;
    let metadata = file.metadata().map_err(|e| format!("inspect log: {e}"))?;
    if !metadata.is_file() || metadata.len() > LOG_LIMIT {
        return Err("expected a regular log file of at most 2 MiB".into());
    }
    let mut bytes = Vec::new();
    file.take(LOG_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("read log: {e}"))?;
    if bytes.len() as u64 > LOG_LIMIT {
        return Err("log exceeds 2 MiB".into());
    }
    Ok(bytes)
}

fn records(input: &[u8], mode: Mode) -> Result<Vec<Value>> {
    if input.len() as u64 > LOG_LIMIT {
        return Err("log exceeds 2 MiB".into());
    }
    let text = std::str::from_utf8(input).map_err(|e| format!("log is not UTF-8: {e}"))?;
    let count = mode.schemas("").len();
    let mut expected = None;
    let mut found = Vec::with_capacity(count);
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        let entry = line
            .strip_prefix(ENVELOPE_TEST)
            .or_else(|| line.strip_prefix(OVERLAP_TEST))
            .unwrap_or(line);
        if !entry.starts_with('{') {
            continue;
        }
        if entry.len() > RECORD_LIMIT {
            return Err(format!("line {} exceeds the JSON record limit", index + 1));
        }
        let value: Value = serde_json::from_str(entry)
            .map_err(|e| format!("invalid JSON on line {}: {e}", index + 1))?;
        let Some(schema) = value["schema"].as_str() else {
            continue;
        };
        if !schema.starts_with("forge-large-cluster-") {
            continue;
        }
        if expected
            .get_or_insert_with(|| mode.schemas(schema))
            .get(found.len())
            != Some(&schema)
        {
            return Err(format!(
                "unexpected large-cluster receipt on line {}: {schema}",
                index + 1
            ));
        }
        // The producer prints compact serde_json::Value records. Requiring
        // that encoding also rejects duplicate JSON keys lost by Value.
        if serde_json::to_string(&value).map_err(|error| error.to_string())? != entry {
            return Err(format!(
                "noncanonical or duplicate fields on line {}",
                index + 1
            ));
        }
        found.push(value);
    }
    if found.len() != count {
        return Err(format!(
            "expected {count} receipts in order, got {}",
            found.len()
        ));
    }
    Ok(found)
}

fn fields(value: &Value, expected: &[&str]) -> Result<()> {
    let map = value.as_object().ok_or("expected an object")?;
    if map.len() != expected.len() || expected.iter().any(|key| !map.contains_key(*key)) {
        return Err(format!(
            "expected exactly the fields {}",
            expected.join(", ")
        ));
    }
    Ok(())
}

fn number(value: &Value, field: &str) -> Result<u64> {
    value[field]
        .as_u64()
        .ok_or_else(|| format!("expected unsigned integer {field}"))
}

fn exact(value: &Value, field: &str, expected: u64) -> Result<()> {
    let actual = number(value, field)?;
    if actual != expected {
        return Err(format!("{field} must be {expected}, got {actual}"));
    }
    Ok(())
}

fn pid(value: &Value, field: &str) -> Result<u64> {
    let pid = number(value, field)?;
    if !(2..=u64::from(u32::MAX)).contains(&pid) {
        return Err(format!("invalid process ID in {field}"));
    }
    Ok(pid)
}

#[derive(Clone, Copy)]
struct Sample {
    rss: u64,
    hwm: u64,
    files: u64,
    logical: u64,
    allocated: u64,
}

impl Sample {
    fn read(value: &Value, max_files: u64, max_logical: u64) -> Result<Self> {
        fields(
            value,
            &[
                "rss_kib",
                "lifetime_hwm_kib",
                "scratch_files",
                "scratch_logical_bytes",
                "scratch_allocated_bytes",
            ],
        )?;
        let sample = Self {
            rss: number(value, "rss_kib")?,
            hwm: number(value, "lifetime_hwm_kib")?,
            files: number(value, "scratch_files")?,
            logical: number(value, "scratch_logical_bytes")?,
            allocated: number(value, "scratch_allocated_bytes")?,
        };
        if sample.rss > sample.hwm || sample.hwm == 0 {
            return Err("invalid process RSS and lifetime high-water mark".into());
        }
        if sample.files > max_files
            || sample.logical > max_logical
            || (sample.files == 0 && (sample.logical != 0 || sample.allocated != 0))
            || !sample.allocated.is_multiple_of(512)
        {
            return Err("invalid scratch inode count, logical length or allocated blocks".into());
        }
        Ok(sample)
    }

    fn covers(self, other: Self) -> bool {
        self.rss >= other.rss
            && self.hwm >= other.hwm
            && self.files >= other.files
            && self.logical >= other.logical
            && self.allocated >= other.allocated
    }
}

fn phase(value: &Value, name: &str, roles: &[&str], held: Option<u64>) -> Result<Vec<u64>> {
    fields(
        value,
        &[
            "schema",
            "phase",
            "object_bytes",
            "samples_per_process",
            "verified_held_router_scratch_bytes",
            "processes",
        ],
    )?;
    if value["phase"].as_str() != Some(name) {
        return Err(format!("expected phase {name}"));
    }
    exact(value, "object_bytes", OBJECT)?;
    let minimum_samples = if held.is_some() { 3 } else { 2 };
    if !(minimum_samples..=1600).contains(&number(value, "samples_per_process")?) {
        return Err(format!("invalid sample count in {name}"));
    }
    let witness = &value["verified_held_router_scratch_bytes"];
    if witness != &json!(held) {
        return Err(format!("invalid gated scratch witness in {name}"));
    }
    let processes = value["processes"]
        .as_array()
        .ok_or("missing process rows")?;
    if processes.len() != roles.len() {
        return Err(format!("incorrect process count in {name}"));
    }
    let mut seen = Vec::with_capacity(roles.len());
    for (row, role) in processes.iter().zip(roles) {
        let identity = (|| -> Result<u64> {
            fields(row, &["role", "pid", "before", "after", "sample_maxima"])?;
            if row["role"].as_str() != Some(*role) {
                return Err(format!("expected process role {role}"));
            }
            let pid = pid(row, "pid")?;
            let max_files = u64::from(name == "routed_upload" || *role == "router");
            let read = |key: &str| Sample::read(&row[key], max_files, max_files * OBJECT);
            let before = read("before")?;
            let after = read("after")?;
            let maxima = read("sample_maxima")?;
            // Procfs can report a larger VmHWM mid-phase than at its final
            // sample. Only require the sampled maxima to cover the snapshots.
            if before.files != 0 || !maxima.covers(before) || !maxima.covers(after) {
                return Err("sample maxima or starting scratch state contradict snapshots".into());
            }
            if *role == "router" && held.is_some_and(|bytes| maxima.logical < bytes) {
                return Err("router sample maxima omit the gated upload witness".into());
            }
            Ok(pid)
        })()
        .map_err(|error| format!("{name} {role}: {error}"))?;
        if seen.contains(&identity) {
            return Err(format!("duplicate process identity in {name}"));
        }
        seen.push(identity);
    }
    Ok(seen)
}

fn verify_envelope(records: &[Value]) -> Result<()> {
    let upload = phase(&records[0], "routed_upload", &ROLES, Some(OBJECT - FRAME))?;
    let reopened = phase(&records[1], "reopened_routed_read", &ROLES, None)?;
    if reopened.iter().any(|new| upload.contains(new)) {
        return Err("ambiguous reopen evidence: a reopened PID appears in the old cohort".into());
    }
    for (i, role) in ROLES[1..].iter().enumerate() {
        let direct = phase(&records[i + 2], "reopened_direct_read", &[*role], None)?;
        if direct[0] != reopened[i + 1] {
            return Err(format!(
                "direct read for {role} does not match its reopened process"
            ));
        }
    }
    let result = &records[5];
    fields(
        result,
        &[
            "schema",
            "acknowledged_bytes",
            "verified_routed_bytes",
            "verified_direct_owners",
            "verified_direct_bytes",
            "strict_reopen",
        ],
    )?;
    exact(result, "acknowledged_bytes", OBJECT)?;
    exact(result, "verified_routed_bytes", OBJECT)?;
    exact(result, "verified_direct_owners", 3)?;
    exact(result, "verified_direct_bytes", 3 * OBJECT)?;
    if result["strict_reopen"].as_bool() != Some(true) {
        return Err("missing successful strict reopen".into());
    }
    Ok(())
}

fn verify_overlap(value: &Value) -> Result<()> {
    fields(
        value,
        &[
            "schema",
            "declared_bytes_with_both_held",
            "router_pid",
            "idle",
            "both_held",
            "first_cancelled",
            "retry_acknowledged",
            "drained",
            "acknowledged_bytes",
            "verified_direct_owners",
        ],
    )?;
    let _ = pid(value, "router_pid")?;
    exact(value, "declared_bytes_with_both_held", 2 * BOUNDARY + 3)?;
    exact(value, "acknowledged_bytes", BOUNDARY + 3)?;
    exact(value, "verified_direct_owners", 3)?;
    for (stage, files, logical) in [
        ("idle", 0, 0),
        ("both_held", 2, 3 * FRAME),
        ("first_cancelled", 1, 2 * FRAME),
        ("retry_acknowledged", 1, 2 * FRAME),
        ("drained", 0, 0),
    ] {
        let sample = Sample::read(&value[stage], files, logical)
            .map_err(|error| format!("{stage}: {error}"))?;
        if sample.files != files || sample.logical != logical {
            return Err(format!("invalid scratch witness at {stage}"));
        }
    }
    Ok(())
}

fn audit(input: &[u8], mode: Mode) -> Result<Value> {
    let records = records(input, mode)?;
    match mode {
        Mode::Envelope => verify_envelope(&records)?,
        Mode::Overlap => verify_overlap(&records[0])?,
        Mode::Combined if records[0]["schema"] == OVERLAP_SCHEMA => {
            verify_overlap(&records[0])?;
            verify_envelope(&records[1..])?;
        }
        Mode::Combined => {
            verify_envelope(&records[..SERIAL.len()])?;
            verify_overlap(&records[SERIAL.len()])?;
        }
    }
    Ok(json!({
        "schema": "forge-large-observations-v1",
        "mode": mode.name(),
        "rss_source": "Linux procfs VmRSS and process-lifetime VmHWM in KiB",
        "scratch_source": "Sampled anonymous inode lengths and inode allocation in bytes",
        "unmeasured": ["filesystem page cache", "device writes", "continuous scratch allocation peak"],
        "aggregation": "Serial maxima are per process and per field; overlap samples describe gated states",
        "observations": records,
    }))
}

fn run() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).take(3).collect();
    if args.len() == 1 && args[0] == "--help" {
        println!("{USAGE}");
        return Ok(());
    }
    let [mode, path] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let mode = match mode.to_str() {
        Some("envelope") => Mode::Envelope,
        Some("overlap") => Mode::Overlap,
        Some("combined") => Mode::Combined,
        _ => return Err(USAGE.into()),
    };
    let report = audit(&bounded_log(Path::new(path))?, mode)?;
    println!("{report}");
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("large-observations: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(files: u64, logical: u64, allocated: u64) -> Value {
        json!({
            "rss_kib": 1500, "lifetime_hwm_kib": 1700, "scratch_files": files,
            "scratch_logical_bytes": logical, "scratch_allocated_bytes": allocated,
        })
    }

    fn process(role: &str, pid: u64, logical: u64) -> Value {
        json!({
            "role": role, "pid": pid,
            "before": sample(0, 0, 0), "after": sample(0, 0, 0),
            "sample_maxima": sample(u64::from(logical > 0), logical, 4096),
        })
    }

    fn envelope() -> [Value; 6] {
        let phase = |phase: &str, held: Option<u64>, processes: Vec<Value>| {
            json!({
                "schema": SAMPLE_SCHEMA, "phase": phase, "object_bytes": 134217728,
                "samples_per_process": 8, "verified_held_router_scratch_bytes": held,
                "processes": processes,
            })
        };
        let empty = |role: &str, id| {
            let mut row = process(role, id, 0);
            row["sample_maxima"] = sample(0, 0, 0);
            row
        };
        [
            phase(
                "routed_upload",
                Some(134184960),
                vec![
                    process("router", 11, 134184960),
                    process("owner-0", 12, 134217728),
                    empty("owner-1", 13),
                    empty("owner-2", 14),
                ],
            ),
            phase(
                "reopened_routed_read",
                None,
                vec![
                    process("router", 15, 134217728),
                    empty("owner-0", 16),
                    empty("owner-1", 17),
                    empty("owner-2", 18),
                ],
            ),
            phase("reopened_direct_read", None, vec![empty("owner-0", 16)]),
            phase("reopened_direct_read", None, vec![empty("owner-1", 17)]),
            phase("reopened_direct_read", None, vec![empty("owner-2", 18)]),
            json!({
                "schema": RESULT_SCHEMA, "acknowledged_bytes": 134217728,
                "verified_routed_bytes": 134217728, "verified_direct_owners": 3,
                "verified_direct_bytes": 402653184, "strict_reopen": true,
            }),
        ]
    }

    fn overlap() -> Value {
        json!({
            "schema": OVERLAP_SCHEMA, "router_pid": 30,
            "declared_bytes_with_both_held": 33554435, "acknowledged_bytes": 16777219,
            "verified_direct_owners": 3,
            "idle": sample(0, 0, 0), "both_held": sample(2, 98304, 131072),
            "first_cancelled": sample(1, 65536, 32768),
            "retry_acknowledged": sample(1, 65536, 65536), "drained": sample(0, 0, 0),
        })
    }

    fn transcript(rows: &[Value], prefix: &str) -> String {
        let mut text = "running 1 test\r\n".to_owned();
        text.push_str(prefix);
        for row in rows {
            text.push_str(&row.to_string());
            text.push_str("\r\n");
        }
        text.push_str("ok\r\n");
        text
    }

    #[test]
    fn accepts_both_actual_shapes_without_merging_units() {
        let serial = envelope();
        let report = audit(
            transcript(&serial, ENVELOPE_TEST).as_bytes(),
            Mode::Envelope,
        )
        .unwrap();
        assert_eq!(report["observations"], json!(serial));

        let handoff = overlap();
        let report = audit(
            transcript(&[handoff.clone()], OVERLAP_TEST).as_bytes(),
            Mode::Overlap,
        )
        .unwrap();
        assert_eq!(report["observations"], json!([handoff]));
    }

    #[test]
    fn combined_transcript_preserves_both_drills_and_midphase_hwm() {
        let mut serial = envelope();
        let router = &mut serial[0]["processes"][0];
        router["after"]["lifetime_hwm_kib"] = json!(15488);
        router["sample_maxima"]["lifetime_hwm_kib"] = json!(15500);
        let overlapping = transcript(&[overlap()], OVERLAP_TEST);
        let serial = transcript(&serial, ENVELOPE_TEST);
        for (first, second) in [(&overlapping, &serial), (&serial, &overlapping)] {
            let combined = format!("{first}{second}");
            let report = audit(combined.as_bytes(), Mode::Combined).unwrap();
            assert_eq!(report["observations"].as_array().unwrap().len(), 7);
            let duplicate = format!("{combined}{overlapping}");
            assert!(audit(duplicate.as_bytes(), Mode::Combined).is_err());
        }
        assert!(audit(overlapping.as_bytes(), Mode::Combined).is_err());
    }

    #[test]
    fn rejects_missing_duplicate_reordered_or_foreign_records() {
        let serial = envelope();
        assert!(audit(transcript(&serial[..5], "").as_bytes(), Mode::Envelope).is_err());
        assert!(
            audit(
                transcript(&[overlap(), overlap()], "").as_bytes(),
                Mode::Overlap
            )
            .is_err()
        );
        assert!(audit(transcript(&serial, "").as_bytes(), Mode::Overlap).is_err());

        let mut swapped = serial;
        swapped.swap(2, 3);
        assert!(audit(transcript(&swapped, "").as_bytes(), Mode::Envelope).is_err());
    }

    #[test]
    fn rejects_contradictory_serial_proof() {
        let serial = envelope();
        for (row, path, wrong) in [
            (5, "/strict_reopen", json!(false)),
            (5, "/verified_routed_bytes", json!(0)),
            (5, "/verified_direct_bytes", json!(268435456)),
            (1, "/processes/0/pid", json!(11)),
            (3, "/processes/0/pid", json!(16)),
            (
                0,
                "/processes/0/sample_maxima/scratch_logical_bytes",
                json!(134184959),
            ),
            (0, "/processes/0/sample_maxima/scratch_files", json!(2)),
            (0, "/processes/0/after/rss_kib", json!(1600)),
            (
                2,
                "/processes/0/sample_maxima/scratch_allocated_bytes",
                json!(512),
            ),
            (2, "/samples_per_process", json!(1601)),
        ] {
            let mut rows = serial.clone();
            *rows[row].pointer_mut(path).unwrap() = wrong;
            assert!(
                audit(transcript(&rows, "").as_bytes(), Mode::Envelope).is_err(),
                "{path}"
            );
        }
    }

    #[test]
    fn rejects_false_overlap_and_ambiguous_json() {
        let handoff = overlap();
        for (path, wrong) in [
            ("/both_held/scratch_files", json!(1)),
            ("/first_cancelled/scratch_logical_bytes", json!(32768)),
            ("/retry_acknowledged/scratch_allocated_bytes", json!(65535)),
            ("/drained/scratch_allocated_bytes", json!(4096)),
            ("/verified_direct_owners", json!(2)),
        ] {
            let mut row = handoff.clone();
            *row.pointer_mut(path).unwrap() = wrong;
            assert!(
                audit(transcript(&[row], "").as_bytes(), Mode::Overlap).is_err(),
                "{path}"
            );
        }

        let mut combined = handoff.clone();
        combined["device_bytes"] = json!(98304);
        assert!(audit(transcript(&[combined], "").as_bytes(), Mode::Overlap).is_err());
        let duplicate = handoff.to_string().replacen('{', "{\"router_pid\":31,", 1);
        assert!(audit(duplicate.as_bytes(), Mode::Overlap).is_err());
        assert!(audit(b"{\"schema\":", Mode::Overlap).is_err());
        let oversized = vec![b'x'; LOG_LIMIT as usize + 1];
        assert!(audit(&oversized, Mode::Overlap).is_err());
    }
}
