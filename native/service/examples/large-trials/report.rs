use crate::Result;
use serde_json::{Value, json};
use std::io::Read;

const FILE_LIMIT: u64 = 256 << 10;
const LINE_LIMIT: usize = 16 << 10;
const VERSION: &str = "streamed-owner-cost-v1";
const RANGE: u64 = 262_181;
const MIB: u64 = 1 << 20;
const CASES: [(&str, u64, &str); 4] = [
    (
        "16",
        16 * MIB,
        "62516d4721593ce40ec2c9d51f2d72113d0a2d99f4afd492824b285cec333b98",
    ),
    (
        "16+37",
        16 * MIB + 37,
        "db66761a9e7601ea3f485dfc83166672fe0b35c4e5b177d26bbd28c27932132e",
    ),
    (
        "64+37",
        64 * MIB + 37,
        "d3666509dec8fa483edfc3d546735175ceff1951486ed6f06459ff7406d4747e",
    ),
    (
        "128",
        128 * MIB,
        "d416714cb0ab5f679feaa3209e603dc487a38242f1aa77a52a48fdc8f3cea699",
    ),
];
const PHASES: [&str; 5] = [
    "unique_write",
    "duplicate_write",
    "range_read",
    "reopened_full_read",
    "reopened_replay",
];
pub const IO: [&str; 7] = [
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
];
pub type Counters = [u64; IO.len()];
type BlockRow = [u64; 17];

#[derive(PartialEq, Eq)]
pub struct Phase {
    pub name: &'static str,
    pub elapsed: u64,
    pub io: Option<Counters>,
    rss_kib: [u64; 2],
    lifetime_hwm_kib: [u64; 2],
}

pub struct Case {
    pub raw: Value,
    pub phases: Vec<Phase>,
    setup_ns: [u64; 4],
}

pub struct Trial {
    header: Value,
    pub cases: Vec<Case>,
    unlabeled_block_rows: Vec<BlockRow>,
    block: Option<Block>,
}

impl Trial {
    pub fn service(&self) -> &str {
        self.header["service_sha256"].as_str().unwrap()
    }

    pub fn matches_workload(&self, other: &Self) -> bool {
        ["arch", "kernel", "cases"]
            .iter()
            .all(|key| self.header[*key] == other.header[*key])
            && self
                .cases
                .iter()
                .zip(&other.cases)
                .all(|(a, b)| a.raw["filesystem_type"] == b.raw["filesystem_type"])
    }

    /// The workload and environment have already been matched. Compare
    /// only parsed measurements, so relabeling a sample cannot make it new.
    pub fn repeats_measurements(&self, other: &Self) -> bool {
        self.cases
            .iter()
            .zip(&other.cases)
            .any(|(a, b)| a.setup_ns == b.setup_ns && a.phases == b.phases)
    }

    pub fn has_block_window(&self) -> bool {
        self.block.is_some()
    }

    pub fn raw(&self) -> Value {
        json!({
            "workload": self.header,
            "cases": self.cases.iter().map(|item| &item.raw).collect::<Vec<_>>(),
            "guest_block_accounting": self.block.as_ref().map(Block::raw),
            "unlabeled_guest_rows": self.unlabeled_block_rows,
        })
    }
}

struct Block {
    device: String,
    before: BlockRow,
    after: BlockRow,
    read_bytes: u64,
    write_bytes: u64,
}

impl Block {
    fn raw(&self) -> Value {
        json!({"device": self.device, "before": self.before, "after": self.after,
            "guest_read_bytes": self.read_bytes, "guest_write_bytes": self.write_bytes})
    }
}

fn uint(value: &Value, key: &str) -> Result<u64> {
    value[key]
        .as_u64()
        .ok_or_else(|| format!("invalid or missing {key}").into())
}

fn positive(value: &Value, key: &str) -> Result<u64> {
    let n = uint(value, key)?;
    if n == 0 {
        return Err(format!("zero {key}").into());
    }
    Ok(n)
}

fn header(value: &Value) -> Result<()> {
    for key in ["arch", "kernel"] {
        if value[key]
            .as_str()
            .is_none_or(|v| v.is_empty() || v.len() > 128 || v.chars().any(char::is_whitespace))
        {
            return Err(format!("invalid {key}").into());
        }
    }
    if value["service_sha256"].as_str().is_none_or(|hash| {
        hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err("invalid service_sha256".into());
    }
    if value["seed"] != "0x4da5f90731cbd924"
        || value["upload_frame_pattern_bytes"] != json!([23557, 62453, 8197])
        || value["restart"] != "kill_reap_then_require_existing_store"
        || value["max_segment_bytes"] != 256 * MIB
        || value["max_blob_bytes"] != 128 * MIB
    {
        return Err("workload fingerprint differs from streamed-owner-cost-v1".into());
    }
    let cases = value["cases"].as_array().ok_or("invalid cases selection")?;
    let correct = if let [name] = cases.as_slice() {
        CASES.iter().any(|(known, _, _)| name == known)
    } else {
        cases.iter().eq(CASES.iter().map(|(known, _, _)| known))
    };
    if !correct {
        return Err("expected one supported case or all four in order".into());
    }
    Ok(())
}

fn case(raw: Value, name: &str) -> Result<Case> {
    let (_, size, sha256) = CASES
        .iter()
        .copied()
        .find(|row| row.0 == name)
        .ok_or("unknown case")?;
    let path = if size == 16 * MIB {
        "buffered"
    } else {
        "staged"
    };
    if raw["case"] != name
        || raw["object_bytes"] != size
        || raw["object_sha256"] != sha256
        || raw["object_path"] != path
        || raw["range_offset"] != size / 2 - 31
        || raw["range_bytes"] != RANGE
    {
        return Err(format!("incorrect object fingerprint or range for {name}").into());
    }
    if !raw["filesystem_type"].is_i64() {
        return Err("invalid filesystem_type".into());
    }
    let mut setup_ns = [0; 4];
    for (elapsed, key) in setup_ns.iter_mut().zip([
        "fixture_hash_ns",
        "initial_start_ns",
        "stop_reap_ns",
        "strict_start_ns",
    ]) {
        *elapsed = positive(&raw, key)?;
    }
    let values = raw["phases"]
        .as_array()
        .filter(|items| items.len() == PHASES.len())
        .ok_or("wrong number of phases")?;
    let mut last_hwm = 0;
    let phases = values
        .iter()
        .zip(PHASES)
        .enumerate()
        .map(|(i, (value, phase))| {
            if i == 3 {
                last_hwm = 0;
            } // New owner after strict reopen.
            validate_phase(value, phase, size, i, &mut last_hwm)
                .map_err(|err| format!("{name}/{phase}: {err}").into())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Case {
        raw,
        phases,
        setup_ns,
    })
}

fn validate_phase(
    v: &Value,
    name: &'static str,
    size: u64,
    i: usize,
    last_hwm: &mut u64,
) -> Result<Phase> {
    let logical = if i == 2 { RANGE } else { size };
    let before = if i == 0 { 0 } else { size };
    let owner = &v["owner"];
    if v["phase"] != name
        || v["logical_bytes"] != logical
        || owner["segment_before_bytes"] != before
        || owner["segment_after_bytes"] != size
    {
        return Err("incorrect phase order, logical bytes or segment ledger".into());
    }
    let elapsed = positive(v, "elapsed_ns")?;
    if elapsed > 35_000_000_000 {
        return Err("phase exceeded 35-second RPC budget".into());
    }
    let hwm_before = positive(owner, "lifetime_hwm_before_kib")?;
    let hwm_after = positive(owner, "lifetime_hwm_after_kib")?;
    let rss_before = positive(owner, "rss_before_kib")?;
    let rss_after = positive(owner, "rss_after_kib")?;
    if hwm_before < *last_hwm
        || hwm_after < hwm_before
        || rss_before > hwm_before
        || rss_after > hwm_after
    {
        return Err("inconsistent phase RSS or process lifetime high-water mark".into());
    }
    *last_hwm = hwm_after;
    let io = match owner.get("proc_io_delta").ok_or("missing proc_io_delta")? {
        Value::Null => None,
        delta => {
            let mut values = [0; IO.len()];
            for (slot, key) in values.iter_mut().zip(IO) {
                *slot = uint(delta, key)?;
            }
            Some(values)
        }
    };
    Ok(Phase {
        name,
        elapsed,
        io,
        rss_kib: [rss_before, rss_after],
        lifetime_hwm_kib: [hwm_before, hwm_after],
    })
}

fn block_row<'a>(fields: impl Iterator<Item = &'a str>) -> Option<BlockRow> {
    fields
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()
        .ok()?
        .try_into()
        .ok()
}

fn labeled_block(line: &str) -> Result<(String, BlockRow)> {
    let mut fields = line.split_ascii_whitespace();
    let device = fields
        .next()
        .filter(|value| {
            !value.is_empty()
                && value.len() <= 32
                && value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
        })
        .ok_or("invalid block device label")?;
    let row = block_row(fields).ok_or("expected 17 Linux block-stat counters")?;
    Ok((device.into(), row))
}

fn block_pair(
    begin: Option<(String, BlockRow)>,
    end: Option<(String, BlockRow)>,
) -> Result<Option<Block>> {
    match (begin, end) {
        (None, None) => Ok(None),
        (Some((device, before)), Some((last, after))) if device == last => {
            if before
                .iter()
                .zip(after)
                .enumerate()
                .any(|(i, (a, b))| i != 8 && b < *a)
            {
                return Err("guest block counters regressed".into());
            }
            let bytes = |i: usize| {
                (after[i] - before[i])
                    .checked_mul(512)
                    .ok_or("guest sector byte count overflow")
            };
            Ok(Some(Block {
                device,
                before,
                after,
                read_bytes: bytes(2)?,
                write_bytes: bytes(6)?,
            }))
        }
        _ => Err("incomplete or mismatched guest block-stat pair".into()),
    }
}

pub fn parse(input: impl Read) -> Result<Trial> {
    let mut text = String::new();
    input.take(FILE_LIMIT + 1).read_to_string(&mut text)?;
    if text.len() as u64 > FILE_LIMIT {
        return Err("guest report exceeds 256 KiB".into());
    }
    let mut workload: Option<Value> = None;
    let mut cases = Vec::new();
    let mut begin = None;
    let mut end = None;
    let mut unlabeled_block_rows = Vec::new();
    let mut exited = false;
    for (i, line) in text.lines().enumerate() {
        if line.len() > LINE_LIMIT {
            return Err(format!("line {} exceeds 16 KiB", i + 1).into());
        }
        let line = line.trim();
        if let Some(status) = line.strip_prefix("FORGE_VM_EXIT=") {
            if status != "0" || exited {
                return Err(format!("invalid or failed VM exit at line {}", i + 1).into());
            }
            exited = true;
        } else if let Some(row) = line.strip_prefix("FORGE_BLOCK_STAT_BEFORE=") {
            if begin.is_some() || workload.is_some() || exited {
                return Err("misplaced block start".into());
            }
            begin = Some(labeled_block(row)?);
        } else if let Some(row) = line.strip_prefix("FORGE_BLOCK_STAT_AFTER=") {
            if end.is_some() || workload.is_none() || exited {
                return Err("misplaced block end".into());
            }
            end = Some(labeled_block(row)?);
        } else if line.starts_with('{') {
            if exited || end.is_some() {
                return Err("workload record after guest completion".into());
            }
            let value: Value =
                serde_json::from_str(line).map_err(|err| format!("line {}: {err}", i + 1))?;
            if value["version"] != VERSION {
                return Err(format!("unsupported record at line {}", i + 1).into());
            }
            match value["type"].as_str() {
                Some("workload") if workload.is_none() => {
                    header(&value)?;
                    workload = Some(value);
                }
                Some("case") => {
                    let names = workload
                        .as_ref()
                        .and_then(|v| v["cases"].as_array())
                        .ok_or("missing workload header")?;
                    let name = names
                        .get(cases.len())
                        .and_then(Value::as_str)
                        .ok_or("unexpected additional case")?;
                    let result = value.get("result").ok_or("missing case result")?;
                    cases.push(case(result.clone(), name)?);
                }
                _ => return Err(format!("unexpected record at line {}", i + 1).into()),
            }
        } else if let Some(row) = block_row(line.split_ascii_whitespace()) {
            if unlabeled_block_rows.len() == 2 {
                return Err("too many unlabeled guest counter rows".into());
            }
            unlabeled_block_rows.push(row);
        }
    }
    let header = workload.ok_or("missing workload header")?;
    if !exited || cases.len() != header["cases"].as_array().unwrap().len() {
        return Err("incomplete cases or missing FORGE_VM_EXIT=0".into());
    }
    Ok(Trial {
        header,
        cases,
        unlabeled_block_rows,
        block: block_pair(begin, end)?,
    })
}
