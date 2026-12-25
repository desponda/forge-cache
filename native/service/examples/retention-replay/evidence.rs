//! Check bounded historical v1 rows independently of the service driver.
use super::{Case, Mode, Result};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeSet,
    io::{BufRead, Read},
};

const SAFE_INTEGER: u64 = (1 << 53) - 1;
const LINE_BYTES: usize = 320 << 10;
const PRESSURE_BYTES: usize = 1 << 20;
pub(super) const BLOCK: usize = 256 << 10;
pub(super) const ACTION: usize = 81;
pub(super) const WRITES: usize = 128;
pub(super) const CHURN_WRITES: usize = 64;
pub(super) const NAMES: [&str; 8] = [
    "stored",
    "tail",
    "gap",
    "full",
    "invalid",
    "inspections",
    "candidates",
    "rotations",
];
pub(super) const UPLOAD: [&str; 6] = [
    "direct_calls",
    "queued_calls",
    "flushes",
    "failed_flushes",
    "queue_wait_nanoseconds",
    "service_nanoseconds",
];
const RANKS: [(&str, usize); 3] = [("p50_ns", 50), ("p95_ns", 95), ("p99_ns", 99)];

pub(super) fn require(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned().into())
    }
}

fn uint(value: &Value) -> Result<u64> {
    value
        .as_u64()
        .filter(|&n| n <= SAFE_INTEGER)
        .ok_or_else(|| "expected a nonnegative safe integer".into())
}

fn array(value: &Value) -> Result<&[Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| "expected an array".into())
}

fn samples(value: &Value, cap: usize, positive: bool) -> Result<Vec<u64>> {
    let values = array(value)?;
    require(values.len() <= cap, "sample count exceeds limit")?;
    values
        .iter()
        .map(|value| {
            let n = uint(value)?;
            require(!positive || n != 0, "zero latency sample")?;
            Ok(n)
        })
        .collect()
}

fn equal(actual: &Value, expected: Value, label: &str) -> Result<()> {
    require(*actual == expected, &format!("unexpected {label}"))
}

fn rate(actual: &Value, completed: usize, elapsed: u64) -> Result<()> {
    // Decimal JSON round trips can differ by one floating point ULP.
    let expected = completed as f64 * 1e9 / elapsed as f64;
    let actual = actual.as_f64().ok_or("missing operation rate")?;
    require(
        (actual - expected).abs() <= expected * f64::EPSILON,
        "wrong operation rate",
    )
}

fn peak(row: &Value) -> Result<()> {
    let value = row.get("peak_rss_kib").ok_or("missing peak RSS")?;
    require(value.is_null() || uint(value)? > 0, "wrong peak RSS")
}

pub(super) fn ranks(samples: &[u64], max: bool) -> Map<String, Value> {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = |p: usize| {
        (sorted.len() * p)
            .div_ceil(100)
            .checked_sub(1)
            .map(|i| sorted[i])
    };
    let mut fields: Map<_, _> = RANKS
        .into_iter()
        .map(|(name, p)| (name.to_owned(), json!(rank(p))))
        .collect();
    if max {
        fields.insert("max_ns".into(), json!(rank(100)));
    }
    fields
}

pub(super) fn timing(times: &[u64], elapsed: u64) -> Value {
    let mut fields = ranks(times, true);
    fields.extend([
        ("n".into(), json!(times.len())),
        ("insufficient".into(), json!(times.len() < 100)),
        (
            "ops_per_second".into(),
            json!(times.len() as f64 * 1e9 / elapsed as f64),
        ),
        ("samples_ns".into(), json!(times)),
    ]);
    Value::Object(fields)
}

fn check_ranks(row: &Value, values: &[u64], max: bool) -> Result<()> {
    for (key, value) in ranks(values, max) {
        equal(&row[&key], value, &key)?;
    }
    Ok(())
}

fn metrics(
    stored: usize,
    tail: usize,
    gap: usize,
    full: usize,
    inspections: usize,
    candidates: usize,
    rotations: usize,
) -> Value {
    json!({"stored": stored, "tail": tail, "gap": gap, "full": full, "invalid": 0,
        "inspections": inspections, "candidates": candidates, "rotations": rotations})
}

pub(super) fn capacity(pressure: bool) -> usize {
    (if pressure { 9 } else { 137 }) * BLOCK + ACTION
}

fn churn(row: &Value, case: Case, elapsed: u64) -> Result<()> {
    equal(&row["policy"], json!(case.policy()), "policy")?;
    equal(&row["readers"], json!(case.readers), "reader count")?;
    for (key, size) in [
        ("block_bytes", BLOCK),
        ("blob_bytes", 2 * BLOCK),
        ("action_bytes", ACTION),
    ] {
        equal(&row[key], json!(size), key)?;
    }
    peak(row)?;
    for (kind, lanes, limit) in [("write", 1, CHURN_WRITES), ("read", case.readers, 16384)] {
        let values = samples(&row[kind]["samples_ns"], limit, false)?;
        let n = values.len();
        require(
            kind != "write" || n == CHURN_WRITES,
            "incomplete churn writes",
        )?;
        equal(&row[kind]["n"], json!(n), "timing sample count")?;
        // Use wide arithmetic for untrusted rows.
        let total: u128 = values.iter().map(|&ns| u128::from(ns)).sum();
        require(
            total <= u128::from(SAFE_INTEGER)
                && total <= u128::from(elapsed) * lanes as u128
                && values.iter().all(|&ns| ns <= elapsed),
            "latency exceeds measurement window",
        )?;
        check_ranks(&row[kind], &values, true)?;
        equal(
            &row[kind]["insufficient"],
            json!(n < 100),
            "sample sufficiency",
        )?;
        rate(&row[kind]["ops_per_second"], n, elapsed)?;
    }
    let progress = samples(&row["progress"], case.readers, false)?;
    require(
        progress.len() == case.readers && progress.iter().sum::<u64>() <= uint(&row["read"]["n"])?,
        "invalid churn reader progress",
    )?;
    let visits = CHURN_WRITES.div_ceil(7);
    let tails = CHURN_WRITES / 7;
    let rotations = uint(&row["metrics"]["rotations"])? as usize;
    require(
        if case.second_chance {
            (1..=visits).contains(&rotations)
        } else {
            rotations == 0
        },
        "wrong second-chance rotations",
    )?;
    equal(
        &row["metrics"],
        metrics(
            8,
            tails,
            CHURN_WRITES - tails,
            0,
            CHURN_WRITES + visits,
            CHURN_WRITES + visits - rotations,
            rotations,
        ),
        "retention metrics",
    )
}

// FIFO order is only defined between waves. Several acknowledged objects
// from the boundary wave can be interchangeable until the first exact audit.
fn survivors(hits: &[usize], results: &[bool], pressure: bool) -> Result<()> {
    let want = if pressure { 8 } else { 136 };
    require(
        hits.len() == want && hits.first() == Some(&0),
        "wrong survivor count or missing pin",
    )?;
    require(
        hits.windows(2).all(|pair| pair[0] < pair[1])
            && hits
                .iter()
                .all(|&id| id < 8 || results.get(id - 8) == Some(&true)),
        "unsorted, duplicated, out-of-range or refused survivor",
    )?;
    if pressure {
        let mut slots = 7;
        for start in (0..results.len()).step_by(4).rev() {
            let count = results[start..start + 4].iter().filter(|&&ok| ok).count();
            let take = slots.min(count);
            require(
                hits.iter()
                    .filter(|&&id| (start + 8..start + 12).contains(&id))
                    .count()
                    == take,
                "survivors disagree with FIFO wave order",
            )?;
            slots -= take;
        }
        require(
            hits[1..slots + 1].iter().copied().eq(8 - slots..8),
            "wrong initial survivors",
        )?;
    }
    Ok(())
}

fn writes(row: &Value, case: Case, elapsed: u64) -> Result<Map<String, Value>> {
    equal(&row["mode"], json!(case.pressure_label()), "pressure mode")?;
    equal(&row["writers"], json!(4), "writer count")?;
    let values = array(&row["results"])?;
    require(values.len() == WRITES, "incomplete writer waves")?;
    let mut all = Vec::with_capacity(WRITES);
    let mut success = Vec::new();
    let mut results = Vec::with_capacity(WRITES);
    let mut remaining = elapsed;
    for wave in values.as_chunks::<4>().0 {
        let mut longest = 0;
        for result in wave {
            let ok = result["ok"].as_bool().ok_or("missing write outcome")?;
            let ns = uint(&result["ns"])?;
            require(ns > 0, "zero write latency")?;
            all.push(ns);
            results.push(ok);
            if ok {
                success.push(ns);
            }
            longest = longest.max(ns);
        }
        remaining = remaining
            .checked_sub(longest)
            .ok_or("writer waves exceed elapsed time")?;
    }
    let committed = success.len();
    require(
        case.pressure || committed == WRITES,
        "append refused an upload",
    )?;
    equal(&row["succeeded"], json!(committed), "write successes")?;
    equal(
        &row["rejected"],
        json!(WRITES - committed),
        "write refusals",
    )?;
    rate(&row["successes_per_second"], committed, elapsed)?;
    check_ranks(row, &all, false)?;
    let replaced = if case.pressure { committed } else { 0 };
    let tail = replaced / 7;
    let inspections = replaced + replaced.div_ceil(7);
    equal(
        &row["metrics"],
        metrics(
            if case.pressure { 8 } else { 136 },
            tail,
            replaced - tail,
            WRITES - committed,
            inspections,
            inspections,
            0,
        ),
        "retention metrics",
    )?;
    let hits: Vec<_> = samples(&row["survivor_indices"], 136, false)?
        .into_iter()
        .map(|id| id as usize)
        .collect();
    survivors(&hits, &results, case.pressure)?;
    Ok(ranks(&success, false))
}

fn upload(lines: &Value) -> Result<[u64; 6]> {
    let lines = array(lines)?;
    require(lines.len() == UPLOAD.len(), "incomplete upload counters")?;
    let mut values = [0; UPLOAD.len()];
    for (i, name) in UPLOAD.into_iter().enumerate() {
        let prefix = format!("forge_cache_upload_{name}_total ");
        let mut matches = lines
            .iter()
            .filter_map(|line| line.as_str()?.strip_prefix(&prefix));
        let raw = matches.next().ok_or("missing upload counter")?;
        require(
            matches.next().is_none() && !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()),
            "duplicate or malformed upload counter",
        )?;
        values[i] = uint(&json!(raw.parse::<u64>()?))?;
    }
    Ok(values)
}

fn mixed(row: &Value, case: Case, elapsed: u64) -> Result<(Value, Value)> {
    equal(&row["readers"], json!(case.readers), "reader count")?;
    peak(row)?;
    let before = upload(&row["upload_before"])?;
    let after = upload(&row["upload"])?;
    require(
        before[0] + before[1] == 8 && before[2] == 8 && after[3] == 0,
        "wrong seed or failed-flush counters",
    )?;
    let mut deltas = [0; UPLOAD.len()];
    for i in 0..UPLOAD.len() {
        deltas[i] = after[i]
            .checked_sub(before[i])
            .ok_or("upload counter decreased")?;
    }
    let [direct, queued, flushes, _, wait, service] = deltas;
    require(
        direct + queued == WRITES as u64
            && flushes == uint(&row["succeeded"])?
            && flushes >= direct + queued.div_ceil(4)
            && flushes <= WRITES as u64
            && service > 0
            && service <= elapsed
            && wait <= 4 * elapsed
            && (queued > 0 || wait == 0),
        "upload counters disagree with admitted writes or measurement window",
    )?;

    let mut times = Vec::new();
    let lanes = array(&row["lanes"])?;
    require(lanes.len() == case.readers, "wrong number of reader lanes")?;
    for lane in lanes {
        let lane_times = samples(&lane["samples_ns"], 4096, true)?;
        require(
            uint(&lane["progress"])? <= lane_times.len() as u64,
            "impossible lane progress",
        )?;
        let total: u128 = lane_times.iter().map(|&ns| u128::from(ns)).sum();
        require(total <= u128::from(elapsed), "reader overran writer window")?;
        times.extend(lane_times);
    }
    let mut read = ranks(&times, false);
    read.insert("n".into(), json!(times.len()));
    read.insert(
        "ops_per_second".into(),
        json!(times.len() as f64 * 1e9 / elapsed as f64),
    );
    Ok((
        json!({"direct": direct, "queued": queued, "flushes": flushes,
        "wait_ns_per_call": wait as f64 / WRITES as f64, "service_ns_per_flush": service as f64 / flushes as f64,
        "service_fraction": service as f64 / elapsed as f64}),
        Value::Object(read),
    ))
}

struct Row {
    raw: Value,
    trial: usize,
    pair: usize,
    case: Case,
    success: Value,
    queue: Value,
    read: Value,
}

fn validate(mode: Mode, mut raw: Value, index: usize, previous: usize) -> Result<Row> {
    let trial = usize::try_from(uint(&raw["trial"])?)?;
    let pair = index / mode.rows() + 1;
    let case = if mode == Mode::Pressure {
        let expected = if index % 2 == 1 {
            previous
        } else {
            previous + 1
        };
        require(
            (1..=12).contains(&trial)
                && (trial == expected || index % 2 == 0 && previous == 2 && trial == 1),
            "wrong pressure trial sequence",
        )?;
        mode.case((trial - 1) * 2 + index % 2)
    } else {
        require(trial == pair && trial <= 12, "wrong paired trial sequence")?;
        mode.case(index)
    };
    equal(&raw["version"], json!(1), "workload version")?;
    equal(&raw["verified_reopen"], json!(true), "reopen witness")?;
    equal(
        &raw["capacity_bytes"],
        json!(capacity(case.pressure)),
        "capacity",
    )?;
    let elapsed = uint(&raw["elapsed_ns"])?;
    require(elapsed > 0, "zero elapsed time")?;
    let (mut success, mut queue, mut read) = (Value::Null, Value::Null, Value::Null);
    if mode == Mode::Churn {
        churn(&raw, case, elapsed)?;
        for kind in ["read", "write"] {
            raw[kind]
                .as_object_mut()
                .ok_or("invalid timing object")?
                .remove("samples_ns");
        }
    } else {
        success = Value::Object(writes(&raw, case, elapsed)?);
        if mode == Mode::Mixed {
            (queue, read) = mixed(&raw, case, elapsed)?;
            for lane in raw["lanes"].as_array_mut().ok_or("invalid lanes")? {
                lane.as_object_mut()
                    .ok_or("invalid lane")?
                    .remove("samples_ns");
            }
        }
        raw.as_object_mut()
            .ok_or("invalid trial")?
            .remove("results");
    }
    Ok(Row {
        raw,
        trial,
        pair,
        case,
        success,
        queue,
        read,
    })
}

fn range(values: impl Iterator<Item = Value>) -> Value {
    let mut values: Vec<_> = values.filter_map(|value| value.as_f64()).collect();
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable_by(f64::total_cmp);
    let middle = values.len() / 2;
    let median = if values.len() % 2 == 0 {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    };
    json!({"min": values[0], "median": median, "max": values[values.len() - 1]})
}

fn fields<'a>(
    rows: &[&Row],
    keys: impl IntoIterator<Item = &'a str>,
    extract: impl Fn(&Row) -> &Value,
) -> Map<String, Value> {
    keys.into_iter()
        .map(|key| {
            (
                key.into(),
                range(rows.iter().map(|row| extract(row)[key].clone())),
            )
        })
        .collect()
}

fn writer_summary(rows: &[&Row]) -> Map<String, Value> {
    let mut result = fields(
        rows,
        [
            "succeeded",
            "rejected",
            "successes_per_second",
            "elapsed_ns",
        ],
        |r| &r.raw,
    );
    let ranks = RANKS.map(|(key, _)| key);
    let mut successful = fields(rows, ranks, |r| &r.success);
    successful.insert(
        "insufficient_pairs".into(),
        json!(
            rows.iter()
                .filter(|r| r.raw["succeeded"].as_u64().unwrap_or(0) < 100)
                .map(|r| r.pair)
                .collect::<Vec<_>>()
        ),
    );
    result.extend([
        ("pairs".into(), json!(rows.len())),
        ("insufficient_pairs".into(), json!(rows.len() < 5)),
        (
            "metrics".into(),
            json!(fields(
                rows,
                if rows.is_empty() { &[][..] } else { &NAMES[..] }
                    .iter()
                    .copied(),
                |r| &r.raw["metrics"]
            )),
        ),
        ("all".into(), json!(fields(rows, ranks, |r| &r.raw))),
        ("successful".into(), Value::Object(successful)),
    ]);
    result
}

fn stalled(mode: Mode, row: &Row) -> bool {
    match mode {
        Mode::Churn => row.raw["progress"]
            .as_array()
            .is_some_and(|a| a.contains(&json!(0))),
        Mode::Mixed => row.raw["lanes"]
            .as_array()
            .is_some_and(|a| a.iter().any(|lane| lane["progress"] == 0)),
        Mode::Pressure => false,
    }
}

fn summaries(mode: Mode, rows: &[Row]) -> Vec<Value> {
    let mut summaries = Vec::new();
    match mode {
        Mode::Pressure => {
            for pressure in [true, false] {
                let runs: Vec<_> = rows
                    .iter()
                    .filter(|r| r.case.pressure == pressure)
                    .collect();
                let mut result = writer_summary(&runs);
                result.insert("version".into(), json!(1));
                result.insert("mode".into(), json!(runs[0].case.pressure_label()));
                summaries.push(Value::Object(result));
            }
        }
        Mode::Churn | Mode::Mixed => {
            let widths = if mode == Mode::Churn { [1, 4] } else { [0, 4] };
            for readers in widths {
                let width: Vec<_> = rows.iter().filter(|r| r.case.readers == readers).collect();
                let excluded: BTreeSet<_> = if mode == Mode::Mixed {
                    rows.iter().collect::<Vec<_>>()
                } else {
                    width.clone()
                }
                .into_iter()
                .filter(|r| stalled(mode, r))
                .map(|r| r.trial)
                .collect();
                if mode == Mode::Mixed {
                    let paired: Vec<_> = width
                        .iter()
                        .copied()
                        .filter(|r| !excluded.contains(&r.trial))
                        .collect();
                    let mut read = fields(
                        &paired,
                        ["n", "ops_per_second", "p50_ns", "p95_ns", "p99_ns"],
                        |r| &r.read,
                    );
                    read.insert(
                        "insufficient_trials".into(),
                        json!(
                            width
                                .iter()
                                .filter(|r| r.read["n"].as_u64().unwrap_or(0) < 100)
                                .map(|r| r.trial)
                                .collect::<Vec<_>>()
                        ),
                    );
                    summaries.push(json!({"version": 1, "readers": readers, "trials": width.len(),
                        "excluded_trials": excluded,
                        "all_successes": range(width.iter().map(|r| r.raw["succeeded"].clone())),
                        "all_progress": range(width.iter().flat_map(|r| r.raw["lanes"].as_array().unwrap()).map(|l| l["progress"].clone())),
                        "rss_missing_trials": width.iter().filter(|r| r.raw["peak_rss_kib"].is_null()).map(|r| r.trial).collect::<Vec<_>>(),
                        "peak_rss_kib": range(paired.iter().map(|r| r.raw["peak_rss_kib"].clone())),
                        "queue": fields(&paired, ["direct", "queued", "flushes", "wait_ns_per_call", "service_ns_per_flush", "service_fraction"], |r| &r.queue),
                        "write": writer_summary(&paired),
                        "read": if readers == 0 { Value::Null } else { Value::Object(read) }
                    }));
                    continue;
                }
                for second in [false, true] {
                    let runs: Vec<_> = width
                        .iter()
                        .copied()
                        .filter(|r| r.case.second_chance == second)
                        .collect();
                    let paired: Vec<_> = runs
                        .iter()
                        .copied()
                        .filter(|r| !excluded.contains(&r.trial))
                        .collect();
                    let stat = |kind: &str| {
                        let mut values = fields(
                            &paired,
                            [
                                "n",
                                "ops_per_second",
                                "p50_ns",
                                "p95_ns",
                                "p99_ns",
                                "max_ns",
                            ],
                            |r| &r.raw[kind],
                        );
                        values.insert(
                            "insufficient_trials".into(),
                            json!(
                                runs.iter()
                                    .filter(|r| r.raw[kind]["insufficient"] == true)
                                    .map(|r| r.trial)
                                    .collect::<Vec<_>>()
                            ),
                        );
                        Value::Object(values)
                    };
                    summaries.push(json!({"version": 1, "policy": runs[0].case.policy(), "readers": readers,
                        "trials": runs.len(), "paired": paired.len(), "insufficient_pairs": paired.len() < 5,
                        "excluded_trials": excluded,
                        "stalled_trials": runs.iter().filter(|r| stalled(mode, r)).map(|r| r.trial).collect::<Vec<_>>(),
                        "all_progress": range(runs.iter().flat_map(|r| r.raw["progress"].as_array().unwrap()).cloned()),
                        "all_reads": range(runs.iter().map(|r| r.raw["read"]["n"].clone())),
                        "rss_missing_trials": runs.iter().filter(|r| r.raw["peak_rss_kib"].is_null()).map(|r| r.trial).collect::<Vec<_>>(),
                        "elapsed_ns": range(paired.iter().map(|r| r.raw["elapsed_ns"].clone())),
                        "peak_rss_kib": range(paired.iter().map(|r| r.raw["peak_rss_kib"].clone())),
                        "rotations": range(paired.iter().map(|r| r.raw["metrics"]["rotations"].clone())),
                        "read": stat("read"), "write": stat("write")
                    }));
                }
            }
        }
    }
    summaries
}

pub(super) fn check(mode: Mode, mut input: impl BufRead) -> Result<Vec<Value>> {
    let mut rows: Vec<Row> = Vec::new();
    if mode == Mode::Pressure {
        let mut input_bytes = Vec::new();
        input
            .take(PRESSURE_BYTES as u64 + 1)
            .read_to_end(&mut input_bytes)?;
        require(
            input_bytes.len() <= PRESSURE_BYTES,
            "retention input exceeds byte budget",
        )?;
        for line in std::str::from_utf8(&input_bytes)?.trim_end().split('\n') {
            require(
                line.len() <= 8192,
                "retention input exceeds row byte budget",
            )?;
            add(mode, &mut rows, line.as_bytes(), 128)?;
        }
    } else {
        let mut line = Vec::new();
        loop {
            let chunk = input.fill_buf()?;
            if chunk.is_empty() {
                break;
            }
            let end = chunk.iter().position(|&b| b == b'\n');
            let take = end.unwrap_or(chunk.len());
            require(
                line.len() + take <= LINE_BYTES,
                "retention input exceeds row byte budget",
            )?;
            line.extend_from_slice(&chunk[..take]);
            input.consume(take + usize::from(end.is_some()));
            if end.is_none() {
                continue;
            }
            add(mode, &mut rows, &line, mode.rows() * 12)?;
            line.clear();
        }
        if !line.is_empty() {
            add(mode, &mut rows, &line, mode.rows() * 12)?;
        }
    }
    require(
        !rows.is_empty() && rows.len().is_multiple_of(mode.rows()),
        "expected complete trial pairs",
    )?;
    Ok(summaries(mode, &rows))
}

fn add(mode: Mode, rows: &mut Vec<Row>, line: &[u8], max_rows: usize) -> Result<()> {
    require(rows.len() < max_rows, "too many retention trials")?;
    let previous = rows.last().map_or(0, |row| row.trial);
    let row = validate(mode, serde_json::from_slice(line)?, rows.len(), previous)
        .map_err(|error| format!("trial row {}: {error}", rows.len() + 1))?;
    rows.push(row);
    Ok(())
}

#[cfg(test)]
#[path = "evidence_tests.rs"]
mod tests;
