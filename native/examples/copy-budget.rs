//! Compare payload targets and optionally summarize saved pinned owner observations.
#![forbid(unsafe_code)]
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    fs::File,
    io::{self, Read, Write},
};

const MAX_REPORT: u64 = 128 << 10;
const USAGE: &str = "usage: copy-budget UNIQUE_BYTES [QUORUM_CAPACITY_JSON] [--json]";
const METRICS: [&str; 3] = [
    "indexed_chunk_bytes",
    "payload_allocated_bytes",
    "index_allocated_bytes",
];

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

fn main() -> io::Result<()> {
    let input: Vec<_> = std::env::args_os().skip(1).take(4).collect();
    let args = input
        .iter()
        .map(|arg| arg.to_str().ok_or_else(|| invalid(USAGE)))
        .collect::<io::Result<Vec<_>>>()?;
    run(&args, io::stdout().lock())
}

fn run(args: &[&str], mut output: impl Write) -> io::Result<()> {
    let (args, json_output) = match args {
        [args @ .., "--json"] => (args, true),
        args => (args, false),
    };
    let (unique, source) = match args {
        [unique] => (*unique, None),
        [unique, source] if !source.starts_with("--") => (*unique, Some(*source)),
        _ => return Err(invalid(USAGE)),
    };
    let unique = decimal(unique)
        .filter(|&size| size > 0)
        .ok_or_else(|| invalid("expected a positive unique payload byte count"))?;
    let models = [1, 2, 3].map(|copies| unique.checked_mul(copies).map(|bytes| (copies, bytes)));
    let [Some(one), Some(two), Some(three)] = models else {
        return Err(invalid("target payload bytes overflow u128"));
    };
    let modeled = [one, two, three];
    let measured = source.map(read_report).transpose()?;
    if json_output {
        let targets = modeled.map(|(copies, bytes)| {
            json!({ "target_copies": copies as u8, "target_payload_bytes": bytes.to_string() })
        });
        let report = json!({
            "schema": "forge-capacity-compare-v1",
            "unique_payload_bytes": unique.to_string(),
            "modeled": targets,
            "measured": measured.as_ref().map(Observation::json),
        });
        writeln!(output, "{report}")?;
    } else {
        writeln!(output, "Modeled unique payload: {unique} bytes")?;
        for (copies, bytes) in modeled {
            writeln!(output, "Target copies {copies}: {bytes} payload bytes")?;
        }
        if let Some(measured) = measured {
            writeln!(
                output,
                "Measured quorum generation {}, placement revision {}",
                measured.generation, measured.revision
            )?;
            writeln!(
                output,
                "Write acknowledgements: {}, target copies: {}",
                measured.acks, measured.target_copies
            )?;
            writeln!(
                output,
                "Owner samples: {}/{}",
                measured.answering, measured.expected
            )?;
            for (name, value) in METRICS.into_iter().zip(measured.totals) {
                let value = value.map_or_else(|| "unknown".to_owned(), |n| n.to_string());
                writeln!(output, "{name}: {value}")?;
            }
        }
    }
    output.flush()
}

fn decimal(text: &str) -> Option<u128> {
    if text.len() > 39
        || !text.bytes().all(|byte| byte.is_ascii_digit())
        || (text.len() > 1 && text.starts_with('0'))
    {
        return None;
    }
    text.parse().ok()
}

fn read_report(path: &str) -> io::Result<Observation> {
    if !std::fs::metadata(path)?.is_file() {
        return Err(invalid("expected a regular capacity report file"));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_REPORT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_REPORT {
        return Err(invalid("capacity report exceeds 128 KiB"));
    }
    let value = serde_json::from_slice(&bytes)?;
    observe(&value)
}

#[derive(Debug)]
struct Observation {
    generation: u64,
    revision: u64,
    acks: u64,
    target_copies: usize,
    expected: usize,
    answering: usize,
    totals: [Option<u128>; METRICS.len()],
}

impl Observation {
    fn json(&self) -> Value {
        let [chunks, payload, index] = self.totals.map(|value| value.map(|n| n.to_string()));
        json!({
            "generation": self.generation,
            "placement_revision": self.revision,
            "write_acks": self.acks,
            "target_copies": self.target_copies,
            "owners_expected": self.expected,
            "owners_answering": self.answering,
            "indexed_chunk_bytes": chunks,
            "payload_allocated_bytes": payload,
            "index_allocated_bytes": index,
        })
    }
}

fn observe(report: &Value) -> io::Result<Observation> {
    if report["schema"] != "forge-quorum-capacity-v1"
        || report["state"] != "active"
        || report.get("destination") != Some(&Value::Null)
    {
        return Err(invalid(
            "expected an active quorum capacity report without a destination",
        ));
    }
    let required = |field: &str| {
        report[field]
            .as_u64()
            .filter(|&n| n > 0)
            .ok_or_else(|| invalid("invalid quorum capacity revision or generation"))
    };
    let acks = report["acks"]
        .as_u64()
        .filter(|&n| matches!(n, 2 | 3))
        .ok_or_else(|| invalid("invalid quorum write acknowledgement count"))?;
    let groups = report["groups"]
        .as_array()
        .filter(|g| (1..=8).contains(&g.len()))
        .ok_or_else(|| invalid("expected 1 through 8 active quorum groups"))?;
    let mut result = Observation {
        generation: required("generation")?,
        revision: required("revision")?,
        acks,
        target_copies: 3,
        expected: groups.len() * 3,
        answering: 0,
        totals: [Some(0); METRICS.len()],
    };
    let mut ports = HashSet::with_capacity(result.expected);
    let mut pins = HashSet::with_capacity(result.expected);
    for (index, group) in groups.iter().enumerate() {
        let owners = group["owners"]
            .as_array()
            .filter(|owners| owners.len() == result.target_copies)
            .ok_or_else(|| invalid("expected an ordered owner triple"))?;
        if group["group"].as_u64() != Some(index as u64) {
            return Err(invalid("invalid quorum group order"));
        }
        for row in owners {
            let port = row["port"]
                .as_u64()
                .filter(|&port| (1..=65535).contains(&port));
            let pin = row["expected_member"].as_str().filter(|pin| {
                pin.len() == 64
                    && pin.bytes().any(|byte| byte != b'0')
                    && pin
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            });
            if !port.is_some_and(|port| ports.insert(port))
                || !pin.is_some_and(|pin| pins.insert(pin))
            {
                return Err(invalid("invalid or duplicate expected owner"));
            }
            let status = row["status"]
                .as_str()
                .ok_or_else(|| invalid("missing owner status"))?;
            if status != "ok" {
                if row.get("capacity") != Some(&Value::Null) {
                    return Err(invalid("failed owner supplied capacity"));
                }
                result.totals.fill(None);
                continue;
            }
            let capacity = row["capacity"]
                .as_object()
                .ok_or_else(|| invalid("answering owner lacks capacity"))?;
            result.answering += 1;
            for (name, total) in METRICS.into_iter().zip(&mut result.totals) {
                let sample = match capacity.get(name) {
                    Some(Value::Null) => None,
                    Some(Value::String(text)) => Some(
                        decimal(text)
                            .filter(|&n| n <= u128::from(u64::MAX))
                            .ok_or_else(|| invalid("invalid owner byte count"))?,
                    ),
                    _ => return Err(invalid("missing or invalid owner byte observation")),
                };
                // At most 24 u64 samples contribute to a u128 total.
                *total = total.zip(sample).map(|(sum, value)| sum + value);
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Value {
        let owners = (1..=3)
            .map(|slot| {
                json!({
                    "port": 19000 + slot,
                    "expected_member": format!("{slot:064x}"),
                    "status": "ok",
                    "capacity": {
                        "indexed_chunk_bytes": "123",
                        "payload_allocated_bytes": "512",
                        "index_allocated_bytes": "4096",
                    },
                })
            })
            .collect::<Vec<_>>();
        json!({
            "schema": "forge-quorum-capacity-v1",
            "state": "active", "destination": null, "generation": 2, "revision": 456,
            "acks": 2, "groups": [{"group": 0, "owners": owners}],
        })
    }

    #[test]
    fn compares_fixed_payload_and_rejects_overflow_before_output() {
        let mut output = Vec::new();
        run(&["9007199254740993", "--json"], &mut output).unwrap();
        let value: Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(
            value["modeled"],
            json!([
                {"target_copies": 1, "target_payload_bytes": "9007199254740993"},
                {"target_copies": 2, "target_payload_bytes": "18014398509481986"},
                {"target_copies": 3, "target_payload_bytes": "27021597764222979"},
            ])
        );
        assert!(value["measured"].is_null());

        let mut text = Vec::new();
        run(&["100"], &mut text).unwrap();
        assert_eq!(
            text,
            b"Modeled unique payload: 100 bytes\nTarget copies 1: 100 payload bytes\nTarget copies 2: 200 payload bytes\nTarget copies 3: 300 payload bytes\n"
        );

        let mut output = Vec::new();
        assert!(run(&[&u128::MAX.to_string()], &mut output).is_err());
        assert!(output.is_empty());
    }

    #[test]
    fn keeps_acknowledgements_and_measured_totals_separate() {
        let observed = observe(&fixture()).unwrap().json();
        assert_eq!(observed["write_acks"], 2);
        assert_eq!(observed["target_copies"], 3);
        assert_eq!(observed["indexed_chunk_bytes"], "369");
        assert_eq!(observed["payload_allocated_bytes"], "1536");
        assert_eq!(observed["index_allocated_bytes"], "12288");
    }

    #[test]
    fn refuses_duplicate_owners_and_never_zero_fills_missing_bytes() {
        let mut report = fixture();
        let owners = report["groups"][0]["owners"].as_array_mut().unwrap();
        owners[2]["capacity"]["index_allocated_bytes"] = Value::Null;
        let observed = observe(&report).unwrap().json();
        assert!(observed["index_allocated_bytes"].is_null());
        assert_eq!(observed["payload_allocated_bytes"], "1536");

        let owners = report["groups"][0]["owners"].as_array_mut().unwrap();
        owners[2]["status"] = json!("timeout");
        owners[2]["capacity"] = Value::Null;
        let observed = observe(&report).unwrap().json();
        assert_eq!(observed["owners_answering"], 2);
        for metric in METRICS {
            assert!(observed[metric].is_null());
        }

        let owners = report["groups"][0]["owners"].as_array_mut().unwrap();
        owners[2]["expected_member"] = owners[1]["expected_member"].clone();
        assert!(observe(&report).is_err());
    }
}
