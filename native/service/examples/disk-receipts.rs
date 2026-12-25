//! Check two disk-reopen-v1 receipts captured on separate guest boots.
//! Each input is a regular file containing one JSON record.
#![forbid(unsafe_code)]

use serde_json::{Deserializer, Map, Value, json};
use std::{
    env, fs,
    io::{self, Read, Write},
    path::Path,
};

const PROFILE: &str = "disk-reopen-v1";
const MAX_RECEIPT_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Checkpoint {
    name: &'static str,
    objects: u64,
    actions: u64,
    logical_bytes: u64,
    segment_bytes: u64,
}

// Golden totals for the fixed v1 workload. Keep the reference independent
// of store code and compare both receipts to it, even when they agree.
const CHECKPOINTS: [Checkpoint; 3] = [
    Checkpoint {
        name: "base",
        objects: 32,
        actions: 3,
        logical_bytes: 5_058_569,
        segment_bytes: 3_223_561,
    },
    Checkpoint {
        name: "churn",
        objects: 36,
        actions: 3,
        logical_bytes: 5_812_233,
        segment_bytes: 4_071_434,
    },
    Checkpoint {
        name: "final",
        objects: 40,
        actions: 4,
        logical_bytes: 6_688_779,
        segment_bytes: 5_050_381,
    },
];

struct Receipt {
    checkpoint: Checkpoint,
    member: String,
    boot_id: String,
}

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

fn trim_json(input: &str) -> &str {
    input.trim_start_matches([' ', '\t', '\n', '\r'])
}

// Walk the top-level object fields before adding them to the map. Decoding
// straight into a Value would silently replace an earlier duplicate field.
fn fields(input: &str) -> io::Result<Map<String, Value>> {
    let mut rest = trim_json(input)
        .strip_prefix('{')
        .ok_or_else(|| invalid("expected one JSON receipt object"))?;
    let mut result = Map::new();
    loop {
        let mut keys = Deserializer::from_str(rest).into_iter::<String>();
        let key = keys
            .next()
            .ok_or_else(|| invalid("missing receipt field"))??;
        rest = trim_json(&rest[keys.byte_offset()..])
            .strip_prefix(':')
            .ok_or_else(|| invalid("missing receipt field separator"))?;
        let mut values = Deserializer::from_str(rest).into_iter::<Value>();
        let value = values
            .next()
            .ok_or_else(|| invalid("missing receipt value"))??;
        if result.insert(key, value).is_some() {
            return Err(invalid("duplicate receipt field"));
        }
        rest = trim_json(&rest[values.byte_offset()..]);
        if let Some(next) = rest.strip_prefix(',') {
            rest = next;
            continue;
        }
        if rest
            .strip_prefix('}')
            .is_some_and(|tail| trim_json(tail).is_empty())
        {
            return Ok(result);
        }
        return Err(invalid("expected exactly one JSON receipt"));
    }
}

fn lower_hex(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}

fn valid_boot_id(boot_id: &str) -> bool {
    let bytes = boot_id.as_bytes();
    bytes.len() == 36
        && bytes[14] == b'4'
        && matches!(bytes[19], b'8' | b'9' | b'a' | b'b')
        && bytes.iter().enumerate().all(|(i, &byte)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                lower_hex(byte)
            }
        })
}

fn parse(input: &str, mode: &str) -> io::Result<Receipt> {
    if input.len() > MAX_RECEIPT_BYTES {
        return Err(invalid("receipt exceeds 4096 bytes"));
    }
    let fields = fields(input)?;
    if fields.len() != 10 {
        return Err(invalid("expected all ten disk-reopen-v1 fields"));
    }
    let text = |name: &str| {
        fields
            .get(name)
            .and_then(Value::as_str)
            .ok_or_else(|| invalid(format!("missing or invalid {name} field")))
    };
    let count = |name: &str| {
        fields
            .get(name)
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid(format!("missing or invalid {name} field")))
    };
    if text("profile")? != PROFILE {
        return Err(invalid("unexpected disk-reopen profile"));
    }
    if text("mode")? != mode {
        return Err(invalid(format!("expected {mode} receipt")));
    }
    let name = text("checkpoint")?;
    let checkpoint = CHECKPOINTS
        .into_iter()
        .find(|phase| phase.name == name)
        .ok_or_else(|| invalid("unexpected disk-reopen checkpoint"))?;
    for (field, expected) in [
        ("objects", checkpoint.objects),
        ("actions", checkpoint.actions),
        ("logical_bytes", checkpoint.logical_bytes),
        ("segment_bytes", checkpoint.segment_bytes),
    ] {
        if count(field)? != expected {
            return Err(invalid(format!("wrong {field} for {name} checkpoint")));
        }
    }
    count("elapsed_ms")?;
    let member = text("member")?;
    if member.len() != 64
        || !member.bytes().all(lower_hex)
        || member.bytes().all(|byte| byte == b'0')
    {
        return Err(invalid("invalid owner identity"));
    }
    let boot_id = text("boot_id")?;
    if !valid_boot_id(boot_id) {
        return Err(invalid("invalid Linux boot ID"));
    }
    Ok(Receipt {
        checkpoint,
        member: member.to_owned(),
        boot_id: boot_id.to_owned(),
    })
}

fn read_receipt(path: &Path, mode: &str) -> io::Result<Receipt> {
    let metadata = fs::metadata(path)?;
    if !metadata.is_file() || metadata.len() > MAX_RECEIPT_BYTES as u64 {
        return Err(invalid(
            "expected a regular receipt file of at most 4096 bytes",
        ));
    }
    let mut input = String::new();
    fs::File::open(path)?
        .take(MAX_RECEIPT_BYTES as u64 + 1)
        .read_to_string(&mut input)?;
    parse(&input, mode)
}

fn compare(seed: Receipt, verify: Receipt) -> io::Result<Checkpoint> {
    if seed.checkpoint != verify.checkpoint {
        return Err(invalid("checkpoint changed between receipts"));
    }
    if seed.member != verify.member {
        return Err(invalid("owner identity changed between receipts"));
    }
    if seed.boot_id == verify.boot_id {
        return Err(invalid("seed and verify reported the same boot ID"));
    }
    Ok(seed.checkpoint)
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(3).collect();
    let [seed, verify] = args.as_slice() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: disk-receipts SEED_JSON VERIFY_JSON",
        ));
    };
    let checkpoint = compare(
        read_receipt(Path::new(seed), "seed")?,
        read_receipt(Path::new(verify), "verify")?,
    )?;
    writeln!(
        io::stdout().lock(),
        "{}",
        json!({
            "profile": PROFILE,
            "checkpoint": checkpoint.name,
            "objects": checkpoint.objects,
            "actions": checkpoint.actions,
            "logical_bytes": checkpoint.logical_bytes,
            "segment_bytes": checkpoint.segment_bytes,
            "same_member": true,
            "distinct_boot_ids": true,
        })
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED_BOOT: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    const VERIFY_BOOT: &str = "bbbbbbbb-bbbb-4bbb-9bbb-bbbbbbbbbbbb";

    fn sample(checkpoint: Checkpoint, mode: &str, boot_id: &str) -> Value {
        json!({
            "profile": PROFILE, "mode": mode, "checkpoint": checkpoint.name,
            "member": "1".repeat(64), "boot_id": boot_id,
            "objects": checkpoint.objects, "actions": checkpoint.actions,
            "logical_bytes": checkpoint.logical_bytes,
            "segment_bytes": checkpoint.segment_bytes, "elapsed_ms": 0,
        })
    }

    #[test]
    fn compares_every_checkpoint_and_accepts_surrounding_json_whitespace() {
        for checkpoint in CHECKPOINTS {
            let seed = sample(checkpoint, "seed", SEED_BOOT);
            let verify = sample(checkpoint, "verify", VERIFY_BOOT);
            let seed = parse(&format!(" \n{seed}\r\n"), "seed").unwrap();
            let verify = parse(&verify.to_string(), "verify").unwrap();
            assert_eq!(compare(seed, verify).unwrap(), checkpoint);
        }
    }

    #[test]
    fn rejects_swapped_modes_and_changed_identity_checkpoint_or_boot() {
        let [base, churn, _] = CHECKPOINTS;
        let seed = || parse(&sample(base, "seed", SEED_BOOT).to_string(), "seed").unwrap();
        assert!(parse(&sample(base, "seed", SEED_BOOT).to_string(), "verify").is_err());
        let mut verify = sample(base, "verify", VERIFY_BOOT);
        verify["member"] = json!("2".repeat(64));
        let verify = parse(&verify.to_string(), "verify").unwrap();
        assert!(compare(seed(), verify).is_err());
        let verify = parse(&sample(churn, "verify", VERIFY_BOOT).to_string(), "verify").unwrap();
        assert!(compare(seed(), verify).is_err());
        let verify = parse(&sample(base, "verify", SEED_BOOT).to_string(), "verify").unwrap();
        assert!(compare(seed(), verify).is_err());
    }

    #[test]
    fn rejects_wrong_golden_totals_invalid_shapes_and_noncanonical_ids() {
        let base = CHECKPOINTS[0];
        let sample = sample(base, "seed", SEED_BOOT);
        for (field, value) in [
            ("objects", json!(31)),
            ("actions", json!(2)),
            ("logical_bytes", json!(1)),
            ("segment_bytes", json!(0)),
            ("elapsed_ms", json!(-1)),
            ("elapsed_ms", json!("0")),
            ("profile", json!("disk-reopen-v2")),
            ("checkpoint", json!("other")),
            ("boot_id", Value::Null),
            ("boot_id", json!("aaaaaaaa-aaaa-1aaa-8aaa-aaaaaaaaaaaa")),
            ("boot_id", json!("aaaaaaaa-aaaa-4aaa-1aaa-aaaaaaaaaaaa")),
            ("member", json!("0".repeat(64))),
            ("member", json!("A".repeat(64))),
        ] {
            let mut bad = sample.clone();
            bad[field] = value;
            assert!(parse(&bad.to_string(), "seed").is_err(), "{field}");
        }
        let mut wrong_fields = sample.clone();
        wrong_fields.as_object_mut().unwrap().remove("elapsed_ms");
        wrong_fields["unexpected"] = json!(0);
        assert!(parse(&wrong_fields.to_string(), "seed").is_err());
    }

    #[test]
    fn rejects_extra_records_duplicates_trailing_commas_and_oversized_input() {
        let sample = sample(CHECKPOINTS[0], "seed", SEED_BOOT).to_string();
        let fields = sample.strip_prefix('{').unwrap();
        let start = sample.strip_suffix('}').unwrap();
        for malformed in [
            format!("{sample}\n{sample}"),
            format!(r#"{{"mode":"seed",{fields}"#),
            format!(r#"{{"m\u006fde":"seed",{fields}"#),
            format!("{start},}}"),
            format!("{sample}{}", " ".repeat(MAX_RECEIPT_BYTES)),
            format!("[{sample}]"),
        ] {
            assert!(
                parse(&malformed, "seed").is_err(),
                "malformed input accepted"
            );
        }
    }
}
