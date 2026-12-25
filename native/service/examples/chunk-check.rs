//! Offline check of a three-variant chunk-reuse fresh/reopen console archive.
//! Verdicts bind the emitted receipts, process samples and runner markers.
#![forbid(unsafe_code)]

#[path = "support/evidence_json.rs"]
mod evidence_json;
#[path = "chunk-check/transfer.rs"]
mod transfer;
#[path = "chunk-check/upload.rs"]
mod upload;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::File,
    io::{self, Read, Write},
    process::ExitCode,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const SIZE: usize = 8 << 20;
const MIN: usize = 16 << 10;
const MAX: usize = 256 << 10;
const MAX_LOG: usize = 64 << 10;
const MAX_LINE: usize = 4096;
const INSERT: &[u8] = b"independent-edit-before-the-old-suffix";

fn require(ok: bool, reason: &'static str) -> Result<()> {
    ok.then_some(()).ok_or_else(|| reason.into())
}

#[derive(Clone, Copy)]
enum Shape {
    Interior,
    Sparse,
    Prefix,
}

const SHAPES: [Shape; 3] = [Shape::Interior, Shape::Sparse, Shape::Prefix];

impl Shape {
    fn label(self) -> &'static str {
        match self {
            Self::Interior => "interior",
            Self::Sparse => "sparse-edit",
            Self::Prefix => "inserted-prefix",
        }
    }

    fn variant(self) -> &'static str {
        match self {
            Self::Interior => "interior-insert",
            _ => self.label(),
        }
    }

    fn fixture(self) -> (Vec<u8>, Vec<u8>) {
        let mut word = match self {
            Self::Interior => 0x6f42_6344_e24d_9371u64,
            Self::Sparse => 0x9fd9_7264_b655_2e1d,
            Self::Prefix => 0x7284_4c75_3fda_901b,
        };
        let mut original = vec![0; SIZE];
        for word_bytes in original.as_chunks_mut::<8>().0 {
            word ^= word << 13;
            word ^= word >> 7;
            word ^= word << 17;
            word_bytes.copy_from_slice(&word.to_le_bytes());
        }
        let mut edited = Vec::with_capacity(SIZE + INSERT.len());
        match self {
            Self::Sparse => {
                edited.extend_from_slice(&original);
                for offset in [65_537, 1_048_909, 3_146_283, 6_292_233] {
                    edited[offset] = !edited[offset];
                }
            }
            Self::Interior | Self::Prefix => {
                let at = if matches!(self, Self::Interior) {
                    4093
                } else {
                    0
                };
                edited.extend_from_slice(&original[..at]);
                edited.extend_from_slice(INSERT);
                edited.extend_from_slice(&original[at..]);
            }
        }
        (original, edited)
    }
}

type Chunk = ([u8; 32], usize);

// Independent CDC v1 boundary scan. Ignore each chunk's first 16 KiB and
// reset the recurrence at every cut. A final short chunk remains valid.
fn chunks(data: &[u8], gear: &[u32; 256]) -> Vec<Chunk> {
    let mut order = Vec::new();
    let (mut start, mut state) = (0, 0u32);
    for (index, &byte) in data.iter().enumerate() {
        if index - start >= MIN {
            state = (state << 1).wrapping_add(gear[usize::from(byte)]);
            let length = index - start + 1;
            if (state & 0xffff) == 0 || length == MAX {
                order.push((Sha256::digest(&data[start..=index]).into(), length));
                start = index + 1;
                state = 0;
            }
        }
    }
    if start < data.len() {
        order.push((Sha256::digest(&data[start..]).into(), data.len() - start));
    }
    order
}

fn varint_bytes(n: usize) -> usize {
    ((usize::BITS - n.leading_zeros()) as usize)
        .div_ceil(7)
        .max(1)
}

fn digest_field_bytes(size: usize) -> usize {
    // SHA-256 hex field: 1-byte tag, 1-byte length, 64 bytes.
    // Then a 1-byte size tag and its positive varint. Include the outer
    // message tag and length for each occurrence of the digest.
    let digest = 67 + varint_bytes(size);
    1 + varint_bytes(digest) + digest
}

fn mapping(size: usize, chunks: &[Chunk], pages: u64) -> Value {
    let payload: usize = chunks.iter().map(|chunk| digest_field_bytes(chunk.1)).sum();
    json!({
        "rpc_calls": 1,
        "chunks": chunks.len(),
        "request_protobuf_bytes": digest_field_bytes(size) + 2,
        "response_messages": pages,
        "response_protobuf_bytes": payload,
        "response_grpc_record_bytes": payload as u64 + 5 * pages,
        "chunking_function": 0,
    })
}

struct Fixture {
    shape: Shape,
    hashes: [String; 2],
    sizes: [usize; 2],
    orders: [Vec<Chunk>; 2],
}

impl Fixture {
    fn derive(shape: Shape) -> Self {
        let gear = std::array::from_fn(|index| {
            let digest = Sha256::digest([index as u8]);
            u32::from_le_bytes([digest[0], digest[1], digest[2], digest[3]])
        });
        let (a, b) = shape.fixture();
        Self {
            shape,
            hashes: [
                format!("{:x}", Sha256::digest(&a)),
                format!("{:x}", Sha256::digest(&b)),
            ],
            sizes: [a.len(), b.len()],
            orders: [chunks(&a, &gear), chunks(&b, &gear)],
        }
    }

    fn expected(&self, port: u64, limit: Option<u64>, pages: [u64; 2]) -> (Value, u64) {
        let [a, b] = &self.orders;
        let available: HashSet<_> = a.iter().collect();
        let absent: Vec<_> = b.iter().filter(|key| !available.contains(*key)).collect();
        let missing: HashSet<_> = absent.iter().copied().collect();
        let before: usize = available.iter().map(|key| key.1).sum();
        let fetch: usize = missing.iter().map(|key| key.1).sum();
        let absent_bytes: usize = absent.iter().map(|key| key.1).sum();
        let aligned: usize = a
            .iter()
            .rev()
            .zip(b.iter().rev())
            .take_while(|(a, b)| a == b)
            .map(|(key, _)| key.1)
            .sum();
        let [size_a, size_b] = self.sizes;
        let mut value = json!({
            "schema": "forge-chunk-reuse-v1",
            "variant": self.shape.variant(),
            "port": port,
            "logical_a_bytes": size_a,
            "logical_b_bytes": size_b,
            "sha256_a": self.hashes[0],
            "sha256_b": self.hashes[1],
            "capabilities_calls": 1,
            "upload_calls": 2,
            "mapping_a": mapping(size_a, a, pages[0]),
            "mapping_b": mapping(size_b, b, pages[1]),
            "a_chunk_read_calls": available.len(),
            "a_chunk_bytes_requested": before,
            "a_chunk_payload_bytes_received": before,
            "b_missing_from_a_chunk_positions": absent.len(),
            "b_unique_chunk_digests_missing_from_a": missing.len(),
            "b_unique_missing_chunk_bytes": fetch,
            "b_chunk_read_calls": missing.len(),
            "b_chunk_bytes_requested": fetch,
            "b_chunk_payload_bytes_received": fetch,
            "b_reused_bytes": size_b - fetch,
            "b_reused_from_a_bytes": size_b - absent_bytes,
            "b_repeated_new_chunk_bytes": absent_bytes - fetch,
            "aligned_suffix_bytes": aligned,
        });
        if let Some(limit) = limit {
            value["chunk_transfer_limit"] = json!(limit);
        }
        (value, (before + fetch) as u64)
    }
}

fn number(value: &Value, name: &str) -> Result<u64> {
    value[name]
        .as_u64()
        .ok_or_else(|| format!("missing or invalid {name}").into())
}

fn validate_receipt(value: &Value, fixture: &Fixture) -> Result<(u64, u64)> {
    let port = number(value, "port")?;
    require((1..=u64::from(u16::MAX)).contains(&port), "invalid port")?;
    // Legacy serial receipts omit the limit. New receipts must name an
    // implemented transfer bound. Null does not stand in for a legacy field.
    let limit = value
        .get("chunk_transfer_limit")
        .map(|_| number(value, "chunk_transfer_limit"))
        .transpose()?;
    require(
        matches!(limit, None | Some(1 | 4)),
        "unsupported transfer limit",
    )?;
    let pages = [
        number(&value["mapping_a"], "response_messages")?,
        number(&value["mapping_b"], "response_messages")?,
    ];
    require(
        pages.iter().all(|n| (1..=1024).contains(n)),
        "invalid mapping page count",
    )?;
    let (expected, segment) = fixture.expected(port, limit, pages);
    if value != &expected {
        for (key, field) in expected.as_object().unwrap() {
            if value.get(key) != Some(field) {
                return Err(format!("incorrect or missing receipt field {key}").into());
            }
        }
        return Err("unexpected receipt field".into());
    }
    require(
        number(value, "b_chunk_bytes_requested")? > 0
            && number(value, "b_reused_from_a_bytes")? > 0
            && number(value, "aligned_suffix_bytes")? > 0,
        "receipt has no partial chunk reuse",
    )?;
    Ok((port, segment))
}

fn next<'a>(lines: &mut impl Iterator<Item = &'a str>) -> Result<&'a str> {
    let line = lines.next().ok_or("truncated console archive")?;
    require(
        !line.is_empty() && line.len() <= MAX_LINE,
        "invalid console line length",
    )?;
    Ok(line)
}

fn marker<'a>(lines: &mut impl Iterator<Item = &'a str>, expected: &str) -> Result<()> {
    let line = next(lines)?;
    if line != expected {
        return Err(format!("expected console marker {expected}").into());
    }
    Ok(())
}

fn boot_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, byte)| match i {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
        && id != "00000000-0000-0000-0000-000000000000"
}

fn verify(text: &str, fixtures: &[Fixture; 3]) -> Result<Value> {
    require(
        text.len() <= MAX_LOG && text.ends_with('\n'),
        "invalid console archive length",
    )?;
    let mut lines = text.lines();
    let header = next(&mut lines)?;
    let kernel = next(&mut lines)?
        .strip_prefix("KERNEL ")
        .ok_or("missing kernel marker")?;
    require(
        header.starts_with("Linux ")
            && header.split_ascii_whitespace().nth(2) == Some(kernel)
            && !kernel.is_empty(),
        "kernel markers disagree",
    )?;
    let mut pids = HashSet::new();
    let mut boot = None;
    let mut port = None;
    let mut last_start = 0;
    for fixture in fixtures {
        let shape = fixture.shape.label();
        let mut fresh = None;
        for phase in ["fresh", "reopen"] {
            marker(&mut lines, &format!("CASE {shape} {phase}"))?;
            let receipt_line = next(&mut lines)?;
            let receipt = evidence_json::parse(receipt_line)?;
            let (endpoint, segment) = validate_receipt(&receipt, fixture)?;
            require(port.is_none_or(|old| old == endpoint), "endpoint changed")?;
            port = Some(endpoint);
            if phase == "fresh" {
                fresh = Some(receipt_line);
            } else {
                require(
                    fresh == Some(receipt_line),
                    "fresh and reopen receipts differ",
                )?;
            }

            let disk = evidence_json::parse(next(&mut lines)?)?;
            require(
                disk.as_object().is_some_and(|fields| fields.len() == 5)
                    && disk["write_amplification"] == Value::Null
                    && disk.get("write_amplification").is_some()
                    && number(&disk, "logical_bytes")? == 0,
                "invalid disk sample",
            )?;
            number(&disk, "read_bytes")?;
            number(&disk, "flushes")?;
            let writes = number(&disk, "write_bytes")?;
            let usage = evidence_json::parse(next(&mut lines)?)?;
            require(
                usage["schema"] == "forge-guest-usage-delta-v1"
                    && usage.as_object().is_some_and(|fields| fields.len() == 14),
                "invalid process sample",
            )?;
            for field in ["user_ticks", "system_ticks", "read_bytes"] {
                number(&usage, field)?;
            }
            let earlier = number(&usage, "before_rss_kib")?;
            let later = number(&usage, "after_rss_kib")?;
            let before_high = number(&usage, "before_hwm_kib")?;
            let after_high = number(&usage, "after_hwm_kib")?;
            require(
                usage["rss_delta_kib"].as_i64().map(i128::from)
                    == Some(i128::from(later) - i128::from(earlier))
                    && usage.get("hwm_growth_kib")
                        == Some(&json!(after_high.checked_sub(before_high))),
                "invalid process memory accounting",
            )?;
            let id = usage["boot_id"]
                .as_str()
                .ok_or("missing guest boot identity")?;
            require(
                boot_id(id) && boot.as_deref().is_none_or(|old| old == id),
                "guest boot identity changed",
            )?;
            boot = Some(id.to_owned());
            let pid = number(&usage, "pid")?;
            let start = number(&usage, "start_ticks")?;
            require(
                pid > 1 && pids.insert(pid) && start > 0 && start >= last_start,
                "invalid owner process sequence",
            )?;
            last_start = start;
            let process_writes = number(&usage, "write_bytes")?;
            if phase == "reopen" {
                require(
                    writes == 0 && process_writes == 0,
                    "reopen wrote data within the sampled interval",
                )?;
            }
            marker(&mut lines, &format!("SEGMENT {segment}"))?;
            if phase == "fresh" {
                marker(&mut lines, "Killed")?;
            }
            marker(&mut lines, &format!("OK {shape} {phase}"))?;
        }
    }
    marker(&mut lines, "OK complete")?;
    marker(&mut lines, "FORGE_VM_EXIT=0")?;
    require(
        lines.next().is_none(),
        "unexpected records after guest exit",
    )?;
    Ok(json!({
        "schema": "forge-chunk-check-v1",
        "verified_variants": fixtures.len(),
        "verified_receipts": pids.len(),
        "matched_reopen_receipts": fixtures.len(),
        "port": port,
    }))
}

fn cli() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    const USAGE: &str = "usage: chunk-check CONSOLE_LOG | chunk-check transfer REPORT.json | chunk-check upload REPORT.json";
    let first = args.next().ok_or(USAGE)?;
    let result = if first == "transfer" || first == "upload" {
        let path = args.next().ok_or(USAGE)?;
        require(args.next().is_none(), USAGE)?;
        let input = File::open(path)?;
        if first == "upload" {
            upload::check_file(input)?
        } else {
            transfer::check_file(input)?
        }
    } else {
        require(args.next().is_none(), USAGE)?;
        let mut text = String::new();
        File::open(first)?
            .take((MAX_LOG + 1) as u64)
            .read_to_string(&mut text)?;
        verify(&text, &SHAPES.map(Fixture::derive))?
    };
    writeln!(io::stdout().lock(), "{result}")?;
    Ok(())
}

fn main() -> ExitCode {
    match cli() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("chunk-check: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small(shape: Shape) -> Fixture {
        // The original repeats its head, and the edit repeats a missing
        // chunk. The last chunk is reusable. Position and transfer counts
        // differ on both sides.
        let head = ([1; 32], 3);
        let edit = ([2; 32], 5);
        let tail = ([3; 32], 7);
        Fixture {
            shape,
            hashes: ["0a".repeat(32), "0b".repeat(32)],
            sizes: [13, 17],
            orders: [vec![head, head, tail], vec![edit, edit, tail]],
        }
    }

    #[test]
    fn checks_repeated_positions_wire_and_exact_schema() {
        let fixture = small(Shape::Sparse);
        for limit in [None, Some(1), Some(4)] {
            let (row, segment) = fixture.expected(19000, limit, [2, 1]);
            assert_eq!(segment, 15);
            assert_eq!(row["a_chunk_read_calls"], 2);
            assert_eq!(row["b_chunk_read_calls"], 1);
            assert_eq!(row["b_missing_from_a_chunk_positions"], 2);
            assert_eq!(row["b_chunk_payload_bytes_received"], 5);
            assert_eq!(row["b_repeated_new_chunk_bytes"], 5);
            assert_eq!(row["b_reused_from_a_bytes"], 7);
            assert_eq!(row["mapping_a"]["response_protobuf_bytes"], 210);
            assert_eq!(row["mapping_a"]["response_grpc_record_bytes"], 220);
            assert_eq!(validate_receipt(&row, &fixture).unwrap(), (19000, 15));

            for (field, changed) in [
                ("b_missing_from_a_chunk_positions", json!(1)),
                ("b_chunk_payload_bytes_received", json!(10)),
                ("sha256_b", json!("different")),
                ("chunk_transfer_limit", json!(3)),
                ("unknown", json!(1)),
            ] {
                let mut bad = row.clone();
                bad[field] = changed;
                assert!(validate_receipt(&bad, &fixture).is_err(), "{field}");
            }
            let mut bad = row.clone();
            bad["mapping_b"]["response_grpc_record_bytes"] = json!(210);
            assert!(validate_receipt(&bad, &fixture).is_err());
            bad = row.clone();
            bad.as_object_mut().unwrap().remove("sha256_a");
            assert!(validate_receipt(&bad, &fixture).is_err());
        }
    }

    fn archive(fixtures: &[Fixture; 3]) -> String {
        let mut rows = vec!["Linux (none) 7.3.9-virt".into(), "KERNEL 7.3.9-virt".into()];
        let mut pid = 40;
        for fixture in fixtures {
            let name = fixture.shape.label();
            let (receipt, segment) = fixture.expected(19012, Some(4), [1, 1]);
            for phase in ["fresh", "reopen"] {
                rows.extend([
                    format!("CASE {name} {phase}"),
                    receipt.to_string(),
                    json!({"read_bytes": 0, "write_bytes": 0, "flushes": 1,
                           "logical_bytes": 0, "write_amplification": null})
                    .to_string(),
                    json!({"schema": "forge-guest-usage-delta-v1", "pid": pid,
                           "start_ticks": pid, "write_bytes": 0, "read_bytes": 0,
                           "user_ticks": 1, "system_ticks": 2,
                           "before_rss_kib": 32, "after_rss_kib": 40, "rss_delta_kib": 8,
                           "before_hwm_kib": 40, "after_hwm_kib": 48, "hwm_growth_kib": 8,
                           "boot_id": "12345678-aaaa-bbbb-cccc-123456789000"})
                    .to_string(),
                    format!("SEGMENT {segment}"),
                ]);
                pid += 1;
                if phase == "fresh" {
                    rows.push("Killed".into());
                }
                rows.push(format!("OK {name} {phase}"));
            }
        }
        rows.extend([
            "OK complete".into(),
            "FORGE_VM_EXIT=0".into(),
            String::new(),
        ]);
        rows.join("\n")
    }

    #[test]
    fn archive_rejects_replayed_process_changed_receipt_and_incomplete_termination() {
        let fixtures = SHAPES.map(small);
        let clean = archive(&fixtures);
        assert_eq!(
            verify(&clean.replace('\n', "\r\n"), &fixtures).unwrap()["verified_receipts"],
            6
        );
        for bad in [
            clean.replacen("\"pid\":41", "\"pid\":40", 1),
            clean.replacen("\"port\":19012", "\"port\":19013", 1),
            clean.replacen(
                "\"chunk_transfer_limit\":4",
                "\"chunk_transfer_limit\":1",
                1,
            ),
            clean.replacen("\"sha256_a\":", "\"sha256_a\":null,\"sha256_a\":", 1),
            clean.replacen("SEGMENT 15", "SEGMENT 14", 1),
            clean.replacen("Killed\n", "", 1),
            clean.replace("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1"),
            clean.trim_end_matches('\n').to_owned(),
            format!("{clean}extra\n"),
        ] {
            assert_ne!(bad, clean);
            assert!(verify(&bad, &fixtures).is_err());
        }
    }

    #[test]
    fn independently_derived_fixture_matches_archived_baseline() {
        let fixture = Fixture::derive(Shape::Interior);
        let (receipt, segment) = fixture.expected(19012, None, [1, 1]);
        assert_eq!(
            receipt["sha256_a"],
            "d2ee2c316e909b30e33de77db0eed608fbf1bae714bc6fa6b177cd7df315cd33"
        );
        assert_eq!(
            receipt["sha256_b"],
            "bfcd828032ea2fac19c87eabd815100dbbd50621c501a4fbc88317a1a27ec2bd"
        );
        assert_eq!(receipt["mapping_b"]["response_protobuf_bytes"], 7416);
        assert_eq!(receipt["b_chunk_payload_bytes_received"], 69_703);
        assert_eq!(segment, 8_458_311);
    }
}
