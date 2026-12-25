//! Verify an individual transfer receipt independently of the client scheduler.

use super::*;

const MAX_REPORT: u64 = 512 << 10;
const MAX_FRAMES: usize = 4096;
const MAX_BATCH: u64 = (3 << 20) - 1;
const BATCH_ITEMS: usize = 64;
const MAX_TIME: u64 = 90_000_000_000;

type Item<'a> = (usize, &'a Chunk);

fn needed<'a>(chunks: &'a [Chunk], available: &[Chunk]) -> Vec<Item<'a>> {
    let mut seen: HashSet<_> = available.iter().collect();
    let mut offset = 0;
    let mut needed = Vec::new();
    for chunk in chunks {
        if seen.insert(chunk) {
            needed.push((offset, chunk));
        }
        offset += chunk.1;
    }
    needed
}

fn groups(items: &[Item<'_>], limit: usize) -> Result<Vec<std::ops::Range<usize>>> {
    let mut groups = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (i, (_, chunk)) in items.iter().enumerate() {
        require(chunk.1 <= limit, "digest exceeds recorded batch limit")?;
        if i - start == BATCH_ITEMS || bytes + chunk.1 > limit {
            groups.push(start..i);
            start = i;
            bytes = 0;
        }
        bytes += chunk.1;
    }
    if start < items.len() {
        groups.push(start..items.len());
    }
    Ok(groups)
}

fn identity(items: &[Item<'_>]) -> String {
    let mut sha = Sha256::new();
    for (_, (hash, size)) in items {
        for byte in hash {
            let hex = b"0123456789abcdef";
            sha.update([hex[usize::from(byte >> 4)], hex[usize::from(byte & 15)]]);
        }
        sha.update((*size as u64).to_be_bytes());
    }
    format!("{:x}", sha.finalize())
}

fn length_field_bytes(n: usize) -> usize {
    1 + varint_bytes(n) + n
}

fn batch_sizes(items: &[Item<'_>]) -> (usize, usize) {
    // Canonical Forge: SHA-256 enum on the request, and identity
    // successful items with the default compressor and absent status.
    let mut request = 2;
    let mut reply = 0;
    for (_, (_, size)) in items {
        let digest = digest_field_bytes(*size);
        request += digest;
        reply += length_field_bytes(digest + length_field_bytes(*size));
    }
    (request, reply)
}

fn bytestream_sizes(size: usize, frames: &[usize]) -> (usize, usize) {
    let name = "blobs/".len() + 64 + 1 + size.to_string().len();
    let response = frames
        .iter()
        .filter(|&&n| n != 0)
        .map(|&n| length_field_bytes(n))
        .sum();
    (length_field_bytes(name), response)
}

fn verify_phase(phase: &Value, items: &[Item<'_>], batch: Option<usize>) -> Result<usize> {
    let ranges = if let Some(limit) = batch {
        groups(items, limit)?
    } else {
        (0..items.len()).map(|i| i..i + 1).collect()
    };
    let calls = phase["envelopes"]
        .as_array()
        .ok_or("missing transfer envelopes")?;
    require(calls.len() == ranges.len(), "wrong transfer envelope count")?;
    let (mut requests, mut responses, mut messages, mut payload) = (0, 0, 0, 0);
    for (call, range) in calls.iter().zip(ranges) {
        let Some([offset, ordered_digests, request, response, frames]) =
            call.as_array().map(Vec::as_slice)
        else {
            return Err("invalid transfer envelope shape".into());
        };
        let group = &items[range];
        require(
            offset.as_u64() == Some(group[0].0 as u64)
                && ordered_digests.as_str() == Some(identity(group).as_str()),
            "missing, duplicated, or reordered transfer digest group",
        )?;
        let size: usize = group.iter().map(|item| item.1.1).sum();
        let frames = frames.as_array().ok_or("missing payload frame lengths")?;
        require(
            (1..=512).contains(&frames.len()) && frames.len() <= MAX_FRAMES - messages,
            "invalid transfer frame count",
        )?;
        let mut lengths = Vec::with_capacity(frames.len());
        let mut remaining = size;
        for frame in frames {
            let count = frame.as_u64().ok_or("invalid payload frame length")?;
            require(
                count <= remaining as u64,
                "transfer payload exceeds requested bytes",
            )?;
            remaining -= count as usize;
            lengths.push(count as usize);
        }
        require(remaining == 0, "short transfer payload")?;
        let (expected_request, expected_response) = if batch.is_some() {
            require(
                lengths.len() == 1,
                "batch request requires exactly one response",
            )?;
            batch_sizes(group)
        } else {
            require(
                lengths.iter().all(|&n| length_field_bytes(n) <= 1 << 20),
                "ByteStream frame exceeds decoder cap",
            )?;
            bytestream_sizes(size, &lengths)
        };
        require(
            request.as_u64() == Some(expected_request as u64)
                && response.as_u64() == Some(expected_response as u64),
            "incorrect protobuf envelope byte accounting",
        )?;
        requests += expected_request;
        responses += expected_response;
        messages += lengths.len();
        payload += size;
    }

    for (name, expected) in [
        ("rpc_calls", calls.len()),
        ("chunks_fetched", items.len()),
        ("payload_bytes", payload),
        ("request_protobuf_bytes", requests),
        ("response_protobuf_bytes", responses),
        ("response_messages", messages),
        ("request_grpc_record_bytes", requests + 5 * calls.len()),
        ("response_grpc_record_bytes", responses + 5 * messages),
    ] {
        if number(phase, name)? != expected as u64 {
            return Err(format!("incorrect {name} in transfer phase").into());
        }
    }
    require(
        phase.as_object().is_some_and(|fields| fields.len() == 10)
            && (1..=MAX_TIME).contains(&number(phase, "elapsed_ns")?),
        "unexpected transfer phase field or invalid elapsed_ns",
    )?;
    Ok(calls.len())
}

fn check(value: &Value, fixture: &Fixture) -> Result<Value> {
    require(
        value["schema"] == "forge-chunk-reuse-transfer-v1",
        "invalid transfer schema",
    )?;
    let width = number(value, "chunk_transfer_limit")?;
    let batch = match value["read_method"].as_str() {
        Some("bytestream")
            if matches!(width, 1 | 4) && value.get("batch_payload_limit") == Some(&Value::Null) =>
        {
            None
        }
        Some("batch-read-blobs") if width == 1 => {
            let limit = number(value, "batch_payload_limit")?;
            require((1..=MAX_BATCH).contains(&limit), "invalid batch byte limit")?;
            Some(limit as usize)
        }
        _ => return Err("invalid transfer method or limit".into()),
    };
    let [a, b] = &fixture.orders;
    let items_a = needed(a, &[]);
    let items_b = needed(b, a);
    let reads_a = verify_phase(&value["download_a"], &items_a, batch)?;
    let reads_b = verify_phase(&value["download_b"], &items_b, batch)?;
    require(
        number(value, "a_chunk_read_calls")? == reads_a as u64
            && number(value, "b_chunk_read_calls")? == reads_b as u64,
        "top-level RPC counts disagree with transfer envelopes",
    )?;
    // Reuse the exact fixture, map and logical checks. Only the number of
    // RPCs has changed. It is checked above against the independent plan.
    let mut legacy = value.clone();
    for name in [
        "read_method",
        "batch_payload_limit",
        "download_a",
        "download_b",
    ] {
        legacy
            .as_object_mut()
            .ok_or("expected receipt object")?
            .remove(name);
    }
    legacy["schema"] = json!("forge-chunk-reuse-v1");
    legacy["a_chunk_read_calls"] = json!(items_a.len());
    legacy["b_chunk_read_calls"] = json!(items_b.len());
    let (port, _) = validate_receipt(&legacy, fixture)?;
    Ok(json!({
        "schema": "forge-chunk-transfer-check-v1",
        "variant": fixture.shape.variant(),
        "port": port,
        "a_rpc_calls": reads_a,
        "b_rpc_calls": reads_b,
    }))
}

pub(super) fn check_file(input: File) -> Result<Value> {
    let mut text = String::new();
    input.take(MAX_REPORT + 1).read_to_string(&mut text)?;
    require(
        text.len() as u64 <= MAX_REPORT && text.ends_with('\n'),
        "invalid transfer report length or termination",
    )?;
    let value = evidence_json::parse(&text)?;
    let shape = SHAPES
        .into_iter()
        .find(|shape| value["variant"] == shape.variant())
        .ok_or("unknown transfer variant")?;
    check(&value, &Fixture::derive(shape))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Fixture {
        let head = ([1; 32], 3);
        let middle = ([2; 32], 5);
        let tail = ([3; 32], 7);
        let edit = ([4; 32], 2);
        Fixture {
            shape: Shape::Sparse,
            hashes: ["01".repeat(32), "02".repeat(32)],
            sizes: [18, 14],
            orders: [vec![head, middle, head, tail], vec![head, edit, edit, tail]],
        }
    }

    fn phase(items: &[Item<'_>], batch: bool, first: bool) -> Value {
        let (ranges, payload, chunks) = match (batch, first) {
            (true, true) => (
                vec![(0..2, 142, 156, vec![8]), (2..3, 72, 81, vec![7])],
                15,
                3,
            ),
            (true, false) => (vec![(0..1, 72, 76, vec![2])], 2, 1),
            (false, true) => (
                vec![
                    (0..1, 74, 7, vec![1, 2]),
                    (1..2, 74, 7, vec![5]),
                    (2..3, 74, 9, vec![7]),
                ],
                15,
                3,
            ),
            (false, false) => (vec![(0..1, 74, 4, vec![2])], 2, 1),
        };
        let request: usize = ranges.iter().map(|entry| entry.1).sum();
        let response: usize = ranges.iter().map(|entry| entry.2).sum();
        let messages: usize = ranges.iter().map(|entry| entry.3.len()).sum();
        let envelopes: Vec<_> = ranges
            .iter()
            .map(|(range, request, response, frames)| {
                let group = &items[range.clone()];
                json!([group[0].0, identity(group), request, response, frames])
            })
            .collect();
        json!({
            "rpc_calls": envelopes.len(), "chunks_fetched": chunks, "payload_bytes": payload,
            "request_protobuf_bytes": request, "response_protobuf_bytes": response,
            "response_messages": messages, "request_grpc_record_bytes": request + 5 * envelopes.len(),
            "response_grpc_record_bytes": response + 5 * messages, "elapsed_ns": 500,
            "envelopes": envelopes,
        })
    }

    fn report(fixture: &Fixture, batch: bool) -> Value {
        let [a, b] = &fixture.orders;
        let (mut report, _) = fixture.expected(19012, Some(if batch { 1 } else { 4 }), [1, 1]);
        report["schema"] = json!("forge-chunk-reuse-transfer-v1");
        report["read_method"] = json!(if batch {
            "batch-read-blobs"
        } else {
            "bytestream"
        });
        report["batch_payload_limit"] = if batch { json!(8) } else { Value::Null };
        report["download_a"] = phase(&needed(a, &[]), batch, true);
        report["download_b"] = phase(&needed(b, a), batch, false);
        report["a_chunk_read_calls"] = report["download_a"]["rpc_calls"].clone();
        report["b_chunk_read_calls"] = report["download_b"]["rpc_calls"].clone();
        report
    }

    #[test]
    fn reconciles_batch_and_parallel_wire_counts_independently() {
        let fixture = fixture();
        for batch in [false, true] {
            let value = report(&fixture, batch);
            let verified = check(&value, &fixture).unwrap();
            assert_eq!(verified["a_rpc_calls"], if batch { 2 } else { 3 });
            assert_eq!(verified["b_rpc_calls"], 1);
        }
    }

    #[test]
    fn rejects_duplicate_missing_short_and_excess_transfer_evidence() {
        let fixture = fixture();
        for batch in [false, true] {
            let valid = report(&fixture, batch);
            let mut duplicate = valid.clone();
            duplicate["download_a"]["envelopes"][1] = valid["download_a"]["envelopes"][0].clone();
            assert!(check(&duplicate, &fixture).is_err());

            let mut missing = valid.clone();
            missing["download_a"]["envelopes"]
                .as_array_mut()
                .unwrap()
                .pop();
            assert!(check(&missing, &fixture).is_err());

            for frames in [json!([1]), json!([3]), json!([u64::MAX])] {
                let mut interrupted = valid.clone();
                interrupted["download_b"]["envelopes"][0][4] = frames;
                assert!(check(&interrupted, &fixture).is_err());
            }
            let mut tampered = valid.clone();
            tampered["download_b"]["envelopes"][0][3] = json!(999);
            assert!(check(&tampered, &fixture).is_err());
        }
    }
}
