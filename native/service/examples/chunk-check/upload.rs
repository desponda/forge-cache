//! Upload fixture and byte ledger, independent of the RPC producer.

use super::*;
use std::collections::BTreeSet;

struct Plan<'a> {
    fixture: &'a Fixture,
    cold_keys: Vec<&'a Chunk>,
    edit_keys: Vec<&'a Chunk>,
    missing: Vec<&'a Chunk>,
}

impl<'a> Plan<'a> {
    fn new(fixture: &'a Fixture) -> Result<Self> {
        let [base, edit] = &fixture.orders;
        let before: BTreeSet<_> = base.iter().collect();
        let after: BTreeSet<_> = edit.iter().collect();
        require(
            before.len() == base.len() && after.len() == edit.len(),
            "upload fixture contains repeated chunks",
        )?;
        let missing: Vec<_> = after.difference(&before).copied().collect();
        require(
            !missing.is_empty() && missing.len() < edit.len(),
            "upload fixture needs both missing and reused chunks",
        )?;
        Ok(Self {
            fixture,
            cold_keys: before.union(&after).copied().collect(),
            edit_keys: after.into_iter().collect(),
            missing,
        })
    }

    fn missing_bytes(&self) -> usize {
        self.missing.iter().map(|chunk| chunk.1).sum()
    }

    fn parent(&self, side: usize) -> Value {
        json!({
            "sha256": self.fixture.hashes[side],
            "logical_bytes": self.fixture.sizes[side],
            "chunks": self.fixture.orders[side].len(),
        })
    }
}

fn check_fixture(value: &Value, plan: &Plan<'_>) -> Result<()> {
    require(
        value["workload"] == "chunk-upload-v1"
            && value["variant"] == plan.fixture.shape.variant()
            && value["base"] == plan.parent(0)
            && value["edit"] == plan.parent(1),
        "upload parent identities disagree with the independent fixture",
    )?;
    require(
        number(value, "missing_edit_chunks")? == plan.missing.len() as u64
            && number(value, "reused_edit_payload_bytes")?
                == (plan.fixture.sizes[1] - plan.missing_bytes()) as u64,
        "upload missing or reused payload disagrees with the fixture",
    )
}

const PAGE: usize = 64;
const WRITE_FRAME: usize = 64 << 10;
const MAX_READ_FRAME: usize = 1 << 20;
const MAX_READ_MESSAGES: usize = 1024;
const MAX_RECEIPT: u64 = 64 << 10;

#[derive(Default)]
struct Traffic {
    calls: usize,
    requests: usize,
    request_protobuf: usize,
    sent_payload: usize,
    received_payload: usize,
}

impl Traffic {
    fn request(&mut self, messages: usize, protobuf: usize) {
        self.calls += 1;
        self.requests += messages;
        self.request_protobuf += protobuf;
    }

    fn find(&mut self, sizes: impl ExactSizeIterator<Item = usize>) {
        let calls = sizes.len().div_ceil(PAGE);
        self.calls += calls;
        self.requests += calls;
        // Every FindMissingBlobs request sets SHA256, including later pages.
        self.request_protobuf += calls * 2 + sizes.map(digest_field_bytes).sum::<usize>();
    }

    fn put(&mut self, size: usize) {
        let messages = size.div_ceil(WRITE_FRAME);
        let resource = "uploads/chunk-upload-v1/blobs/".len() + 64 + 1 + size.to_string().len();
        let mut protobuf = field_bytes(resource) + 2; // First resource and final finish_write.
        for offset in (0..size).step_by(WRITE_FRAME) {
            protobuf += field_bytes((size - offset).min(WRITE_FRAME));
            if offset != 0 {
                protobuf += 1 + varint_bytes(offset);
            }
        }
        self.request(messages, protobuf);
        self.sent_payload += size;
    }

    fn read(&mut self, size: usize) {
        let resource = "blobs/".len() + 64 + 1 + size.to_string().len();
        self.request(1, field_bytes(resource));
        self.received_payload += size;
    }

    fn record_bytes(&self) -> usize {
        self.request_protobuf + 5 * self.requests
    }

    fn json(&self, responses: usize) -> Value {
        json!({
            "rpc_calls": self.calls,
            "request_messages": self.requests,
            "request_payload_bytes": self.sent_payload,
            "request_protobuf_bytes": self.request_protobuf,
            "request_grpc_record_bytes": self.record_bytes(),
            "response_messages": responses,
            "response_payload_bytes": self.received_payload,
        })
    }
}

fn field_bytes(len: usize) -> usize {
    1 + varint_bytes(len) + len
}

impl Plan<'_> {
    fn ledger(&self, alias_responses: usize, read_responses: [usize; 2]) -> [Value; 2] {
        let [base, edit] = self.fixture.sizes;
        let mut preflight = Traffic::default();
        preflight.request(1, 0); // GetCapabilities has an empty request.
        preflight.find([base, edit].into_iter());
        let control_preflight = preflight.json(preflight.calls);
        preflight.find(self.cold_keys.iter().map(|chunk| chunk.1));

        let mut seed = Traffic::default();
        seed.put(base);
        let mut full_edit = Traffic::default();
        full_edit.put(edit);

        let mut alias = Traffic::default();
        alias.request(1, digest_field_bytes(base) + 2);
        let mut presence = Traffic::default();
        presence.find(self.edit_keys.iter().map(|chunk| chunk.1));
        presence.find([edit].into_iter());
        let mut missing = Traffic::default();
        for chunk in &self.missing {
            missing.put(chunk.1);
        }
        let mut register = Traffic::default();
        let ordered_edit = &self.fixture.orders[1];
        register.request(
            ordered_edit.len().div_ceil(PAGE),
            digest_field_bytes(edit)
                + 2
                + ordered_edit
                    .iter()
                    .map(|chunk| digest_field_bytes(chunk.1))
                    .sum::<usize>(),
        );

        let mut reads = Traffic::default();
        reads.read(base);
        reads.read(edit);
        [
            json!({
                "preflight": control_preflight,
                "seed_upload": seed.json(1),
                "edit_upload": full_edit.json(1),
                "edit_request_grpc_record_bytes": full_edit.record_bytes(),
                "verified_parent_reads": reads.json(read_responses[0]),
            }),
            json!({
                "preflight": preflight.json(preflight.calls),
                "seed_upload": seed.json(1),
                "seed_alias_mapping": alias.json(alias_responses),
                "edit_find_missing": presence.json(presence.calls),
                "missing_chunk_uploads": missing.json(missing.calls),
                "register": register.json(1),
                "edit_request_grpc_record_bytes":
                    presence.record_bytes() + missing.record_bytes() + register.record_bytes(),
                "verified_parent_reads": reads.json(read_responses[1]),
            }),
        ]
    }
}

fn match_fields(value: &Value, expected: &Value, name: &str) -> Result<()> {
    let fields = expected.as_object().expect("expected fields are an object");
    if value
        .as_object()
        .is_none_or(|actual| actual.len() != fields.len())
    {
        return Err(format!("unexpected or missing fields in {name}").into());
    }
    for (field, expected) in fields {
        if value.get(field) != Some(expected) {
            return Err(format!("{name}.{field} disagrees with the upload ledger").into());
        }
    }
    Ok(())
}

fn verify(value: &Value, fixture: &Fixture) -> Result<Value> {
    let plan = Plan::new(fixture)?;
    require(
        value.as_object().is_some_and(|fields| fields.len() == 8),
        "unexpected or missing upload receipt fields",
    )?;
    check_fixture(value, &plan)?;

    let alias = number(&value["mapping"]["seed_alias_mapping"], "response_messages")?;
    require(
        (1..=fixture.orders[0].len() as u64).contains(&alias),
        "invalid seed mapping frame count",
    )?;
    let min_read: usize = fixture
        .sizes
        .iter()
        .map(|size| size.div_ceil(MAX_READ_FRAME - 1 - varint_bytes(MAX_READ_FRAME)))
        .sum();
    let mut reads = [0; 2];
    for (slot, owner) in reads.iter_mut().zip(["control", "mapping"]) {
        let frames = number(&value[owner]["verified_parent_reads"], "response_messages")?;
        require(
            (min_read as u64..=(2 * MAX_READ_MESSAGES) as u64).contains(&frames),
            "invalid parent read frame count",
        )?;
        *slot = frames as usize;
    }
    let [control, mapping] = plan.ledger(alias as usize, reads);
    match_fields(&value["control"], &control, "control")?;
    match_fields(&value["mapping"], &mapping, "mapping")?;

    Ok(json!({
        "schema": "forge-chunk-upload-check-v1",
        "variant": fixture.shape.variant(),
        "control_edit_request_grpc_record_bytes": control["edit_request_grpc_record_bytes"],
        "mapping_edit_request_grpc_record_bytes": mapping["edit_request_grpc_record_bytes"],
        "missing_edit_chunks": plan.missing.len(),
        "missing_edit_payload_bytes": plan.missing_bytes(),
        "parent_read_payload_bytes_per_owner": fixture.sizes.iter().sum::<usize>(),
    }))
}

fn parse(mut input: impl Read) -> Result<Value> {
    let mut text = String::new();
    input
        .by_ref()
        .take(MAX_RECEIPT + 1)
        .read_to_string(&mut text)?;
    require(
        text.len() as u64 <= MAX_RECEIPT,
        "upload receipt exceeds 64 KiB",
    )?;
    let line = text
        .strip_suffix('\n')
        .ok_or("unterminated upload receipt")?;
    require(
        !line.contains(['\n', '\r']),
        "expected one upload receipt line",
    )?;
    evidence_json::parse(line)
}

pub(super) fn check_file(input: impl Read) -> Result<Value> {
    let value = parse(input)?;
    let variant = value["variant"].as_str().ok_or("missing upload variant")?;
    let shape = SHAPES
        .into_iter()
        .find(|shape| shape.variant() == variant)
        .ok_or("unknown upload variant")?;
    verify(&value, &Fixture::derive(shape))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(fixture: &Fixture) -> Value {
        let plan = Plan::new(fixture).unwrap();
        let [control, mapping] = plan.ledger(2, [257, 257]);
        json!({
            "workload": "chunk-upload-v1",
            "variant": fixture.shape.variant(),
            "base": plan.parent(0),
            "edit": plan.parent(1),
            "missing_edit_chunks": plan.missing.len(),
            "reused_edit_payload_bytes": fixture.sizes[1] - plan.missing_bytes(),
            "control": control,
            "mapping": mapping,
        })
    }

    #[test]
    fn fixture_matches_independently_encoded_write_records() {
        // Fixtures were scanned independently and their request envelopes
        // encoded from the vendored protobuf field numbers.
        for (shape, count, missing, control_records, mapping_records) in [
            (Shape::Interior, 1, 69_703, 8_390_520, 84_839),
            (Shape::Sparse, 4, 333_444, 8_390_470, 348_370),
            (Shape::Prefix, 1, 112_337, 8_390_520, 127_331),
        ] {
            let fixture = Fixture::derive(shape);
            let checked = verify(&receipt(&fixture), &fixture).unwrap();
            assert_eq!(checked["missing_edit_chunks"], count);
            assert_eq!(checked["missing_edit_payload_bytes"], missing);
            assert_eq!(
                checked["control_edit_request_grpc_record_bytes"],
                control_records
            );
            assert_eq!(
                checked["mapping_edit_request_grpc_record_bytes"],
                mapping_records
            );
        }
    }

    #[test]
    fn refuses_tampered_identity_omission_and_self_consistent_forged_accounting() {
        let fixture = Fixture::derive(Shape::Interior);
        let original = receipt(&fixture);

        for (path, replacement) in [
            ("/edit/sha256", json!(fixture.hashes[0])),
            ("/missing_edit_chunks", json!(0)),
            (
                "/mapping/verified_parent_reads/response_payload_bytes",
                json!(8_388_608),
            ),
            (
                "/mapping/verified_parent_reads/response_messages",
                json!(17),
            ),
            ("/mapping/seed_alias_mapping/response_messages", json!(104)),
            ("/mapping/register/request_messages", json!(1)),
        ] {
            let mut changed = original.clone();
            *changed.pointer_mut(path).unwrap() = replacement;
            assert!(verify(&changed, &fixture).is_err(), "{path}");
        }

        let mut changed = original.clone();
        let writes = &mut changed["mapping"]["missing_chunk_uploads"];
        for field in [
            "request_payload_bytes",
            "request_protobuf_bytes",
            "request_grpc_record_bytes",
        ] {
            writes[field] = json!(writes[field].as_u64().unwrap() + 1);
        }
        changed["mapping"]["edit_request_grpc_record_bytes"] = json!(84_840);
        changed["reused_edit_payload_bytes"] = json!(fixture.sizes[1] - 69_704);
        assert!(verify(&changed, &fixture).is_err());

        let mut changed = original;
        changed["mapping"]
            .as_object_mut()
            .unwrap()
            .remove("edit_find_missing");
        assert!(verify(&changed, &fixture).is_err());
    }

    #[test]
    fn receipt_requires_one_bounded_line_with_unique_fields() {
        for invalid in [
            "{}",
            "{}\n{}\n",
            "{\n}\n",
            "{\"owner\":{\"rpc_calls\":1,\"rpc_calls\":1}}\n",
        ] {
            assert!(parse(invalid.as_bytes()).is_err(), "{invalid:?}");
        }
        assert!(parse(&vec![b'a'; MAX_RECEIPT as usize + 1][..]).is_err());
        assert!(parse(b"{}\n".as_slice()).is_ok());
    }
}
