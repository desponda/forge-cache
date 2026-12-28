//! A warm file-only lookup can ask for its action and up to sixteen
//! receipts at one linearizable cut. Only the keys come from the hint.

use super::{Blob, Catalog, Key, ReceiptState, Snapshot, invalid, record};
use crate::frontend::cluster::catalog::hints::MAX_OUTPUTS;
use std::sync::Arc;
use tonic::Status;

type Prefetch = (Arc<[Blob]>, Snapshot);

pub(in crate::frontend::cluster) struct ActionLookup {
    pub(in crate::frontend::cluster) epoch: i64,
    action: Blob,
    revision: i64,
    prefetch: Option<Box<Prefetch>>,
}

impl Catalog {
    pub(in crate::frontend::cluster) async fn read_action<T>(
        &self,
        key: Key,
        size: u64,
        decode: impl FnOnce(&[u8]) -> Result<T, Status>,
    ) -> Result<(T, ActionLookup), Status> {
        let action = (key, size);
        let hint = self.hints.get(action);
        let mut keys = vec![record::action_key(key, size)];
        if let Some((_, receipts)) = &hint {
            keys.extend(
                receipts
                    .iter()
                    .map(|&(hash, len)| record::object_key(hash, len)),
            );
        }
        let mut snapshot = self.snapshot(&keys).await?;
        // Remove the action before validating the receipt count and seals.
        // The pinned client has already checked row identity and cardinality.
        if snapshot.rows.len() != keys.len() {
            return Err(invalid());
        }
        let row = snapshot.rows.remove(0);
        // Drop an obsolete query even when the new action has no eligible
        // hint, so a retired or larger action stops fetching unrelated rows.
        if let Some((revision, _)) = &hint
            && row.as_ref().map(|r| r.revision) != Some(*revision)
        {
            self.hints.discard(action, *revision);
        }
        let row = row.ok_or_else(|| Status::not_found("missing action"))?;
        let result = decode_action(&row.key, &row.value, snapshot.usage, decode)?;
        let lookup = ActionLookup {
            epoch: snapshot.epoch.revision,
            action,
            revision: row.revision,
            prefetch: hint
                .filter(|(revision, _)| *revision == row.revision)
                .map(|(_, receipts)| Box::new((receipts, snapshot))),
        };
        Ok((result, lookup))
    }

    pub(in crate::frontend::cluster) async fn file_receipts(
        &self,
        lookup: &ActionLookup,
        outputs: &[Blob],
    ) -> Result<ReceiptState, Status> {
        // The closure is a set, so two decodes can enumerate the same files
        // in a different order. The implicit empty object has no receipt.
        if let Some((keys, snapshot)) = lookup.prefetch.as_deref()
            && outputs.len() <= MAX_OUTPUTS + 1
        {
            let current = super::distinct(outputs);
            if keys.len() == current.len() && current.iter().all(|item| keys.contains(item)) {
                self.validate_receipts(snapshot)?;
                snapshot.check_hit(keys)?;
                if snapshot.rows.iter().any(Option::is_none) {
                    return Err(Status::not_found("object is not published"));
                }
                return Ok(ReceiptState::at(&snapshot.epoch));
            }
        }
        // A miss, eviction or changed action takes the ordinary paged path.
        // Errors on matching rows are definitive and never trigger a replay.
        self.require_outputs(outputs, false).await
    }

    pub(in crate::frontend::cluster) fn remember_files(
        &self,
        lookup: &ActionLookup,
        outputs: impl Iterator<Item = Blob>,
    ) {
        if lookup.prefetch.is_some() {
            return;
        }
        // Closure::payloads is already distinct. Do not retain any payload,
        // result bytes, placement decision or proof in the table.
        let keys: Vec<_> = outputs
            .filter(|item| item.1 != 0)
            .take(MAX_OUTPUTS + 1)
            .collect();
        self.hints.remember(lookup.action, lookup.revision, &keys);
    }
}

// Borrow the sealed row only for synchronous validation and decoding.
fn decode_action<T>(
    key: &[u8],
    row: &[u8],
    usage: record::Usage,
    decode: impl FnOnce(&[u8]) -> Result<T, Status>,
) -> Result<T, Status> {
    let payload = record::open_action(key, row)?;
    let len = payload.len() as u64;
    usage.put_action(Some(len), len)?;
    decode(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        action_record,
        actions::Stored,
        api::{ActionResult, Digest, ExecutedActionMetadata, OutputDirectory},
    };
    use prost::Message;

    fn usage_for(payload: &[u8]) -> record::Usage {
        record::Usage {
            actions: 1,
            action_bytes: payload.len() as u64,
            ..Default::default()
        }
    }

    fn assert_decoded_payload(payload: &[u8], expected: &ActionResult) -> Stored {
        let key = record::action_key([7; 32], 1);
        let row = record::seal_action(&key, payload).unwrap();
        let stored = decode_action(&key, &row, usage_for(payload), |input| {
            assert_eq!(input, payload);
            if !input.is_empty() {
                assert_eq!(input.as_ptr(), row[record::HEADER_LEN..].as_ptr());
            }
            Stored::decode(input)
        })
        .unwrap();
        assert_eq!(&stored.result, expected);
        stored
    }

    #[test]
    fn action_decoder_borrows_the_validated_catalog_payload() {
        assert_decoded_payload(&[], &ActionResult::default());
        let legacy = ActionResult {
            exit_code: 7,
            ..Default::default()
        };
        assert_decoded_payload(&legacy.encode_to_vec(), &legacy);

        // At the cap the worker and metadata lengths each use three bytes,
        // plus a one-byte tag each.
        let maximum = ActionResult {
            execution_metadata: Some(ExecutedActionMetadata {
                worker: "w".repeat(record::MAX_PAYLOAD - 8),
                ..Default::default()
            }),
            ..Default::default()
        };
        let payload = maximum.encode_to_vec();
        assert_eq!(payload.len(), record::MAX_PAYLOAD);
        assert_decoded_payload(&payload, &maximum);
    }

    #[test]
    fn tree_action_decoder_borrows_the_payload_and_owns_its_edges() {
        let edge = ([7; 32], 1);
        let result = ActionResult {
            output_directories: vec![OutputDirectory {
                path: "out".into(),
                tree_digest: Some(Digest {
                    hash: "07".repeat(32),
                    size_bytes: 1,
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let payload = action_record::encode_tree(&result.encode_to_vec(), &[edge]).unwrap();
        let stored = assert_decoded_payload(&payload, &result);
        drop(payload);
        assert_eq!(stored.edges.as_deref(), Some([edge].as_slice()));
    }

    #[test]
    fn action_decoder_rejects_bad_catalog_rows_and_malformed_actions() {
        let key = record::action_key([7; 32], 1);
        let payload = b"\x20\x07"; // ActionResult.exit_code = 7.
        let row = record::seal_action(&key, payload).unwrap();
        let usage = usage_for(payload);

        let mut corrupt = row.clone();
        corrupt[record::HEADER_LEN] ^= 1;
        let oversize = vec![0; record::HEADER_LEN + record::MAX_PAYLOAD + 1];
        let wrong_key = record::action_key([8; 32], 1);
        // Seal Tree payload bytes in a valid legacy envelope.
        let tree = action_record::encode_tree(payload, &[([7; 32], 1)]).unwrap();
        let wrong_format = record::seal(&key, &tree);
        for (row_key, bad_row, usage) in [
            (&key, corrupt.as_slice(), usage),
            (&key, &row[..row.len() - 1], usage),
            (&key, oversize.as_slice(), usage),
            (&wrong_key, row.as_slice(), usage),
            (&key, wrong_format.as_slice(), usage_for(&tree)),
            (&key, row.as_slice(), record::Usage::default()),
        ] {
            let error = decode_action::<()>(row_key, bad_row, usage, |_| {
                panic!("invalid catalog data reached the decoder")
            })
            .unwrap_err();
            assert_eq!(error.code(), tonic::Code::DataLoss);
        }

        // An intact legacy envelope can still contain invalid protobuf.
        let malformed = record::seal_action(&key, b"\x20\x80").unwrap();
        let error = decode_action(&key, &malformed, usage, |input| {
            Stored::decode(input).map(|_| ())
        })
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DataLoss);
    }
}
