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
    pub(in crate::frontend::cluster) async fn read_action(
        &self,
        key: Key,
        size: u64,
    ) -> Result<(Vec<u8>, ActionLookup), Status> {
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
        let data = record::open_action(&row.key, &row.value)?;
        let len = data.len() as u64;
        snapshot.usage.put_action(Some(len), len)?;
        let lookup = ActionLookup {
            epoch: snapshot.epoch.revision,
            action,
            revision: row.revision,
            prefetch: hint
                .filter(|(revision, _)| *revision == row.revision)
                .map(|(_, receipts)| Box::new((receipts, snapshot))),
        };
        Ok((data.to_vec(), lookup))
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
