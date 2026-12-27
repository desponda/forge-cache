//! Bind the count of each digest lane to its exact modification revision.
//! All eight rows share a read cut. Only charged lanes, capacity donors
//! and the lanes of renewed tickets participate in the write fence.
use super::{
    ledger::{self, LANES, Slots},
    record::{self, Key, Usage},
    wire::{Compare, Entry, Op, Txn},
};
use tonic::Status;

// Leave room for eight counters, CONFIG, action accounting and, for
// degraded writes, the queue count. The largest conflict reread fits
// in 66 exact GETs even when all slots have to move.
pub(super) const PAGE: usize = 54;
pub(super) const PAIRS: usize = 26;
type Counts = [u64; LANES];

pub(super) struct Credits {
    slots: [Slots; LANES],
    revisions: [i64; LANES],
}

fn invalid() -> Status {
    Status::data_loss("inconsistent striped receipt accounting")
}

fn digest(bytes: &[u8]) -> Result<&Key, Status> {
    let (key, size) = bytes.split_first_chunk::<32>().ok_or_else(invalid)?;
    if size.len() != 8 {
        return Err(invalid());
    }
    Ok(key)
}

pub(super) fn reads() -> impl Iterator<Item = Vec<u8>> {
    (0..LANES).map(ledger::key)
}

impl Credits {
    pub(super) fn decode(
        rows: &mut Vec<Option<Entry>>,
        usage: &Entry,
        two_copy: bool,
    ) -> Result<(Usage, Box<Self>), Status> {
        let mut account = ledger::decode_actions(&usage.value)?;
        // This row tracks actions only. Other lanes can have advanced even
        // while the action row is still the original, empty bootstrap row.
        if usage.created == usage.revision && account != Usage::default() {
            return Err(invalid());
        }
        let mut state = Box::new(Self {
            slots: [Slots::default(); LANES],
            revisions: [0; LANES],
        });
        for id in (0..LANES).rev() {
            let row = rows.pop().flatten().ok_or_else(invalid)?;
            if row.created != usage.created || row.key != ledger::key(id) {
                return Err(invalid());
            }
            let slots = Slots::decode(id, &row.value)?;
            if row.created == row.revision && slots != Slots::initial() {
                return Err(invalid());
            }
            state.slots[id] = slots;
            state.revisions[id] = row.revision;
        }
        account.blobs = ledger::total(&state.slots)?;
        state.check_rows(rows, usage, two_copy)?;
        Ok((account, state))
    }

    fn check_rows(
        &self,
        rows: &[Option<Entry>],
        usage: &Entry,
        two_copy: bool,
    ) -> Result<(), Status> {
        let mut seen = [0u64; LANES];
        for row in rows.iter().flatten() {
            if two_copy && row.key == record::DEBT_COUNT {
                if row.created != usage.created {
                    return Err(invalid());
                }
                continue;
            }
            let high = if let Some(raw) = row.key.strip_prefix(record::OBJECT_PREFIX) {
                self.observe_receipt(&mut seen, digest(raw)?, row.revision)?
            } else if let Some(raw) = row.key.strip_prefix(record::DEBT_PREFIX) {
                if !two_copy {
                    return Err(invalid());
                }
                self.revisions[ledger::lane(digest(raw)?)] // ticket high water mark
            } else if row.key.starts_with(record::ACTION_PREFIX) {
                usage.revision
            } else {
                return Err(invalid());
            };
            if row.created <= usage.created || row.revision > high {
                return Err(invalid());
            }
        }
        Ok(())
    }

    // The scan walks a live range. Only receipts already present at the
    // snapshot cut may consume its quota. Coverage also checks their total
    // equals the sum of the lane counts, so no lane can finish short.
    pub(super) fn observe_receipt(
        &self,
        seen: &mut Counts,
        key: &Key,
        revision: i64,
    ) -> Result<i64, Status> {
        let id = ledger::lane(key);
        if revision > self.revisions[id] || seen[id] >= self.slots[id].used {
            return Err(invalid());
        }
        seen[id] += 1;
        Ok(self.revisions[id])
    }

    pub(super) fn report(&self) -> serde_json::Value {
        serde_json::Value::Array(
            self.slots
                .iter()
                .enumerate()
                .map(|(id, row)| {
                    serde_json::json!({
                        "lane": id, "used": row.used, "limit": row.limit,
                        "mod_revision": self.revisions[id].to_string()
                    })
                })
                .collect(),
        )
    }

    pub(super) fn publish(
        &self,
        txn: &mut Txn,
        writes: &[(usize, Vec<u8>, Vec<u8>)],
        expected: u64,
    ) -> Result<(), Status> {
        let mut add: Counts = [0; LANES];
        let mut renew = [false; LANES];
        for (_, key, _) in writes {
            if let Some(raw) = key.strip_prefix(record::OBJECT_PREFIX) {
                add[ledger::lane(digest(raw)?)] += 1;
            } else if let Some(raw) = key.strip_prefix(record::DEBT_PREFIX) {
                // Even renewal of an existing ticket moves its revision.
                // Advance the lane's high water mark without double charging.
                renew[ledger::lane(digest(raw)?)] = true;
            } else if key != record::DEBT_COUNT {
                return Err(invalid());
            }
        }
        let next = ledger::charge(self.slots, add)?;
        if ledger::total(&next)? != expected {
            return Err(invalid());
        }
        self.fence(txn, next, renew);
        Ok(())
    }

    pub(super) fn withdraw(
        &self,
        txn: &mut Txn,
        candidates: &[(Key, u64, i64)],
        expected: u64,
    ) -> Result<(), Status> {
        let mut remove: Counts = [0; LANES];
        for (key, _, _) in candidates {
            remove[ledger::lane(key)] += 1;
        }
        let next = ledger::refund(self.slots, remove)?;
        if ledger::total(&next)? != expected {
            return Err(invalid());
        }
        self.fence(txn, next, [false; LANES]);
        Ok(())
    }

    fn fence(&self, txn: &mut Txn, next: [Slots; LANES], renew: [bool; LANES]) {
        for (id, row) in next.into_iter().enumerate() {
            if self.slots[id] != row || renew[id] {
                let key = ledger::key(id);
                txn.conditions
                    .push(Compare::revision(&key, self.revisions[id]));
                txn.ops.push(Op::put(key, row.encode(id)));
            }
        }
    }
}
