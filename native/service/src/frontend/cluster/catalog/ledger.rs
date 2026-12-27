//! Accounting for the striped receipt catalog. Each digest has a fixed
//! counter. A full counter can fund new receipts by moving unused capacity
//! from other counters in the same transaction.

use super::record::{self, Key, MAX_BLOBS, USAGE_KEY, Usage};
use std::cmp::Reverse;
use tonic::Status;

pub(super) const LANES: usize = 8;
const KEYS: [&[u8]; LANES] = [
    b"/forge/v1/slots/0",
    b"/forge/v1/slots/1",
    b"/forge/v1/slots/2",
    b"/forge/v1/slots/3",
    b"/forge/v1/slots/4",
    b"/forge/v1/slots/5",
    b"/forge/v1/slots/6",
    b"/forge/v1/slots/7",
];

pub(super) fn key(lane: usize) -> Vec<u8> {
    KEYS[lane].to_vec()
}

pub(super) fn lane(digest: &Key) -> usize {
    usize::from(digest[0] & 7)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(super) struct Slots {
    pub(super) used: u64,
    pub(super) limit: u64,
}

impl Slots {
    pub(super) fn initial() -> Self {
        Self {
            used: 0,
            limit: MAX_BLOBS / LANES as u64,
        }
    }

    pub(super) fn encode(self, lane: usize) -> Vec<u8> {
        record::seal(KEYS[lane], &encode_pair(self.used, self.limit))
    }

    pub(super) fn decode(lane: usize, bytes: &[u8]) -> Result<Self, Status> {
        let key = *KEYS.get(lane).ok_or_else(invalid_slots)?;
        let (used, limit) = decode_pair(record::open(key, bytes)?).ok_or_else(invalid_slots)?;
        let slots = Self { used, limit };
        slots.validate()?;
        Ok(slots)
    }

    fn validate(self) -> Result<(), Status> {
        if self.used > self.limit || self.limit > MAX_BLOBS {
            return Err(invalid_slots());
        }
        Ok(())
    }
}

fn invalid_slots() -> Status {
    Status::data_loss("invalid catalog receipt counters")
}

pub(super) fn total(rows: &[Slots; LANES]) -> Result<u64, Status> {
    let mut used = 0;
    let mut limit = 0;
    for &row in rows {
        row.validate()?;
        // Each summand is at most MAX_BLOBS, so eight cannot overflow.
        used += row.used;
        limit += row.limit;
    }
    if limit != MAX_BLOBS {
        return Err(invalid_slots());
    }
    Ok(used)
}

pub(super) fn charge(
    mut rows: [Slots; LANES],
    add: [u64; LANES],
) -> Result<[Slots; LANES], Status> {
    let mut remaining = MAX_BLOBS - total(&rows)?;
    // Reserve every lane's own demand before it can lend any space.
    for (row, count) in rows.iter_mut().zip(add) {
        remaining = remaining
            .checked_sub(count)
            .ok_or_else(|| Status::resource_exhausted("catalog blob quota"))?;
        row.used += count;
    }

    for lane in 0..LANES {
        let mut needed = rows[lane].used.saturating_sub(rows[lane].limit);
        while needed != 0 {
            let (donor, spare) = rows
                .iter()
                .enumerate()
                .map(|(index, row)| (index, row.limit.saturating_sub(row.used)))
                .max_by_key(|&(index, spare)| (spare, Reverse(index)))
                .filter(|&(_, spare)| spare != 0)
                .ok_or_else(invalid_slots)?;
            // Each transfer fills the recipient or exhausts the donor.
            let transfer = needed.min(spare);
            rows[donor].limit -= transfer;
            rows[lane].limit += transfer;
            needed -= transfer;
        }
    }
    Ok(rows)
}

pub(super) fn refund(
    mut rows: [Slots; LANES],
    remove: [u64; LANES],
) -> Result<[Slots; LANES], Status> {
    total(&rows)?;
    // Freed capacity stays available at this lane until a later charge
    // needs it. A refund only changes the lanes whose receipts retired.
    for (row, count) in rows.iter_mut().zip(remove) {
        row.used = row.used.checked_sub(count).ok_or_else(invalid_slots)?;
    }
    Ok(rows)
}

pub(super) fn encode_actions(usage: Usage) -> Vec<u8> {
    record::seal(USAGE_KEY, &encode_pair(usage.actions, usage.action_bytes))
}

pub(super) fn decode_actions(bytes: &[u8]) -> Result<Usage, Status> {
    let (actions, action_bytes) = decode_pair(record::open(USAGE_KEY, bytes)?)
        .ok_or_else(|| Status::data_loss("invalid striped catalog usage length"))?;
    // Reuse the existing quota validation for count and encoded bytes.
    Usage {
        blobs: 0,
        actions,
        action_bytes,
    }
    .add_blobs(0)
}

fn encode_pair(first: u64, second: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&first.to_be_bytes());
    bytes[8..].copy_from_slice(&second.to_be_bytes());
    bytes
}

fn decode_pair(bytes: &[u8]) -> Option<(u64, u64)> {
    let (first, second) = bytes.split_first_chunk::<8>()?;
    Some((
        u64::from_be_bytes(*first),
        u64::from_be_bytes(second.try_into().ok()?),
    ))
}

#[cfg(test)]
mod tests;
