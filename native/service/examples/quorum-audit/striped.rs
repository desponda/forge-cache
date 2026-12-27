//! Recount the fixed audit corpus by digest lane at one authenticated cut.
use super::{
    Result,
    format::{self, DigestKey, Profile},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const LANES: usize = 8;
const MAX_BLOBS: u64 = 65_536;
const DEBT_COUNT: &[u8] = b"/forge/v1/debt";
const DEBT: &[u8] = b"/forge/v1/d/";
const SLOTS: &[u8] = b"/forge/v1/slots/";

pub(super) struct Ledger {
    two_ack: bool,
    lanes: [Option<Lane>; LANES],
    debt: Option<(u64, u64, u64)>,
    tickets: BTreeMap<DigestKey, (u64, u64)>,
    pub(super) receipts: BTreeMap<DigestKey, u64>,
}

struct Lane {
    origin: u64,
    revision: u64,
    used: u64,
    limit: u64,
}

fn lane(digest: &DigestKey) -> usize {
    usize::from(digest.0[0] & 7)
}

impl Ledger {
    pub(super) fn new(profile: Profile) -> Option<Self> {
        (profile != Profile::Legacy).then(|| Self {
            two_ack: profile == Profile::StripedTwoAck,
            lanes: std::array::from_fn(|_| None),
            debt: None,
            tickets: BTreeMap::new(),
            receipts: BTreeMap::new(),
        })
    }

    pub(super) fn control_rows(&self) -> usize {
        LANES + usize::from(self.two_ack)
    }

    pub(super) fn ticket_limit(&self, receipts: usize) -> usize {
        if self.two_ack { receipts } else { 0 }
    }

    pub(super) fn control_or_ticket(
        &mut self,
        key: &[u8],
        mut payload: &[u8],
        create: u64,
        modified: u64,
        fingerprint: &[u8; 32],
    ) -> Result<bool> {
        if let Some(suffix) = key.strip_prefix(SLOTS) {
            let [digit @ b'0'..=b'7'] = suffix else {
                return Err("invalid striped lane key".into());
            };
            let used = u64::from_be_bytes(format::field(&mut payload)?);
            let limit = u64::from_be_bytes(format::field(&mut payload)?);
            if !payload.is_empty() || used > limit || limit > MAX_BLOBS {
                return Err("invalid striped lane counter".into());
            }
            self.lanes[usize::from(*digit - b'0')] = Some(Lane {
                origin: create,
                revision: modified,
                used,
                limit,
            });
        } else if self.two_ack && key == DEBT_COUNT {
            let count = u64::from_be_bytes(format::field(&mut payload)?);
            if !payload.is_empty() || count > 4096 {
                return Err("invalid striped repair counter".into());
            }
            self.debt = Some((create, modified, count));
        } else if self.two_ack
            && let Some(suffix) = key.strip_prefix(DEBT)
        {
            if payload != fingerprint.as_slice() {
                return Err(
                    "repair ticket fingerprint differs from the canonical configuration".into(),
                );
            }
            self.tickets
                .insert(format::digest_key(suffix)?, (create, modified));
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    pub(super) fn verify(self, origin: u64) -> Result<([Value; LANES], usize)> {
        let mut counts = [0u64; LANES];
        let mut latest = [0u64; LANES];
        for (digest, &born) in &self.receipts {
            let id = lane(digest);
            counts[id] += 1;
            latest[id] = latest[id].max(born);
        }

        if self.two_ack {
            let (debt_origin, revision, count) =
                self.debt.ok_or("missing striped repair counter")?;
            if debt_origin != origin || count != self.tickets.len() as u64 {
                return Err(
                    "striped repair counter origin or count differs from the observed ledger"
                        .into(),
                );
            }
            for (digest, &(create, modified)) in &self.tickets {
                let &born = self
                    .receipts
                    .get(digest)
                    .ok_or("repair ticket has no matching receipt")?;
                if create < born || create > revision {
                    return Err(
                        "repair ticket creation is outside its receipt and debt revisions".into(),
                    );
                }
                let id = lane(digest);
                // A renewed ticket advances the lane's revision even when
                // its unchanged count does not advance the debt counter.
                latest[id] = latest[id].max(modified);
            }
        }

        let mut total_limit = 0;
        let mut rows = std::array::from_fn(|_| Value::Null);
        for (id, state) in self.lanes.into_iter().enumerate() {
            let state = state.ok_or("missing striped lane counter")?;
            if state.origin != origin {
                return Err("striped lane origin differs from the bootstrap".into());
            }
            if state.used != counts[id] {
                return Err("striped lane usage differs from the receipt recount".into());
            }
            if latest[id] > state.revision {
                return Err("receipt or repair ticket is newer than its striped lane".into());
            }
            total_limit += state.limit;
            rows[id] = json!({"lane": id, "used": state.used, "limit": state.limit});
        }
        if total_limit != MAX_BLOBS {
            return Err("striped lane limits do not sum to the catalog quota".into());
        }
        Ok((rows, self.tickets.len()))
    }
}
