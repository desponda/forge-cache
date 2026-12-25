//! One linearizable receipt scan page under a current configuration guard.
use super::super::{CONFIG, wire::*};
use super::{LIMIT, checked_header, invalid, valid_entry};
use tonic::Status;

const PREFIX: &[u8] = super::super::record::OBJECT_PREFIX;
const END: &[u8] = b"/forge/v1/b0";
const KEY_BYTES: usize = PREFIX.len() + 32 + size_of::<u64>();
// Version byte and checksum, followed by a 32-byte catalog fingerprint.
// The migration caller authenticates the record and verifies its fingerprint.
const VALUE_BYTES: usize = 1 + 32 + 32;

fn receipt_key(key: &[u8]) -> bool {
    key.len() == KEY_BYTES && key.starts_with(PREFIX)
}

pub(super) fn request(revision: i64, cursor: Option<&[u8]>) -> Result<Txn, Status> {
    if revision <= 0 {
        return Err(Status::invalid_argument(
            "invalid metadata configuration revision",
        ));
    }
    let start = match cursor {
        None => PREFIX.to_vec(),
        Some(key) if receipt_key(key) => {
            // The range lower bound is inclusive. Appending a zero selects
            // the smallest possible key strictly after this raw key.
            let mut start = Vec::with_capacity(KEY_BYTES + 1);
            start.extend_from_slice(key);
            start.push(0);
            start
        }
        Some(_) => return Err(Status::invalid_argument("invalid metadata receipt cursor")),
    };
    Ok(Txn {
        conditions: vec![Compare::revision(CONFIG, revision)],
        ops: vec![Op {
            op: Some(RequestOp::Get(Range {
                key: start,
                end: END.to_vec(),
                limit: LIMIT as i64,
                // ASCEND with the default sort target, KEY.
                order: 1,
            })),
        }],
    })
}

pub(super) fn validate(
    cluster: u64,
    member: u64,
    revision: i64,
    cursor: Option<&[u8]>,
    reply: TxnReply,
) -> Result<(Vec<Entry>, bool), Status> {
    let header = checked_header(cluster, member, reply.header)?;
    let mut responses = reply.responses;
    if !reply.applied {
        return if responses.is_empty() {
            Err(Status::aborted("metadata configuration revision changed"))
        } else {
            Err(invalid())
        };
    }
    if header.revision < revision || responses.len() != 1 {
        return Err(invalid());
    }
    let Some(ResponseOp::Read(page)) = responses.pop().and_then(|result| result.op) else {
        return Err(invalid());
    };
    // Count includes the rest of this request's range after the cursor.
    // A short page with more=true would hide rows or report false progress.
    let limit = LIMIT as i64;
    if page.count < 0
        || page.more != (page.count > limit)
        || page.rows.len() as i64 != page.count.min(limit)
    {
        return Err(invalid());
    }

    let mut last = cursor;
    for entry in &page.rows {
        let key = entry.key.as_slice();
        if !receipt_key(key)
            || last.is_some_and(|previous| key <= previous)
            || !valid_entry(entry, header.revision)
            || entry.value.len() != VALUE_BYTES
        {
            return Err(invalid());
        }
        last = Some(key);
    }
    Ok((page.rows, page.more))
}

#[cfg(test)]
mod tests;
