//! One linearizable catalog page under a current configuration guard.
use super::super::{CONFIG, wire::*};
use super::{LIMIT, checked_header, invalid, valid_entry};
use tonic::Status;

const KEY_SUFFIX_BYTES: usize = 32 + size_of::<u64>();
// The existing response cap accommodates eight maximum-size payloads.
// A second plan is safe only when a sealed total at the same cut bounds
// *all* action payloads, including a skewed page of large dependencies.
pub(super) const ACTION_PAGE_LIMIT: usize = 8;
const COMPACT_ACTION_BYTES: u64 = 4 << 20;
const COMPACT_ACTION_ROWS: usize = 64;
pub(in crate::frontend::cluster::catalog) const CANDIDATE_RECEIPT_LIMIT: usize = 512;
// Version byte and checksum, followed by a 32-byte catalog fingerprint.
// The caller authenticates the record and verifies its fingerprint.
const VALUE_BYTES: usize = 1 + 32 + 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::frontend::cluster::catalog) enum Collection {
    Receipts,
    Repairs,
    Actions,
}

impl Collection {
    pub(in crate::frontend::cluster::catalog) fn bounds(self) -> (&'static [u8], &'static [u8]) {
        match self {
            Self::Receipts => (super::super::record::OBJECT_PREFIX, b"/forge/v1/b0"),
            Self::Repairs => (super::super::record::DEBT_PREFIX, b"/forge/v1/d0"),
            Self::Actions => (super::super::record::ACTION_PREFIX, b"/forge/v1/a0"),
        }
    }

    fn invalid_cursor(self) -> Status {
        Status::invalid_argument(match self {
            Self::Receipts => "invalid metadata receipt cursor",
            Self::Repairs => "invalid metadata repair cursor",
            Self::Actions => "invalid metadata action cursor",
        })
    }
}

fn collection_key(key: &[u8], prefix: &[u8]) -> bool {
    key.len() == prefix.len() + KEY_SUFFIX_BYTES && key.starts_with(prefix)
}

pub(super) fn request(
    revision: i64,
    cursor: Option<&[u8]>,
    collection: Collection,
) -> Result<Txn, Status> {
    Page::current(revision, cursor, collection).request()
}

// The ranges cover raw keys, including malformed short and long keys.
#[derive(Clone, Copy)]
struct PrefixRange {
    start: u16,
    end: u16,
}

impl PrefixRange {
    fn all(width: u16) -> impl Iterator<Item = Self> {
        (0..256).step_by(usize::from(width)).map(move |start| Self {
            start,
            end: start + width,
        })
    }

    fn bounds(self, collection: Collection) -> (Vec<u8>, Vec<u8>) {
        let (prefix, end) = collection.bounds();
        let lower = if self.start == 0 {
            // Include even a malformed row consisting of the prefix alone.
            prefix.to_vec()
        } else {
            [prefix, &[self.start as u8]].concat()
        };
        let upper = if self.end == 256 {
            end.to_vec()
        } else {
            [prefix, &[self.end as u8]].concat()
        };
        (lower, upper)
    }
}

/// The sealed usage at the historical revision chooses the page size
/// and range width. Both plans visit the entire raw namespace.
#[derive(Clone, Copy)]
pub(in crate::frontend::cluster::catalog) struct ActionBucket {
    range: PrefixRange,
    limit: usize,
}

impl ActionBucket {
    pub(in crate::frontend::cluster::catalog) fn all(
        actions: u64,
        action_bytes: u64,
    ) -> impl Iterator<Item = Self> {
        let (width, limit) = if action_bytes <= COMPACT_ACTION_BYTES {
            // Even all charged bytes in one page leave over 4 MiB for
            // record headers, keys and protobuf framing. The transport
            // cap and the scan's final count and byte checks still apply.
            (if actions <= 4096 { 256 } else { 16 }, COMPACT_ACTION_ROWS)
        } else {
            let width = match actions {
                0..=255 => 256,
                256..=4096 => 16,
                _ => 1,
            };
            (width, ACTION_PAGE_LIMIT)
        };
        PrefixRange::all(width).map(move |range| Self { range, limit })
    }

    pub(in crate::frontend::cluster::catalog) fn limit(self) -> usize {
        self.limit
    }

    pub(in crate::frontend::cluster::catalog) fn bounds(self) -> (Vec<u8>, Vec<u8>) {
        self.range.bounds(Collection::Actions)
    }
}

#[derive(Clone, Copy)]
pub(in crate::frontend::cluster::catalog) struct ReceiptBucket(PrefixRange);

impl ReceiptBucket {
    pub(in crate::frontend::cluster::catalog) fn all(receipts: u64) -> impl Iterator<Item = Self> {
        let width = if receipts <= 4096 { 256 } else { 16 };
        PrefixRange::all(width).map(Self)
    }
}

pub(in crate::frontend::cluster::catalog) struct CandidateReceiptPage<'a> {
    pub epoch: i64,
    pub cut: i64,
    pub cursor: Option<&'a [u8]>,
    pub bucket: ReceiptBucket,
}

impl CandidateReceiptPage<'_> {
    fn page(&self) -> Page<'_> {
        Page {
            epoch: self.epoch,
            cut: Some(self.cut),
            cursor: self.cursor,
            collection: Collection::Receipts,
            limit: CANDIDATE_RECEIPT_LIMIT,
        }
    }

    pub(super) fn request(&self) -> Result<Txn, Status> {
        let (start, end) = self.bucket.0.bounds(Collection::Receipts);
        self.page().request_in(&start, &end)
    }

    pub(super) fn validate(
        &self,
        cluster: u64,
        member: u64,
        reply: TxnReply,
    ) -> Result<(Vec<Entry>, u64), Status> {
        let (start, end) = self.bucket.0.bounds(Collection::Receipts);
        self.page()
            .validate_in(cluster, member, reply, &start, &end)
    }
}

pub(in crate::frontend::cluster::catalog) struct ActionPage<'a> {
    pub epoch: i64,
    pub cut: i64,
    pub cursor: Option<&'a [u8]>,
    pub bucket: ActionBucket,
}

impl ActionPage<'_> {
    fn page(&self) -> Page<'_> {
        Page {
            epoch: self.epoch,
            cut: Some(self.cut),
            cursor: self.cursor,
            collection: Collection::Actions,
            limit: self.bucket.limit(),
        }
    }

    pub(super) fn request(&self) -> Result<Txn, Status> {
        let (start, end) = self.bucket.bounds();
        self.page().request_in(&start, &end)
    }

    pub(super) fn validate(
        &self,
        cluster: u64,
        member: u64,
        reply: TxnReply,
    ) -> Result<(Vec<Entry>, u64), Status> {
        let (start, end) = self.bucket.bounds();
        self.page()
            .validate_in(cluster, member, reply, &start, &end)
    }
}

pub(in crate::frontend::cluster::catalog) struct Page<'a> {
    pub epoch: i64,
    pub cut: Option<i64>,
    pub cursor: Option<&'a [u8]>,
    pub collection: Collection,
    pub limit: usize,
}

impl<'a> Page<'a> {
    fn current(epoch: i64, cursor: Option<&'a [u8]>, collection: Collection) -> Self {
        Self {
            epoch,
            cut: None,
            cursor,
            collection,
            limit: LIMIT,
        }
    }

    pub(super) fn request(&self) -> Result<Txn, Status> {
        if !(1..=LIMIT).contains(&self.limit)
            || self.collection == Collection::Actions && (self.cut.is_none() || self.limit != 1)
        {
            return Err(Status::invalid_argument("invalid metadata page limit"));
        }
        let (start, end) = self.collection.bounds();
        self.request_in(start, end)
    }

    fn request_in(&self, lower: &[u8], upper: &[u8]) -> Result<Txn, Status> {
        if self.epoch <= 0 || self.cut.is_some_and(|cut| cut < self.epoch) {
            return Err(Status::invalid_argument(
                "invalid metadata configuration revision",
            ));
        }
        let (prefix, _) = self.collection.bounds();
        let start = match self.cursor {
            None => lower.to_vec(),
            Some(key) if collection_key(key, prefix) && (lower..upper).contains(&key) => {
                // The range lower bound is inclusive. Appending a zero selects
                // the smallest possible key strictly after this raw key.
                let mut start = Vec::with_capacity(key.len() + 1);
                start.extend_from_slice(key);
                start.push(0);
                start
            }
            Some(_) => return Err(self.collection.invalid_cursor()),
        };
        Ok(Txn {
            failure: Vec::new(),
            conditions: vec![Compare::revision(CONFIG, self.epoch)],
            ops: vec![Op {
                op: Some(RequestOp::Get(Range {
                    key: start,
                    end: upper.to_vec(),
                    limit: self.limit as i64,
                    revision: self.cut.unwrap_or(0),
                    // Historical inventory relies on the backend's natural
                    // key order so the server can apply LIMIT without sorting
                    // the suffix. Validate ordering on every response.
                    order: if self.cut.is_some() { 0 } else { 1 },
                })),
            }],
        })
    }

    pub(super) fn validate(
        &self,
        cluster: u64,
        member: u64,
        reply: TxnReply,
    ) -> Result<(Vec<Entry>, u64), Status> {
        let (start, end) = self.collection.bounds();
        self.validate_in(cluster, member, reply, start, end)
    }

    fn validate_in(
        &self,
        cluster: u64,
        member: u64,
        reply: TxnReply,
        lower: &[u8],
        upper: &[u8],
    ) -> Result<(Vec<Entry>, u64), Status> {
        let header = checked_header(cluster, member, reply.header)?;
        let cut = self.cut.unwrap_or(header.revision);
        let (prefix, _) = self.collection.bounds();
        let range = lower..upper;
        if self
            .cursor
            .is_some_and(|key| !collection_key(key, prefix) || !range.contains(&key))
        {
            return Err(self.collection.invalid_cursor());
        }
        let mut responses = reply.responses;
        if !reply.applied {
            return if responses.is_empty() {
                Err(Status::aborted("metadata configuration revision changed"))
            } else {
                Err(invalid())
            };
        }
        if header.revision < cut || cut < self.epoch || responses.len() != 1 {
            return Err(invalid());
        }
        let Some(ResponseOp::Read(page)) = responses.pop().and_then(|result| result.op) else {
            return Err(invalid());
        };
        // Count covers the entire suffix, including entries withheld by limit.
        let limit = self.limit as i64;
        if page.count < 0
            || page.more != (page.count > limit)
            || page.rows.len() as i64 != page.count.min(limit)
        {
            return Err(invalid());
        }
        let mut last = self.cursor;
        for entry in &page.rows {
            let key = entry.key.as_slice();
            let valid_value = if self.collection == Collection::Actions {
                let header = super::super::record::HEADER_LEN;
                (header..=header + super::super::record::MAX_PAYLOAD).contains(&entry.value.len())
            } else {
                entry.value.len() == VALUE_BYTES
            };
            if !collection_key(key, prefix)
                || !range.contains(&key)
                || last.is_some_and(|previous| key <= previous)
                || !valid_entry(entry, cut)
                || !valid_value
            {
                return Err(invalid());
            }
            last = Some(key);
        }
        Ok((page.rows, page.count as u64))
    }
}

pub(super) fn validate(
    cluster: u64,
    member: u64,
    revision: i64,
    cursor: Option<&[u8]>,
    reply: TxnReply,
    collection: Collection,
) -> Result<(Vec<Entry>, bool), Status> {
    Page::current(revision, cursor, collection)
        .validate(cluster, member, reply)
        .map(|(rows, count)| (rows, count > LIMIT as u64))
}

#[cfg(test)]
mod tests;
