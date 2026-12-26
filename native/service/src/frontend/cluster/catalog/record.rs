//! Versioned encodings and quota accounting for catalog transactions.

use crate::action_record;
use sha2::{Digest, Sha256};
use tonic::Status;

pub(super) type Key = [u8; 32];
pub(super) const USAGE_KEY: &[u8] = b"/forge/v1/usage";
pub(super) const MAX_PAYLOAD: usize = 1 << 20;

pub(super) const MAX_BLOBS: u64 = 65_536;
pub(super) const MAX_ACTIONS: u64 = 16_384;
pub(super) const MAX_ACTION_BYTES: u64 = 64 << 20;

pub(super) const DEBT_COUNT: &[u8] = b"/forge/v1/debt";
pub(super) const DEBT_PREFIX: &[u8] = b"/forge/v1/d/";
pub(super) const MAX_DEBT: u64 = 4096;
pub(super) fn count_bytes(n: u64) -> Vec<u8> {
    seal(DEBT_COUNT, &n.to_be_bytes())
}
pub(super) fn ticket(key: Key, size: u64) -> Vec<u8> {
    digest_key(DEBT_PREFIX, key, size)
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Format {
    Original = 1,
    // The original reader refuses this row before an old router can replace it.
    TreeAction = 2,
}
pub(super) const HEADER_LEN: usize = 1 + 32;
const ACCOUNTING_LEN: usize = 3 * size_of::<u64>();

pub(super) const OBJECT_PREFIX: &[u8] = b"/forge/v1/b/";
pub(super) const ACTION_PREFIX: &[u8] = b"/forge/v1/a/";

pub(super) fn object_key(key: Key, size: u64) -> Vec<u8> {
    digest_key(OBJECT_PREFIX, key, size)
}

pub(super) fn action_key(key: Key, size: u64) -> Vec<u8> {
    digest_key(ACTION_PREFIX, key, size)
}

pub(super) fn digest_key(prefix: &[u8], key: Key, size: u64) -> Vec<u8> {
    let mut result = Vec::with_capacity(prefix.len() + key.len() + size_of::<u64>());
    result.extend_from_slice(prefix);
    result.extend_from_slice(&key);
    result.extend_from_slice(&size.to_be_bytes());
    result
}

fn checksum(format: Format, key: &[u8], payload: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    match format {
        Format::Original => hash.update(b"forge-catalog-record\0"),
        Format::TreeAction => hash.update(b"forge-catalog-tree-action\0"),
    }
    hash.update([format as u8]);
    hash.update((key.len() as u64).to_be_bytes());
    hash.update(key);
    hash.update((payload.len() as u64).to_be_bytes());
    hash.update(payload);
    hash.finalize().into()
}

/// Encodes version, checksum and payload. Callers must admit the payload
/// against MAX_PAYLOAD before passing data from a request here.
pub(super) fn seal(key: &[u8], payload: &[u8]) -> Vec<u8> {
    seal_format(Format::Original, key, payload)
}

fn seal_format(format: Format, key: &[u8], payload: &[u8]) -> Vec<u8> {
    assert!(payload.len() <= MAX_PAYLOAD, "oversized catalog payload");
    let mut record = Vec::with_capacity(HEADER_LEN + payload.len());
    record.push(format as u8);
    record.extend_from_slice(&checksum(format, key, payload));
    record.extend_from_slice(payload);
    record
}

pub(super) fn open<'a>(key: &[u8], record: &'a [u8]) -> Result<&'a [u8], Status> {
    open_format(Format::Original, key, record)
}

fn open_format<'a>(format: Format, key: &[u8], record: &'a [u8]) -> Result<&'a [u8], Status> {
    if !(HEADER_LEN..=HEADER_LEN + MAX_PAYLOAD).contains(&record.len()) {
        return Err(Status::data_loss("invalid catalog record length"));
    }
    if record[0] != format as u8 {
        return Err(Status::data_loss("unsupported catalog record version"));
    }
    let payload = &record[HEADER_LEN..];
    if record[1..HEADER_LEN] != checksum(format, key, payload) {
        return Err(Status::data_loss("catalog record checksum mismatch"));
    }
    Ok(payload)
}

fn action_format(payload: &[u8]) -> std::io::Result<Format> {
    let (_, edges) = action_record::split(payload)?;
    Ok(if edges.is_some() {
        Format::TreeAction
    } else {
        Format::Original
    })
}

pub(super) fn seal_action(key: &[u8], payload: &[u8]) -> Result<Vec<u8>, Status> {
    if payload.len() > MAX_PAYLOAD {
        return Err(Status::resource_exhausted("catalog action payload limit"));
    }
    let format = action_format(payload)
        .map_err(|_| Status::invalid_argument("invalid catalog action payload"))?;
    Ok(seal_format(format, key, payload))
}

pub(super) fn open_action<'a>(key: &[u8], record: &'a [u8]) -> Result<&'a [u8], Status> {
    let format = if record.first() == Some(&(Format::TreeAction as u8)) {
        Format::TreeAction
    } else {
        Format::Original
    };
    let payload = open_format(format, key, record)?;
    let payload_format = action_format(payload)
        .map_err(|_| Status::data_loss("invalid stored catalog action payload"))?;
    if payload_format != format {
        return Err(Status::data_loss(
            "catalog action record version does not match its payload",
        ));
    }
    Ok(payload)
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(super) struct Usage {
    pub(super) blobs: u64,
    pub(super) actions: u64,
    pub(super) action_bytes: u64,
}

impl Usage {
    pub(super) fn encode(self) -> Vec<u8> {
        let mut payload = [0; ACCOUNTING_LEN];
        payload[..8].copy_from_slice(&self.blobs.to_be_bytes());
        payload[8..16].copy_from_slice(&self.actions.to_be_bytes());
        payload[16..].copy_from_slice(&self.action_bytes.to_be_bytes());
        seal(USAGE_KEY, &payload)
    }

    pub(super) fn decode(record: &[u8]) -> Result<Self, Status> {
        let payload = open(USAGE_KEY, record)?;
        if payload.len() != ACCOUNTING_LEN {
            return Err(Status::data_loss("invalid catalog usage length"));
        }
        let usage = Self {
            blobs: u64::from_be_bytes(payload[..8].try_into().unwrap()),
            actions: u64::from_be_bytes(payload[8..16].try_into().unwrap()),
            action_bytes: u64::from_be_bytes(payload[16..].try_into().unwrap()),
        };
        usage.validate()?;
        Ok(usage)
    }

    fn validate(self) -> Result<(), Status> {
        if self.blobs > MAX_BLOBS
            || self.actions > MAX_ACTIONS
            || self.action_bytes > MAX_ACTION_BYTES
            || self.action_bytes > self.actions * MAX_PAYLOAD as u64
        {
            return Err(Status::data_loss("invalid catalog usage counters"));
        }
        Ok(())
    }

    pub(super) fn add_blobs(self, n: u64) -> Result<Self, Status> {
        self.validate()?;
        Ok(Self {
            blobs: add_with_limit(self.blobs, n, MAX_BLOBS, "catalog blob quota")?,
            ..self
        })
    }

    pub(super) fn put_action(self, previous: Option<u64>, size: u64) -> Result<Self, Status> {
        self.validate()?;
        let (actions, retained_bytes) = if let Some(previous) = previous {
            let other_actions = self
                .actions
                .checked_sub(1)
                .ok_or_else(|| Status::data_loss("catalog usage omits existing action"))?;
            let retained_bytes = self
                .action_bytes
                .checked_sub(previous)
                .filter(|&bytes| {
                    previous <= MAX_PAYLOAD as u64 && bytes <= other_actions * MAX_PAYLOAD as u64
                })
                .ok_or_else(|| Status::data_loss("inconsistent existing catalog action size"))?;
            (self.actions, retained_bytes)
        } else {
            (
                add_with_limit(self.actions, 1, MAX_ACTIONS, "catalog action quota")?,
                self.action_bytes,
            )
        };
        if size > MAX_PAYLOAD as u64 {
            return Err(Status::resource_exhausted("catalog action payload limit"));
        }
        Ok(Self {
            actions,
            action_bytes: add_with_limit(
                retained_bytes,
                size,
                MAX_ACTION_BYTES,
                "catalog action byte quota",
            )?,
            ..self
        })
    }

    pub(super) fn retire_action(self, size: u64) -> Result<Self, Status> {
        self.validate()?;
        let invalid = || Status::data_loss("inconsistent existing catalog action size");
        let actions = self.actions.checked_sub(1).ok_or_else(invalid)?;
        let action_bytes = self
            .action_bytes
            .checked_sub(size)
            .filter(|&bytes| size <= MAX_PAYLOAD as u64 && bytes <= actions * MAX_PAYLOAD as u64)
            .ok_or_else(invalid)?;
        Ok(Self {
            actions,
            action_bytes,
            ..self
        })
    }
}

fn add_with_limit(current: u64, n: u64, limit: u64, message: &'static str) -> Result<u64, Status> {
    current
        .checked_add(n)
        .filter(|&total| total <= limit)
        .ok_or_else(|| Status::resource_exhausted(message))
}

#[cfg(test)]
mod tests;
