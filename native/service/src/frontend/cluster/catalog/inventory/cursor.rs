use super::{Key, Kind, OutputProfile, Result, record};
use std::fmt::Write;

const DOMAIN: &[u8] = b"/forge/inventory-cursor/v1";
const PAYLOAD: usize = 1 + 32 + 8 * 3 + 32 + 8;
const TOKEN: usize = (record::HEADER_LEN + PAYLOAD) * 2;

#[derive(Clone, Copy)]
pub(super) struct Cursor {
    pub(super) fingerprint: Key,
    pub(super) epoch: i64,
    pub(super) cut: i64,
    pub(super) remaining: u64,
    pub(super) after: Option<(Key, u64)>,
}

pub(super) fn invalid() -> Box<dyn std::error::Error> {
    "invalid quorum-inventory cursor; use - to start a new scan".into()
}

fn tag(kind: Kind) -> u8 {
    match kind {
        Kind::Receipts => 1,
        Kind::Actions => 2,
    }
}

impl Cursor {
    pub(super) fn encode(self, kind: Kind) -> Result<String> {
        let (key, size) = self.after.ok_or_else(invalid)?;
        let mut bytes = Vec::with_capacity(PAYLOAD);
        bytes.push(tag(kind));
        bytes.extend_from_slice(&self.fingerprint);
        bytes.extend_from_slice(&self.epoch.to_be_bytes());
        bytes.extend_from_slice(&self.cut.to_be_bytes());
        bytes.extend_from_slice(&self.remaining.to_be_bytes());
        bytes.extend_from_slice(&key);
        bytes.extend_from_slice(&size.to_be_bytes());
        let mut token = String::with_capacity(TOKEN);
        for byte in record::seal(DOMAIN, &bytes) {
            write!(token, "{byte:02x}")?;
        }
        Ok(token)
    }

    pub(super) fn decode(text: &str, kind: Kind) -> Result<Self> {
        if text.len() != TOKEN {
            return Err(invalid());
        }
        let mut bytes = [0; TOKEN / 2];
        let hex = |digit| match digit {
            b'0'..=b'9' => Ok(digit - b'0'),
            b'a'..=b'f' => Ok(digit - b'a' + 10),
            _ => Err(invalid()),
        };
        for (byte, &[hi, lo]) in bytes.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
            *byte = (hex(hi)? << 4) | hex(lo)?;
        }
        let payload = record::open(DOMAIN, &bytes).map_err(|_| invalid())?;
        if payload.len() != PAYLOAD || payload[0] != tag(kind) {
            return Err(invalid());
        }
        let fingerprint = payload[1..33].try_into().unwrap();
        let epoch = i64::from_be_bytes(payload[33..41].try_into().unwrap());
        let cut = i64::from_be_bytes(payload[41..49].try_into().unwrap());
        let remaining = u64::from_be_bytes(payload[49..57].try_into().unwrap());
        let key = payload[57..89].try_into().unwrap();
        let size = u64::from_be_bytes(payload[89..].try_into().unwrap());
        if epoch <= 0
            || cut < epoch
            || !(1..kind.count_limit()).contains(&remaining)
            // The immutable catalog profile is checked after opening the
            // catalog and binding this token to its pinned fingerprint.
            || !kind.valid_size(size, OutputProfile::Large)
        {
            return Err(invalid());
        }
        Ok(Self {
            fingerprint,
            epoch,
            cut,
            remaining,
            after: Some((key, size)),
        })
    }

    pub(super) fn check(self, fingerprint: Key, epoch: i64, latest: i64) -> Result<()> {
        if self.fingerprint != fingerprint {
            return Err("inventory cursor belongs to a different pinned catalog".into());
        }
        if self.epoch != epoch || self.cut > latest {
            return Err("inventory placement or revision changed; restart with -".into());
        }
        Ok(())
    }
}
