use super::{MAX_CONFIG, Result};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeSet;

pub(super) const MAGIC: &[u8] = b"forge-catalog-config-v1\0";
pub(super) const STRIPED: &[u8; MAGIC.len()] = b"forge-catalog-config-1S\0";
pub(super) const STRIPED_TWO_ACK: &[u8; MAGIC.len()] = b"forge-catalog-config-2S\0";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Profile {
    Legacy,
    Striped,
    StripedTwoAck,
}

pub(super) type DigestKey = ([u8; 32], u64);

pub(super) struct Identity {
    pub profile: Profile,
    pub cluster: u64,
    pub members: [u64; 3],
    pub fingerprint: [u8; 32],
    pub pins: [[u8; 32]; 3],
}

pub(super) fn hex(bytes: [u8; 32]) -> String {
    format!("{:x}", sha2::digest::Output::<Sha256>::from(bytes))
}

pub(super) fn field<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (value, remainder) = input.split_first_chunk().ok_or("truncated binary record")?;
    *input = remainder;
    Ok(*value)
}

pub(super) fn configuration(bytes: &[u8]) -> Result<Identity> {
    if !(MAGIC.len() + 32..=MAX_CONFIG).contains(&bytes.len()) {
        return Err("invalid configuration length".into());
    }
    let (body, checksum) = bytes.split_at(bytes.len() - 32);
    if Sha256::digest(body)[..] != *checksum {
        return Err("configuration checksum mismatch".into());
    }
    let (profile, mut rest) = if let Some(rest) = body.strip_prefix(MAGIC) {
        (Profile::Legacy, rest)
    } else if let Some(rest) = body.strip_prefix(STRIPED) {
        (Profile::Striped, rest)
    } else if let Some(rest) = body.strip_prefix(STRIPED_TWO_ACK) {
        (Profile::StripedTwoAck, rest)
    } else {
        return Err("invalid configuration magic".into());
    };
    let cluster = u64::from_le_bytes(field(&mut rest)?);
    let generation = u64::from_le_bytes(field(&mut rest)?);
    let mut members = [0; 3];
    let mut ports = BTreeSet::from([0]);
    for member in &mut members {
        *member = u64::from_le_bytes(field(&mut rest)?);
        if !ports.insert(u16::from_le_bytes(field(&mut rest)?)) {
            return Err("duplicate or zero configuration port".into());
        }
    }
    let [groups] = field(&mut rest)?;
    if generation != 1
        || cluster == 0
        || members.contains(&0)
        || members.into_iter().collect::<BTreeSet<_>>().len() != 3
        || groups != 1
        || rest.len() != 3 * 34
    {
        return Err("noncanonical configuration identity or size".into());
    }
    let mut seen = BTreeSet::from([[0; 32]]);
    let mut pins = [[0; 32]; 3];
    for pin in &mut pins {
        let port = u16::from_le_bytes(field(&mut rest)?);
        *pin = field(&mut rest)?;
        if !ports.insert(port) || !seen.insert(*pin) {
            return Err("duplicate or zero owner port or pin".into());
        }
    }
    Ok(Identity {
        profile,
        cluster,
        members,
        fingerprint: Sha256::digest(bytes).into(),
        pins,
    })
}

pub(super) fn digest_key(mut tail: &[u8]) -> Result<DigestKey> {
    let hash = field(&mut tail)?;
    let size = u64::from_be_bytes(field(&mut tail)?);
    if size == 0 || !tail.is_empty() {
        return Err("noncanonical digest key size".into());
    }
    Ok((hash, size))
}

pub(super) fn payload<'a>(key: &[u8], record: &'a [u8]) -> Result<&'a [u8]> {
    let mut rest = record;
    let [version] = field(&mut rest)?;
    let checksum: [u8; 32] = field(&mut rest)?;
    if version != 1 {
        return Err("unsupported catalog record version".into());
    }
    let mut hash = Sha256::new();
    hash.update(b"forge-catalog-record\0\x01");
    for value in [key, rest] {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value);
    }
    if checksum != <[u8; 32]>::from(hash.finalize()) {
        return Err("catalog record checksum mismatch".into());
    }
    Ok(rest)
}

fn sextet(byte: u8) -> Result<u8> {
    match byte {
        b'A'..=b'Z' => Ok(byte - b'A'),
        b'a'..=b'z' => Ok(byte - b'a' + 26),
        b'0'..=b'9' => Ok(byte - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err("invalid base64 digit".into()),
    }
}

pub(super) fn base64(text: &str, limit: usize) -> Result<Vec<u8>> {
    let (quads, remainder) = text.as_bytes().as_chunks::<4>();
    if !remainder.is_empty() || quads.len() > limit.div_ceil(3) {
        return Err("invalid or oversized base64 length".into());
    }
    let mut decoded = Vec::with_capacity(quads.len() * 3);
    for (i, &[a, b, c, d]) in quads.iter().enumerate() {
        let a = sextet(a)?;
        let b = sextet(b)?;
        decoded.push((a << 2) | (b >> 4));
        if c == b'=' {
            if d != b'=' || b & 15 != 0 || i + 1 != quads.len() {
                return Err("invalid base64 padding".into());
            }
            break;
        }
        let c = sextet(c)?;
        decoded.push((b << 4) | (c >> 2));
        if d == b'=' {
            if c & 3 != 0 || i + 1 != quads.len() {
                return Err("invalid base64 padding".into());
            }
            break;
        }
        decoded.push((c << 6) | sextet(d)?);
    }
    if decoded.len() > limit {
        return Err("decoded base64 exceeds the field limit".into());
    }
    Ok(decoded)
}
