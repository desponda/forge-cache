//! Bounded frames for the trusted local edge repair socket.
//! Each request starts with a version byte, an operation byte and the fixed
//! ASCII authority pin. Record adds a big-endian u16 count before its items.
//! Each item contains a 32-byte digest followed by a big-endian u64 size.
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::io::{self, Error, ErrorKind};

pub(super) type Item = ([u8; 32], u64);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Request {
    Probe,
    Record(Vec<Item>),
    Pending(Item),
}

const VERSION: u8 = 1;
const PROBE: u8 = 0;
const RECORD: u8 = 1;
const PENDING: u8 = 2;
const PIN_PREFIX: &str = "action-v1-";
const PIN_BYTES: usize = PIN_PREFIX.len() + 64;
const HEADER_BYTES: usize = 2 + PIN_BYTES;
const COUNT_BYTES: usize = 2;
const ITEM_BYTES: usize = 32 + 8;
const RECEIPT_DOMAIN: &[u8] = b"forge-edge-debt-receipt-v1\0";

const _: () = assert!(crate::ITEMS <= u16::MAX as usize);
pub(super) const MAX_REQUEST: usize = HEADER_BYTES + COUNT_BYTES + crate::ITEMS * ITEM_BYTES;

fn check_pin(pin: &str) -> io::Result<()> {
    if pin.strip_prefix(PIN_PREFIX).is_some_and(|hex| {
        hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::InvalidInput,
            "invalid action authority pin",
        ))
    }
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

pub(super) fn encode(pin: &str, request: &Request) -> io::Result<Vec<u8>> {
    check_pin(pin)?;
    let (op, items): (_, &[Item]) = match request {
        Request::Probe => (PROBE, &[]),
        Request::Record(items) if (1..=crate::ITEMS).contains(&items.len()) => (RECORD, items),
        Request::Record(_) => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid repair record count",
            ));
        }
        Request::Pending(item) => (PENDING, std::slice::from_ref(item)),
    };
    if items.iter().any(|&(_, size)| size > OBJECT_LIMIT as u64) {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "repair object exceeds size limit",
        ));
    }

    let count_bytes = if op == RECORD { COUNT_BYTES } else { 0 };
    let mut bytes = Vec::with_capacity(HEADER_BYTES + count_bytes + items.len() * ITEM_BYTES);
    bytes.extend_from_slice(&[VERSION, op]);
    bytes.extend_from_slice(pin.as_bytes());
    if op == RECORD {
        bytes.extend_from_slice(&(items.len() as u16).to_be_bytes());
    }
    for (digest, size) in items {
        bytes.extend_from_slice(digest);
        bytes.extend_from_slice(&size.to_be_bytes());
    }
    Ok(bytes)
}

fn size(bytes: &[u8; ITEM_BYTES]) -> u64 {
    u64::from_be_bytes(bytes[32..].try_into().expect("fixed size field"))
}

fn item(bytes: &[u8; ITEM_BYTES]) -> Item {
    (
        bytes[..32].try_into().expect("fixed digest field"),
        size(bytes),
    )
}

pub(super) fn decode(pin: &str, bytes: &[u8]) -> io::Result<Request> {
    check_pin(pin)?;
    if !(HEADER_BYTES..=MAX_REQUEST).contains(&bytes.len()) {
        return Err(invalid("invalid repair request length"));
    }
    let (header, body) = bytes.split_at(HEADER_BYTES);
    if header[0] != VERSION {
        return Err(invalid("unsupported repair request version"));
    }
    if &header[2..] != pin.as_bytes() {
        return Err(invalid("wrong action authority pin"));
    }

    match header[1] {
        PROBE if body.is_empty() => Ok(Request::Probe),
        PROBE => Err(invalid("unexpected repair probe body")),
        RECORD => {
            let (count, payload) = body
                .split_first_chunk::<COUNT_BYTES>()
                .ok_or_else(|| invalid("missing repair record count"))?;
            let count = usize::from(u16::from_be_bytes(*count));
            if !(1..=crate::ITEMS).contains(&count) || payload.len() != count * ITEM_BYTES {
                return Err(invalid("invalid repair record count or length"));
            }
            // Check every item before allocating the result.
            let (items, _) = payload.as_chunks::<ITEM_BYTES>();
            if items.iter().any(|bytes| size(bytes) > OBJECT_LIMIT as u64) {
                return Err(invalid("repair object exceeds size limit"));
            }
            Ok(Request::Record(items.iter().map(item).collect()))
        }
        PENDING => {
            let bytes: &[u8; ITEM_BYTES] = body
                .try_into()
                .map_err(|_| invalid("invalid repair pending length"))?;
            let item = item(bytes);
            if item.1 > OBJECT_LIMIT as u64 {
                return Err(invalid("repair object exceeds size limit"));
            }
            Ok(Request::Pending(item))
        }
        _ => Err(invalid("unknown repair request operation")),
    }
}

// The receipt binds a result to the exact request bytes. Peer checks and
// durable recording belong to the socket and store, respectively.
pub(super) fn receipt(bytes: &[u8], pending: bool) -> [u8; 33] {
    let mut reply = [0; 33];
    reply[0] = u8::from(pending);
    let hash = Sha256::new()
        .chain_update(RECEIPT_DOMAIN)
        .chain_update([reply[0]])
        .chain_update(bytes)
        .finalize();
    reply[1..].copy_from_slice(&hash);
    reply
}

pub(super) fn validate(bytes: &[u8], reply: &[u8]) -> io::Result<bool> {
    let reply: &[u8; 33] = reply
        .try_into()
        .map_err(|_| invalid("invalid repair receipt length"))?;
    let pending = match reply[0] {
        0 => false,
        1 => true,
        _ => return Err(invalid("invalid repair receipt boolean")),
    };
    if bytes.len() > MAX_REQUEST || *reply != receipt(bytes, pending) {
        return Err(invalid("repair receipt does not match request"));
    }
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PIN: &str = "action-v1-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const OTHER: &str =
        "action-v1-1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn encodes_canonical_versioned_frames_and_preserves_duplicates() {
        let head = |operation| [&[1, operation][..], PIN.as_bytes()].concat();
        assert_eq!(encode(PIN, &Request::Probe).unwrap(), head(0));

        let pending = ([0x56; 32], 0x012345);
        let mut bytes = head(2);
        bytes.extend([0x56; 32]);
        bytes.extend([0, 0, 0, 0, 0, 1, 0x23, 0x45]);
        assert_eq!(encode(PIN, &Request::Pending(pending)).unwrap(), bytes);
        assert_eq!(decode(PIN, &bytes).unwrap(), Request::Pending(pending));

        let empty = ([7; 32], 0);
        let request = Request::Record(vec![empty, pending, empty]);
        let mut bytes = head(1);
        bytes.extend([0, 3]);
        bytes.extend([7; 32]);
        bytes.extend([0; 8]);
        bytes.extend([0x56; 32]);
        bytes.extend([0, 0, 0, 0, 0, 1, 0x23, 0x45]);
        bytes.extend([7; 32]);
        bytes.extend([0; 8]);
        assert_eq!(encode(PIN, &request).unwrap(), bytes);
        assert_eq!(decode(PIN, &bytes).unwrap(), request);
    }

    #[test]
    fn rejects_every_truncation_and_trailing_byte_for_each_operation() {
        let dependency = ([0x62; 32], 9);
        for request in [
            Request::Probe,
            Request::Record(vec![dependency, dependency]),
            Request::Pending(dependency),
        ] {
            let mut bytes = encode(PIN, &request).unwrap();
            assert_eq!(decode(PIN, &bytes).unwrap(), request);
            for len in 0..bytes.len() {
                assert_eq!(
                    decode(PIN, &bytes[..len]).unwrap_err().kind(),
                    ErrorKind::InvalidData
                );
            }
            bytes.push(0);
            assert!(decode(PIN, &bytes).is_err());
        }
    }

    #[test]
    fn checks_version_operation_and_exact_authority_pin() {
        let packet = encode(PIN, &Request::Probe).unwrap();
        assert!(decode(OTHER, &packet).is_err());
        for malformed in [
            "",
            "action-v1-",
            &PIN[..PIN.len() - 1],
            &format!("{PIN}0"),
            &format!("action-v1-{}", PIN[PIN_PREFIX.len()..].to_uppercase()),
            &PIN.replace('f', "x"),
            &PIN.replace("01", "é"),
        ] {
            assert_eq!(
                encode(malformed, &Request::Probe).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            assert!(decode(malformed, &packet).is_err());
        }
        for (at, value) in [(0, 2), (1, 3), (2, b'A'), (19, b'G')] {
            let mut changed = packet.clone();
            changed[at] = value;
            assert!(decode(PIN, &changed).is_err());
        }
    }

    #[test]
    fn record_and_size_limits_apply_to_both_directions() {
        let largest = ([1; 32], OBJECT_LIMIT as u64);
        let packet = encode(PIN, &Request::Record(vec![largest; crate::ITEMS])).unwrap();
        assert_eq!(packet.len(), MAX_REQUEST);
        assert_eq!(MAX_REQUEST, 163_918);
        assert_eq!(
            decode(PIN, &packet).unwrap(),
            Request::Record(vec![largest; crate::ITEMS])
        );
        for count in [0, crate::ITEMS + 1] {
            assert!(encode(PIN, &Request::Record(vec![largest; count])).is_err());
        }
        for count in [0, 1, (crate::ITEMS + 1) as u16, u16::MAX] {
            let mut changed = packet.clone();
            changed[HEADER_BYTES..HEADER_BYTES + 2].copy_from_slice(&count.to_be_bytes());
            assert!(decode(PIN, &changed).is_err());
        }

        let huge = (largest.0, largest.1 + 1);
        assert!(encode(PIN, &Request::Pending(huge)).is_err());
        assert!(encode(PIN, &Request::Record(vec![largest, huge])).is_err());
        for request in [
            Request::Pending(largest),
            Request::Record(vec![largest, largest]),
        ] {
            let mut bytes = encode(PIN, &request).unwrap();
            let position = bytes.len() - 8;
            bytes[position..].copy_from_slice(&huge.1.to_be_bytes());
            assert!(decode(PIN, &bytes).is_err());
        }
    }

    #[test]
    fn receipts_bind_flags_and_all_request_bytes() {
        let packet = encode(PIN, &Request::Probe).unwrap();
        let positive = receipt(&packet, true);
        // Independent shasum over domain, Boolean byte and the literal frame.
        assert_eq!(
            positive,
            [
                1, 0xc2, 0xd4, 0xa0, 0x0e, 0x46, 0x66, 0xe3, 0x63, 0x84, 0x54, 0x4c, 0xc9, 0x41,
                0x18, 0x6a, 0xa0, 0xe2, 0xd8, 0x86, 0x3d, 0xcd, 0xe8, 0xf5, 0xad, 0x15, 0xfc, 0xbd,
                0xc9, 0x10, 0x94, 0xfa, 0x7b,
            ]
        );
        assert!(validate(&packet, &positive).unwrap());
        assert!(!validate(&packet, &receipt(&packet, false)).unwrap());
        assert!(validate(&encode(OTHER, &Request::Probe).unwrap(), &positive).is_err());
        assert!(
            validate(
                &encode(PIN, &Request::Pending(([0; 32], 0))).unwrap(),
                &positive
            )
            .is_err()
        );
        for length in 0..positive.len() {
            assert!(validate(&packet, &positive[..length]).is_err());
        }
        assert!(validate(&packet, &[&positive[..], &[0]].concat()).is_err());
        for index in 0..positive.len() {
            let mut changed = positive;
            changed[index] ^= 1;
            assert!(validate(&packet, &changed).is_err());
        }
        let mut non_boolean = positive;
        non_boolean[0] = 2;
        assert!(validate(&packet, &non_boolean).is_err());

        let request = Request::Record(vec![([0x11; 32], 7), ([0x22; 32], 11)]);
        let bytes = encode(PIN, &request).unwrap();
        let accepted = receipt(&bytes, false);
        for index in 0..bytes.len() {
            let mut changed = bytes.clone();
            changed[index] ^= 1;
            assert!(validate(&changed, &accepted).is_err());
        }
        let oversize = vec![0; MAX_REQUEST + 1];
        assert!(validate(&oversize, &receipt(&oversize, false)).is_err());
    }
}
