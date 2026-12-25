//! Internal ActionCache payload format. Legacy rows are raw ActionResult bytes.
//! A Tree row starts with a reserved zero protobuf tag and a format marker,
//! followed by version, big-endian u32 action length and big-endian u16 edge
//! count. Each edge is a SHA-256 digest and a big-endian u64 size. The Store
//! or catalog binds the entire payload with its existing row checksum.

use forge_service::store::ACTION_LIMIT;
use std::io::{self, ErrorKind};

pub(crate) type Edge = ([u8; 32], u64);

const MARKER: &[u8] = b"\0forge-action";
const VERSION: u8 = 1;
const FIELDS: usize = 1 + size_of::<u32>() + size_of::<u16>();
const HEADER: usize = MARKER.len() + FIELDS;
const EDGE_BYTES: usize = 32 + size_of::<u64>();
pub(crate) const MAX_EDGES: usize = 4096;

#[derive(Clone, Debug)]
pub(crate) struct Edges<'a>(std::slice::Iter<'a, [u8; EDGE_BYTES]>);

impl Iterator for Edges<'_> {
    type Item = Edge;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|entry| {
            let (hash, size) = entry.split_first_chunk::<32>().unwrap();
            (*hash, u64::from_be_bytes(size.try_into().unwrap()))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for Edges<'_> {}

fn row_size(action_len: usize, edges: usize) -> Option<usize> {
    HEADER
        .checked_add(action_len)?
        .checked_add(edges.checked_mul(EDGE_BYTES)?)
        .filter(|&len| len <= ACTION_LIMIT)
}

fn action_present(bytes: &[u8]) -> bool {
    bytes.first().is_some_and(|&tag| tag != 0)
}

/// Encode an already verified, nonempty Tree closure. Input order is
/// immaterial. An exact repeated pair is invalid.
pub(crate) fn encode_tree(action_bytes: &[u8], keys: &[Edge]) -> io::Result<Vec<u8>> {
    if !action_present(action_bytes) || keys.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "empty or invalid Tree action record",
        ));
    }
    let Some(len) = row_size(action_bytes.len(), keys.len()).filter(|_| keys.len() <= MAX_EDGES)
    else {
        return Err(io::Error::new(
            ErrorKind::StorageFull,
            "Tree action record exceeds limits",
        ));
    };
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(MARKER);
    bytes.push(VERSION);
    bytes.extend_from_slice(&(action_bytes.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&(keys.len() as u16).to_be_bytes());
    bytes.extend_from_slice(action_bytes);
    for (hash, size) in keys {
        bytes.extend_from_slice(hash);
        bytes.extend_from_slice(&size.to_be_bytes());
    }
    let (edges, _) = bytes[HEADER + action_bytes.len()..].as_chunks_mut::<EDGE_BYTES>();
    edges.sort_unstable();
    if edges.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "duplicate Tree action dependency",
        ));
    }
    Ok(bytes)
}

/// Borrow the original protobuf and, for a Tree record, its validated edges.
/// This checks the stored structure. The caller still validates REAPI
/// semantics and the relationship between the action and its closure.
pub(crate) fn split(bytes: &[u8]) -> io::Result<(&[u8], Option<Edges<'_>>)> {
    let invalid = || io::Error::new(ErrorKind::InvalidData, "invalid stored action record");
    if bytes.len() > ACTION_LIMIT {
        return Err(invalid());
    }
    if bytes.first() != Some(&0) {
        return Ok((bytes, None));
    }
    let (&[version, a, b, c, d, hi, lo], body) = bytes
        .strip_prefix(MARKER)
        .and_then(|rest| rest.split_first_chunk::<FIELDS>())
        .ok_or_else(invalid)?;
    let action_len = u32::from_be_bytes([a, b, c, d]) as usize;
    let edge_count = u16::from_be_bytes([hi, lo]) as usize;
    if version != VERSION
        || !(1..=MAX_EDGES).contains(&edge_count)
        || row_size(action_len, edge_count) != Some(bytes.len())
    {
        return Err(invalid());
    }

    let (action, tail) = body.split_at(action_len);
    let (edges, extra) = tail.as_chunks::<EDGE_BYTES>();
    if !action_present(action)
        || !extra.is_empty()
        || edges.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(invalid());
    }
    Ok((action, Some(Edges(edges.iter()))))
}

#[cfg(test)]
mod tests {
    use super::*;

    // ActionResult.exit_code = 7.
    const LEGACY: &[u8] = b"\x20\x07";
    const LEFT: Edge = ([0x11; 32], 0x1234);
    const RIGHT: Edge = ([0x22; 32], 0x5678);

    #[test]
    fn legacy_and_empty_results_keep_original_bytes() {
        for bytes in [LEGACY, b""] {
            let (action, edges) = split(bytes).unwrap();
            assert_eq!(action, bytes);
            assert_eq!(action.as_ptr(), bytes.as_ptr());
            assert!(edges.is_none());
        }
    }

    #[test]
    fn tree_encoding_is_canonical_and_round_trips_borrowed_protobuf() {
        let encoded = encode_tree(LEGACY, &[RIGHT, LEFT]).unwrap();
        let mut expected = b"\0forge-action\x01\x00\x00\x00\x02\x00\x02\x20\x07".to_vec();
        expected.extend_from_slice(&[0x11; 32]);
        expected.extend_from_slice(b"\0\0\0\0\0\0\x12\x34");
        expected.extend_from_slice(&[0x22; 32]);
        expected.extend_from_slice(b"\0\0\0\0\0\0\x56\x78");
        assert_eq!(encoded, expected);
        let (action, edges) = split(&encoded).unwrap();
        assert_eq!(action, LEGACY);
        assert_eq!(action.as_ptr(), encoded[HEADER..].as_ptr());
        let mut edges = edges.unwrap();
        assert_eq!(edges.len(), 2);
        assert_eq!(edges.next(), Some(LEFT));
        assert_eq!(edges.next(), Some(RIGHT));
        assert_eq!(edges.next(), None);
        assert_eq!(
            encode_tree(LEGACY, &[LEFT, LEFT]).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }

    #[test]
    fn rejects_truncated_wrong_version_wrong_count_and_noncanonical_records() {
        let original = encode_tree(LEGACY, &[LEFT, RIGHT]).unwrap();
        let invalid =
            |bytes: &[u8]| assert_eq!(split(bytes).unwrap_err().kind(), ErrorKind::InvalidData);
        for len in 1..original.len() {
            invalid(&original[..len]);
        }
        for offset in [1, MARKER.len(), MARKER.len() + 1, HEADER - 1, HEADER] {
            let mut damaged = original.clone();
            damaged[offset] ^= if offset == HEADER { LEGACY[0] } else { 1 };
            invalid(&damaged);
        }
        let mut extra = original.clone();
        extra.push(0);
        invalid(&extra);

        let tail = HEADER + LEGACY.len();
        let mut reversed = original.clone();
        reversed[tail..].rotate_left(EDGE_BYTES);
        invalid(&reversed);
        let mut duplicate = original;
        duplicate.copy_within(tail..tail + EDGE_BYTES, tail + EDGE_BYTES);
        invalid(&duplicate);
    }

    #[test]
    fn enforces_whole_row_and_dependency_limits() {
        let maximal = vec![LEGACY[0]; ACTION_LIMIT - HEADER - EDGE_BYTES];
        let encoded = encode_tree(&maximal, &[LEFT]).unwrap();
        assert_eq!(encoded.len(), ACTION_LIMIT);
        assert_eq!(split(&encoded).unwrap().0, maximal);
        let oversized = vec![LEGACY[0]; maximal.len() + 1];
        assert_eq!(
            encode_tree(&oversized, &[LEFT]).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        let mut oversized_record = encoded;
        oversized_record.push(0);
        assert_eq!(
            split(&oversized_record).unwrap_err().kind(),
            ErrorKind::InvalidData
        );

        let keys: Vec<_> = (0..=MAX_EDGES).map(|i| ([0x11; 32], i as u64)).collect();
        let record = encode_tree(LEGACY, &keys[..MAX_EDGES]).unwrap();
        assert_eq!(split(&record).unwrap().1.unwrap().len(), MAX_EDGES);
        assert_eq!(
            encode_tree(LEGACY, &keys).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        let mut too_many = record;
        too_many[HEADER - 2..HEADER].copy_from_slice(&((MAX_EDGES + 1) as u16).to_be_bytes());
        too_many.extend_from_slice(&keys[MAX_EDGES].0);
        too_many.extend_from_slice(&keys[MAX_EDGES].1.to_be_bytes());
        assert_eq!(split(&too_many).unwrap_err().kind(), ErrorKind::InvalidData);
        assert_eq!(
            encode_tree(LEGACY, &[]).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert!(row_size(usize::MAX, 1).is_none());
        assert!(row_size(1, usize::MAX).is_none());
    }
}
