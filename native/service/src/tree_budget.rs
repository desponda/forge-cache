//! Preflight for the stored REAPI Tree wire format accepted by Forge.
//!
//! Counts encoded directories and nodes before Prost allocates them. The
//! Directory graph uses digest references, so the scanner never recurses
//! through the graph. The caller still checks its closure and CAS contents.
//! This subset requires canonical field order and varints, unique sorted
//! sibling names, and SHA-256 digest syntax. It permits empty Directory
//! records, but requires exactly one explicit root record.

use prost::encoding::{decode_varint, encoded_len_varint};
use tonic::Status;

const MAX_BYTES: usize = 1 << 20;
const MAX_DIRECTORIES: usize = 256;
const MAX_NODES: usize = 4096;

// These are complete one-byte protobuf field keys, including wire type.
const ROOT: u8 = 0x0a;
const CHILD: u8 = 0x12;
const FILE: u8 = 0x0a;
const DIRECTORY: u8 = 0x12;
const NAME: u8 = 0x0a;
const DIGEST: u8 = 0x12;
const HASH: u8 = 0x0a;
const SIZE: u8 = 0x10;
const EXECUTABLE: u8 = 0x20;

pub(crate) fn check(mut wire: &[u8]) -> Result<Vec<&[u8]>, Status> {
    if wire.len() > MAX_BYTES {
        return Err(Status::resource_exhausted("Tree exceeds 1 MiB"));
    }
    let mut nodes = MAX_NODES;
    let root = field(&mut wire, ROOT)?;
    directory(root, &mut nodes)?;
    // Keep the exact slices. Directory identity uses the bytes in CAS.
    let mut records = vec![root];
    let mut children = MAX_DIRECTORIES - 1;
    while !wire.is_empty() {
        let child = field(&mut wire, CHILD)?;
        charge(&mut children, "too many Tree directories")?;
        directory(child, &mut nodes)?;
        records.push(child);
    }
    Ok(records)
}

fn invalid() -> Status {
    Status::invalid_argument("invalid or unsupported Tree encoding")
}

fn charge(remaining: &mut usize, message: &'static str) -> Result<(), Status> {
    *remaining = remaining
        .checked_sub(1)
        .ok_or_else(|| Status::resource_exhausted(message))?;
    Ok(())
}

fn varint(wire: &mut &[u8]) -> Result<u64, Status> {
    let start = wire.len();
    let value = decode_varint(wire).map_err(|_| invalid())?;
    if start - wire.len() != encoded_len_varint(value) {
        return Err(invalid());
    }
    Ok(value)
}

fn field<'a>(wire: &mut &'a [u8], key: u8) -> Result<&'a [u8], Status> {
    *wire = wire.strip_prefix(&[key]).ok_or_else(invalid)?;
    let len = usize::try_from(varint(wire)?).map_err(|_| invalid())?;
    let (body, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
    *wire = rest;
    Ok(body)
}

fn directory(wire: &[u8], nodes: &mut usize) -> Result<(), Status> {
    let mut tail = wire;
    let mut previous = None;
    while tail.first() == Some(&FILE) {
        charge(nodes, "too many Tree nodes")?;
        ordered(&mut previous, node(field(&mut tail, FILE)?, true)?)?;
    }
    if tail.is_empty() {
        return Ok(());
    }

    // Each list is already ordered by UTF-8 name. Merge their name
    // records to check cross-kind collisions without allocating a set.
    let mut files = &wire[..wire.len() - tail.len()];
    let mut next_file = next_file_name(&mut files)?;
    previous = None;
    while !tail.is_empty() {
        let entry = field(&mut tail, DIRECTORY)?;
        charge(nodes, "too many Tree nodes")?;
        let name = node(entry, false)?;
        ordered(&mut previous, name)?;
        while next_file.is_some_and(|file| file < name) {
            next_file = next_file_name(&mut files)?;
        }
        if next_file == Some(name) {
            return Err(invalid());
        }
    }
    Ok(())
}

fn ordered<'a>(previous: &mut Option<&'a [u8]>, name: &'a [u8]) -> Result<(), Status> {
    if previous.is_some_and(|prior| prior >= name) {
        return Err(invalid());
    }
    *previous = Some(name);
    Ok(())
}

fn next_file_name<'a>(files: &mut &'a [u8]) -> Result<Option<&'a [u8]>, Status> {
    if files.is_empty() {
        return Ok(None);
    }
    let mut file = field(files, FILE)?;
    field(&mut file, NAME).map(Some)
}

fn node(mut wire: &[u8], file: bool) -> Result<&[u8], Status> {
    let name = field(&mut wire, NAME)?;
    if matches!(name, b"" | b"." | b"..")
        || name.iter().any(|&byte| matches!(byte, 0 | b'/'))
        || std::str::from_utf8(name).is_err()
    {
        return Err(invalid());
    }
    digest(field(&mut wire, DIGEST)?)?;
    if wire.is_empty() || (file && wire == [EXECUTABLE, 1]) {
        return Ok(name);
    }
    Err(invalid())
}

fn digest(mut wire: &[u8]) -> Result<(), Status> {
    let hash = field(&mut wire, HASH)?;
    if hash.len() != 64
        || !hash
            .iter()
            .all(|&byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(invalid());
    }
    // Proto3 omits zero. An encoded size must be a positive int64.
    if !wire.is_empty() {
        wire = wire.strip_prefix(&[SIZE]).ok_or_else(invalid)?;
        let size = varint(&mut wire)?;
        if size == 0 || size > i64::MAX as u64 || !wire.is_empty() {
            return Err(invalid());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api;
    use prost::Message;
    use sha2::{Digest as _, Sha256};
    use tonic::Code;

    fn frame(key: u8, message: &[u8]) -> Vec<u8> {
        let mut wire = vec![key];
        prost::encode_length_delimiter(message.len(), &mut wire).unwrap();
        wire.extend_from_slice(message);
        wire
    }

    fn rejected(wire: &[u8], code: Code) {
        assert_eq!(check(wire).unwrap_err().code(), code);
    }

    fn blob(data: &[u8]) -> api::Digest {
        api::Digest {
            hash: format!("{:x}", Sha256::digest(data)),
            size_bytes: data.len() as i64,
        }
    }

    fn file(name: String, data: &[u8], executable: bool) -> api::FileNode {
        api::FileNode {
            name,
            digest: Some(blob(data)),
            is_executable: executable,
            ..Default::default()
        }
    }

    fn folder(name: &str) -> api::DirectoryNode {
        api::DirectoryNode {
            name: name.to_owned(),
            digest: Some(blob(b"")),
        }
    }

    #[test]
    fn accepts_prost_tree_with_executable_file_and_empty_child() {
        let tree = api::Tree {
            root: Some(api::Directory {
                files: vec![file("a".into(), b"run", true), file("z".into(), b"", false)],
                directories: vec![folder("middle")],
                ..Default::default()
            }),
            children: vec![api::Directory::default()],
        };
        check(&tree.encode_to_vec()).unwrap();
        check(&[ROOT, 0]).unwrap();
        check(&[ROOT, 0, CHILD, 0]).unwrap();
    }

    #[test]
    fn directory_budget_counts_empty_children_and_the_root() {
        let mut wire = vec![ROOT, 0];
        wire.extend([CHILD, 0].repeat(MAX_DIRECTORIES - 1));
        check(&wire).unwrap();
        wire.extend([CHILD, 0]);
        rejected(&wire, Code::ResourceExhausted);
    }

    #[test]
    fn node_budget_is_shared_across_directories_and_node_kinds() {
        let files = |count| {
            (0..count)
                .map(|i| file(format!("file-{i:04}"), b"", false))
                .collect()
        };
        let mut tree = api::Tree {
            root: Some(api::Directory {
                files: files(MAX_NODES / 2),
                directories: vec![folder("child")],
                ..Default::default()
            }),
            children: vec![api::Directory {
                files: files(MAX_NODES / 2 - 1),
                ..Default::default()
            }],
        };
        check(&tree.encode_to_vec()).unwrap();
        tree.children[0].files.push(file("last".into(), b"", false));
        rejected(&tree.encode_to_vec(), Code::ResourceExhausted);
    }

    #[test]
    fn byte_budget_includes_the_entire_tree_wire() {
        let tree = |len| {
            api::Tree {
                root: Some(api::Directory {
                    files: vec![file("x".repeat(len), b"x", false)],
                    ..Default::default()
                }),
                children: Vec::new(),
            }
            .encode_to_vec()
        };
        let overhead = tree(MAX_BYTES).len() - MAX_BYTES;
        let exact = tree(MAX_BYTES - overhead);
        assert_eq!(exact.len(), MAX_BYTES);
        check(&exact).unwrap();
        let over = tree(MAX_BYTES - overhead + 1);
        assert_eq!(over.len(), MAX_BYTES + 1);
        rejected(&over, Code::ResourceExhausted);
    }

    #[test]
    fn rejects_missing_repeated_unknown_and_malformed_tree_fields() {
        for wire in [
            &[][..],
            &[CHILD, 0],
            &[ROOT, 0, ROOT, 0],
            &[CHILD, 0, ROOT, 0],
            &[ROOT, 0, 0x1a, 0],
            &[ROOT, 0, 0x1b, 0x1c],
            &[0x08, 0],
            &[0x8a, 0, 0],
            &[ROOT, 0x80, 0],
            &[ROOT, 0x80],
            &[ROOT, 1],
            &[
                ROOT, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2,
            ],
        ] {
            rejected(wire, Code::InvalidArgument);
        }
    }

    #[test]
    fn rejects_unsupported_fields_at_each_nested_level() {
        for tag in [0x1a, 0x22, 0x2a, 0x32] {
            rejected(&frame(ROOT, &[tag, 0]), Code::InvalidArgument);
        }
        let plain_file = file("f".into(), b"x", false).encode_to_vec();
        for field in [&[0x32, 0][..], &[0x1a, 0], &[0x2a, 0], &[0x38, 1]] {
            let mut bad = plain_file.clone();
            bad.extend(field);
            rejected(&frame(ROOT, &frame(FILE, &bad)), Code::InvalidArgument);
        }
        let mut child = folder("d").encode_to_vec();
        child.extend([EXECUTABLE, 1]);
        rejected(
            &frame(ROOT, &frame(DIRECTORY, &child)),
            Code::InvalidArgument,
        );
    }

    #[test]
    fn rejects_ambiguous_node_fields_and_digest_encodings() {
        let plain = file("f".into(), b"x", false).encode_to_vec();
        for tail in [
            &[EXECUTABLE, 0][..],
            &[EXECUTABLE, 2],
            &[EXECUTABLE, 0x81, 0],
            &[EXECUTABLE, 1, EXECUTABLE, 1],
            &[DIGEST, 0],
            &[NAME, 1, b'g'],
        ] {
            let mut bad = plain.clone();
            bad.extend(tail);
            rejected(&frame(ROOT, &frame(FILE, &bad)), Code::InvalidArgument);
        }
        for tail in [
            &[SIZE, 0][..],
            &[SIZE, 0x81, 0],
            &[SIZE, 1, SIZE, 2],
            &[0x1a, 0],
            &[
                SIZE, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1,
            ],
        ] {
            let mut invalid_digest = frame(HASH, &[b'a'; 64]);
            invalid_digest.extend(tail);
            let mut node = frame(NAME, b"f");
            node.extend(frame(DIGEST, &invalid_digest));
            rejected(&frame(ROOT, &frame(FILE, &node)), Code::InvalidArgument);
        }
        for hash in [&[b'a'; 63][..], &[b'A'; 64]] {
            let mut node = frame(NAME, b"f");
            node.extend(frame(DIGEST, &frame(HASH, hash)));
            rejected(&frame(ROOT, &frame(FILE, &node)), Code::InvalidArgument);
        }
        rejected(
            &frame(ROOT, &frame(FILE, &frame(NAME, b"f"))),
            Code::InvalidArgument,
        );
    }

    #[test]
    fn rejects_invalid_unsorted_or_colliding_names() {
        for name in [&b""[..], b".", b"..", b"a/b", b"a\0b", &[0xff]] {
            let mut node = frame(NAME, name);
            node.extend(frame(DIGEST, &blob(b"").encode_to_vec()));
            rejected(&frame(ROOT, &frame(FILE, &node)), Code::InvalidArgument);
        }
        for (files, folders) in [
            (["z", "a"], ["b", "c"]),
            (["a", "a"], ["b", "c"]),
            (["a", "z"], ["c", "b"]),
            (["a", "z"], ["b", "b"]),
            (["a", "z"], ["b", "z"]),
        ] {
            let directory = api::Directory {
                files: files.map(|name| file(name.into(), b"", false)).into(),
                directories: folders.map(folder).into(),
                ..Default::default()
            };
            rejected(
                &frame(ROOT, &directory.encode_to_vec()),
                Code::InvalidArgument,
            );
        }
        let mut disordered = frame(DIRECTORY, &folder("d").encode_to_vec());
        disordered.extend(frame(FILE, &file("a".into(), b"", false).encode_to_vec()));
        rejected(&frame(ROOT, &disordered), Code::InvalidArgument);
    }
}
