//! Reclaim physical source extents after registration and preserve the
//! independently addressable parent and alias across compaction.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

use cas_dir::Dir;
use forge_service::store::{Ownership, Store};
use sha2::{Digest as _, Sha256};
use std::{fs, io, path::Path};

type Key = [u8; 32];
type Edge = (Key, u64);

const CHUNK: u64 = (16 << 10) + 2;
const SOURCE_BYTES: u64 = 2 * CHUNK;
const PHYSICAL: u64 = SOURCE_BYTES + CHUNK;
const ACTION_BYTES: u64 = 40;
const MAX_BYTES: u64 = PHYSICAL + 2 * ACTION_BYTES;
const MAX_OBJECTS: u64 = 8;
const MAX_PARTS: u64 = 8;

fn object(bytes: &[u8]) -> Edge {
    (Sha256::digest(bytes).into(), bytes.len() as u64)
}

fn open(path: &Path, existing: bool) -> Store {
    Store::open_mapping(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS, existing).unwrap()
}

// A deliberately independent action adapter. The storage layer treats action
// bytes as opaque and receives exact dependencies from a trusted decoder.
fn action(target: Edge) -> [u8; ACTION_BYTES as usize] {
    let mut bytes = [0; ACTION_BYTES as usize];
    bytes[..32].copy_from_slice(&target.0);
    bytes[32..].copy_from_slice(&target.1.to_be_bytes());
    bytes
}

fn decode(bytes: &[u8]) -> io::Result<Vec<Edge>> {
    let (key, size) = bytes
        .split_first_chunk::<32>()
        .ok_or(io::ErrorKind::InvalidData)?;
    let size = u64::from_be_bytes(size.try_into().map_err(|_| io::ErrorKind::InvalidData)?);
    Ok(vec![(*key, size)])
}

fn verify_blob(store: &Store, edge: Edge, bytes: Option<&[u8]>) {
    assert_eq!(store.contains(edge.0, edge.1).unwrap(), bytes.is_some());
    assert_eq!(store.get(edge.0, edge.1).unwrap().as_deref(), bytes);
}

fn verify_action(store: &Store, edge: Edge, bytes: Option<&[u8]>) {
    assert_eq!(store.get_action(edge.0, edge.1).unwrap().as_deref(), bytes);
}

fn usage(store: &Store, objects: u64, parts: u64, actions: u64, committed: u64, indexed: u64) {
    let summary = store.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.cas_parts, summary.actions),
        (objects, parts, actions)
    );
    assert_eq!(summary.committed_end, committed);
    assert_eq!(summary.indexed_bytes, Some(indexed));
    assert_eq!(summary.tail_bytes, 0);
    assert_eq!(summary.action_bytes, actions * ACTION_BYTES);
    assert_eq!(summary.objects_quota.used, objects + actions);
    assert_eq!(summary.parts_quota.used, parts + actions);
    assert_eq!(summary.bytes_quota.used, committed + actions * ACTION_BYTES);
}

#[test]
fn reclaimed_registration_sources_leave_a_shared_parent_and_alias() {
    let dir = Dir::new();
    let segment = dir.0.join("payload.v1.seg");
    // Known CDC v1 cut just beyond the minimum. The submitted recipe cuts
    // the concatenation at unrelated offsets, including across the middle
    // of the repeated chunk. Each input is a distinct one-part CAS object.
    let mut chunk = vec![81; 16 << 10];
    chunk.extend_from_slice(b"hl");
    let parent_bytes = [chunk.as_slice(), chunk.as_slice()].concat();
    let source_bytes = [
        &parent_bytes[..5003],
        &parent_bytes[5003..16_389],
        &parent_bytes[16_389..25_001],
        &parent_bytes[25_001..],
    ];
    let sources = source_bytes.map(object);
    let alias = object(&chunk);
    let parent = object(&parent_bytes);
    let parent_action = object(b"action for registered parent");
    let alias_action = object(b"action for published alias");
    let parent_result = action(parent);
    let alias_result = action(alias);

    let mut store = open(&dir.0, false);
    let identity = store
        .member_id()
        .unwrap()
        .expect("dedicated mapping identity");
    store.enable_occupancy().unwrap();
    for (source, bytes) in sources.into_iter().zip(source_bytes) {
        store.put(source.0, bytes).unwrap();
    }
    usage(&store, 4, 4, 0, SOURCE_BYTES, SOURCE_BYTES);
    store
        .register_chunk_mapping(parent.0, parent.1, &sources)
        .unwrap();
    usage(&store, 5, 6, 0, PHYSICAL, PHYSICAL);
    verify_blob(&store, alias, None);
    verify_blob(&store, parent, Some(&parent_bytes));

    store
        .put_action(parent_action.0, parent_action.1, &parent_result)
        .unwrap();
    assert_eq!(
        store.chunk_mapping(parent.0, parent.1).unwrap(),
        Some(vec![alias; 2])
    );
    usage(&store, 6, 7, 1, PHYSICAL, PHYSICAL);
    assert_eq!(
        fs::read(&segment).unwrap(),
        [&parent_bytes[..], &chunk[..]].concat()
    );
    assert_eq!(
        store
            .put_action(alias_action.0, alias_action.1, &alias_result)
            .unwrap_err()
            .kind(),
        io::ErrorKind::StorageFull
    );
    verify_action(&store, alias_action, None);

    for (index, (key, size)) in sources.into_iter().enumerate() {
        let preview = store.preview_eviction(key, decode).unwrap().unwrap();
        assert_eq!(
            (
                preview.exclusive_bytes,
                preview.reclaimable_bytes,
                preview.invalidations
            ),
            (size, 0, 0)
        );
        assert_eq!(store.evict(key, decode).unwrap(), Some((0, 0)));
        verify_blob(&store, (key, size), None);
        if index == 0 {
            // Only a metadata slot was recovered. The canonical extent
            // still pins the physical end, and the alias action can now fit.
            store
                .put_action(alias_action.0, alias_action.1, &alias_result)
                .unwrap();
            usage(&store, 5, 6, 2, PHYSICAL, PHYSICAL - size);
        }
    }
    usage(&store, 2, 3, 2, PHYSICAL, CHUNK);
    verify_action(&store, parent_action, Some(&parent_result));
    verify_action(&store, alias_action, Some(&alias_result));
    assert_eq!(store.compact().unwrap(), (CHUNK, SOURCE_BYTES));
    assert_eq!(fs::read(&segment).unwrap(), chunk);

    let mut store = open(&dir.0, true);
    assert_eq!(store.member_id().unwrap(), Some(identity));
    store.enable_occupancy().unwrap();
    let before = store.inventory_summary().unwrap();
    // A replay still resolves its submitted sources even when the parent
    // exists. The surviving alias supplies a valid replacement recipe.
    assert_eq!(
        store
            .register_chunk_mapping(parent.0, parent.1, &sources)
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
    store
        .register_chunk_mapping(parent.0, parent.1, &[alias; 2])
        .unwrap();
    assert_eq!(store.inventory_summary().unwrap(), before);
    assert_eq!(fs::read(&segment).unwrap(), chunk);
    store.enable_ownership_with_actions(decode).unwrap();
    usage(&store, 2, 3, 2, CHUNK, CHUNK);
    for (edge, parts, bytes) in [(parent, 2, &parent_bytes), (alias, 1, &chunk)] {
        verify_blob(&store, edge, Some(bytes));
        assert_eq!(
            store.ownership(edge.0).unwrap(),
            Some(Ownership {
                parts,
                exclusive_chunks: 0,
                exclusive_bytes: 0,
                dependent_actions: Some(1),
            })
        );
    }

    // Logical action dependencies and physical extent owners are separate.
    // Removing the alias invalidates its own action and leaves both parent
    // references and the parent's action intact.
    assert_eq!(store.evict(alias.0, decode).unwrap(), Some((1, 0)));
    verify_blob(&store, alias, None);
    verify_action(&store, alias_action, None);
    verify_blob(&store, parent, Some(&parent_bytes));
    verify_action(&store, parent_action, Some(&parent_result));
    store.enable_ownership_with_actions(decode).unwrap();
    usage(&store, 1, 2, 1, CHUNK, CHUNK);
    assert_eq!(
        store.ownership(parent.0).unwrap(),
        Some(Ownership {
            parts: 2,
            exclusive_chunks: 1,
            exclusive_bytes: CHUNK,
            dependent_actions: Some(1),
        })
    );
    assert_eq!(store.evict_tail(parent.0, 1).unwrap(), None);
    assert_eq!(store.evict(parent.0, decode).unwrap(), Some((1, CHUNK)));
    drop(store);

    let mut store = open(&dir.0, true);
    assert_eq!(store.member_id().unwrap(), Some(identity));
    store.enable_occupancy().unwrap();
    usage(&store, 0, 0, 0, 0, 0);
    verify_blob(&store, parent, None);
    verify_blob(&store, alias, None);
    verify_action(&store, parent_action, None);
    verify_action(&store, alias_action, None);
    assert_eq!(store.trim().unwrap(), 0);
}
