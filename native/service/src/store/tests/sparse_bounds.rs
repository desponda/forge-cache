//! A sparse transition must preserve an ineligible stopped owner verbatim.
use super::*;
use cas_dir::Dir;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};

const CAPACITY: u64 = 64 << 10;
const OBJECTS_LIMIT: u64 = 8;
const PARTS_LIMIT: u64 = 32;
const SELECTED: &[u8] = &[0x6b; 8192];
const SURVIVOR: &[u8] = b"retained after the selected extent";
const ACTION: Key = [0x55; 32];
const ACTION_SIZE: u64 = 11;

fn item(data: &[u8]) -> (Key, u64) {
    (digest(data), data.len() as u64)
}

fn open(dir: &Path, existing: bool) -> Store {
    Store::open_large(dir, CAPACITY, OBJECTS_LIMIT, PARTS_LIMIT, existing).unwrap()
}

fn seed(dir: &Path) -> (Store, Key) {
    let mut store = open(dir, false);
    let pin = store.ensure_member_id().unwrap();
    // A live object after the selected extent keeps an interior hole on success.
    for bytes in [SELECTED, SURVIVOR] {
        store.put(digest(bytes), bytes).unwrap();
    }
    (store, pin)
}

fn inspect(dir: &Path, pin: Key) -> io::Result<LargeRetirement> {
    LargeRetirement::inspect(
        dir,
        pin,
        CAPACITY,
        OBJECTS_LIMIT,
        PARTS_LIMIT,
        &[item(SELECTED)],
    )
}

fn raw_index(dir: &Path) -> Vec<u8> {
    const LIMIT: u64 = 8 << 20;
    let mut bytes = Vec::new();
    File::open(dir.join(LARGE_INDEX_FILE))
        .unwrap()
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(
        bytes.len() as u64 <= LIMIT,
        "tiny fixture index exceeded its budget"
    );
    bytes
}

fn check_bytes(store: &Store, data: &[u8]) {
    let (key, size) = item(data);
    assert_eq!(store.get(key, size).unwrap().as_deref(), Some(data));
}

fn refuse_without_changes(dir: &Path, store: Store, pin: Key, case: &str) -> Store {
    let summary = store.inventory_summary().unwrap();
    drop(store);
    let segment = dir.join(STORE_SEGMENT_FILE);
    assert_eq!(fs::read(&segment).unwrap(), [SELECTED, SURVIVOR].concat());
    let index = raw_index(dir);
    // First test a clean segment so an interrupted append cannot explain refusal.
    assert!(inspect(dir, pin).is_err(), "inspect accepted clean {case}");
    assert_eq!(fs::read(&segment).unwrap(), [SELECTED, SURVIVOR].concat());
    assert!(raw_index(dir) == index, "{case}: inspect changed the index");

    // The matching pin alone cannot authorize removing an unpublished suffix.
    let suffix = b"unpublished suffix";
    let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
    file.write_all(suffix).unwrap();
    file.sync_all().unwrap();
    drop(file);

    assert!(inspect(dir, pin).is_err(), "inspect accepted {case}");
    assert_eq!(
        fs::read(&segment).unwrap(),
        [SELECTED, SURVIVOR, suffix].concat(),
        "{case}: inspect changed the segment"
    );
    assert!(raw_index(dir) == index, "{case}: inspect changed the index");

    // Strict serving recovery remains possible and may trim the staged suffix.
    let store = open(dir, true);
    assert_eq!(store.member_id().unwrap(), Some(pin));
    assert_eq!(store.inventory_summary().unwrap(), summary);
    check_bytes(&store, SELECTED);
    check_bytes(&store, SURVIVOR);
    store
}

fn action_result() -> Vec<u8> {
    // REAPI ActionResult.stdout_digest points to SELECTED (8192 bytes).
    let mut result = vec![0x32, 69, 0x0a, 64];
    for byte in digest(SELECTED) {
        result.extend_from_slice(format!("{byte:02x}").as_bytes());
    }
    result.extend_from_slice(&[0x10, 0x80, 0x40]);
    result
}

#[test]
fn sparse_inspect_refuses_a_live_action_dependency_without_changes() {
    let dir = Dir::new();
    let (mut store, pin) = seed(&dir.0);
    let result = action_result();
    store.put_action(ACTION, ACTION_SIZE, &result).unwrap();

    let store = refuse_without_changes(&dir.0, store, pin, "live action");
    assert_eq!(store.get_action(ACTION, ACTION_SIZE).unwrap(), Some(result));
}

#[test]
fn sparse_inspect_refuses_a_repair_obligation_without_changes() {
    let dir = Dir::new();
    let (mut store, pin) = seed(&dir.0);
    let debt = item(SELECTED);
    store.queue_repairs(&[debt]).unwrap();

    let store = refuse_without_changes(&dir.0, store, pin, "repair obligation");
    assert_eq!(store.pending_repairs(None).unwrap(), [debt]);
}

#[test]
fn sparse_inspect_refuses_unknown_tables_without_changes() {
    for multimap in [false, true] {
        let dir = Dir::new();
        let (store, pin) = seed(&dir.0);
        let tx = store.index().unwrap().begin_write().unwrap();
        let case = if multimap {
            tx.open_multimap_table(redb::MultimapTableDefinition::<u8, u8>::new("future"))
                .unwrap()
                .insert(1, 2)
                .unwrap();
            "unknown multimap table"
        } else {
            tx.open_table(TableDefinition::<u8, u8>::new("future"))
                .unwrap()
                .insert(1, 2)
                .unwrap();
            "unknown ordinary table"
        };
        tx.commit().unwrap();
        refuse_without_changes(&dir.0, store, pin, case);
    }
}

#[test]
fn sparse_owner_refuses_action_publication_after_strict_reopen() {
    let dir = Dir::new();
    let (store, pin) = seed(&dir.0);
    drop(store);
    assert_eq!(inspect(&dir.0, pin).unwrap().apply().unwrap(), (1, 0));

    let index = raw_index(&dir.0);
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let payload = fs::read(&segment).unwrap();
    let mut store = open(&dir.0, true);
    let summary = store.inventory_summary().unwrap();
    // Empty ActionResult is valid with normal admission and needs no CAS
    // references. A missing dependency must not explain this refusal.
    assert!(store.put_action(ACTION, ACTION_SIZE, b"").is_err());
    assert_eq!(store.get_action(ACTION, ACTION_SIZE).unwrap(), None);
    assert_eq!(store.inventory_summary().unwrap(), summary);
    drop(store);
    assert!(
        raw_index(&dir.0) == index,
        "refused action changed the index"
    );

    assert_eq!(fs::read(&segment).unwrap(), payload);

    let store = open(&dir.0, true);
    assert_eq!(store.member_id().unwrap(), Some(pin));
    assert_eq!(store.inventory_summary().unwrap(), summary);
    assert_eq!(store.get_action(ACTION, ACTION_SIZE).unwrap(), None);
    let (key, size) = item(SELECTED);
    assert!(!store.contains(key, size).unwrap());
    check_bytes(&store, SURVIVOR);
}
