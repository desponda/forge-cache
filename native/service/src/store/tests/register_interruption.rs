//! Recovery ledger for a splice whose source boundaries differ from its CDC cuts.
#![cfg(target_os = "linux")]

use super::{Dir, Key, Store, digest, failed_sync};
use rustix::process::{Resource, Rlimit, Signal, getrlimit, setrlimit};
use std::{
    fs,
    io::ErrorKind,
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const PAYLOAD: &str = "payload.v1.seg";
const INDEX: &str = "index.mapping.v1.redb";
const SHORT_WRITE_ROOT: &str = "TEST_REGISTER_SHORT_WRITE_ROOT";
const MAX_CHUNK: usize = 256 << 10;
const SHORT_CHUNK: usize = (16 << 10) + 2;
const PRIOR_OBJECTS: u64 = 5;
const PADDING_PARTS: u8 = 24;
const PRIOR_PARTS: u64 = PADDING_PARTS as u64 + 4;
const TOTAL_PARTS: u64 = PRIOR_PARTS + 3;

fn object(bytes: &[u8]) -> (Key, u64) {
    (digest(bytes), bytes.len() as u64)
}

fn short_chunk(tag: u8) -> Vec<u8> {
    let mut bytes = vec![tag; SHORT_CHUNK - 2];
    // A known CDC boundary just after its 16 KiB minimum.
    bytes.extend_from_slice(b"hl");
    bytes
}

struct Assembly {
    padding: Vec<u8>,
    sources: [Vec<u8>; 4],
    parent: Vec<u8>,
    extents: Vec<u8>,
    wrong: Key,
}

impl Assembly {
    fn new() -> Self {
        let a = short_chunk(81);
        let b = short_chunk(82);
        let parent = [&a[..], &b, &a].concat();
        let [a_mid, b_head, a_head] = [5003, 4099, 2049];
        let sources = [
            a[..a_mid].to_vec(),
            [&a[a_mid..], &b[..b_head]].concat(),
            [&b[b_head..], &a[..a_head]].concat(),
            a[a_head..].to_vec(),
        ];
        assert!(sources.iter().all(|source| source.len() < SHORT_CHUNK - 2));
        assert_eq!(sources.concat(), parent);
        Self {
            // Keep the file-size limit safely above the fixture's redb file.
            // Each constant tagged run is a distinct maximum-width extent.
            padding: (20..20 + PADDING_PARTS)
                .flat_map(|tag| std::iter::repeat_n(tag, MAX_CHUNK))
                .collect(),
            sources,
            parent,
            extents: [&a[..], &b].concat(),
            wrong: digest(&[&b[..], &a, &a].concat()),
        }
    }

    fn committed(&self, published: bool) -> u64 {
        (self.padding.len() + self.parent.len()) as u64
            + if published {
                self.extents.len() as u64
            } else {
                0
            }
    }

    fn physical(&self, appended: usize) -> Vec<u8> {
        [&self.padding[..], &self.parent, &self.extents[..appended]].concat()
    }

    fn open(&self, dir: &Path, existing: bool) -> Store {
        Store::open_mapping(
            dir,
            self.committed(true),
            PRIOR_OBJECTS + 1,
            TOTAL_PARTS,
            existing,
        )
        .unwrap()
    }

    fn seed(&self, dir: &Path) -> Store {
        let mut store = self.open(dir, false);
        store.put(digest(&self.padding), &self.padding).unwrap();
        for source in &self.sources {
            store.put(digest(source), source).unwrap();
        }
        self.check(&store, false, 0, true);
        assert!(fs::read(dir.join(PAYLOAD)).unwrap() == self.physical(0));
        store
    }

    fn register(&self, store: &mut Store, key: Key) -> std::io::Result<()> {
        store.register_chunk_mapping(
            key,
            self.parent.len() as u64,
            &self.sources.each_ref().map(|source| object(source)),
        )
    }

    fn check(&self, store: &Store, published: bool, tail: u64, writable: bool) {
        for source in std::iter::once(&self.padding).chain(&self.sources) {
            let (key, size) = object(source);
            assert!(store.get(key, size).unwrap().as_deref() == Some(source.as_slice()));
        }
        let (key, size) = object(&self.parent);
        assert_eq!(
            store.get(key, size).unwrap().as_deref(),
            published.then_some(self.parent.as_slice())
        );
        if !published {
            assert!(!store.contains(key, size).unwrap());
        }
        assert!(!store.contains(self.wrong, size).unwrap());
        for extent in self.extents.as_chunks::<SHORT_CHUNK>().0 {
            let (key, size) = object(extent);
            assert!(
                !store.contains(key, size).unwrap(),
                "registration exposed a separate CAS alias"
            );
        }
        let summary = store.inventory_summary().unwrap();
        assert_eq!(summary.objects, PRIOR_OBJECTS + u64::from(published));
        assert_eq!(summary.chunks, PRIOR_PARTS + 2 * u64::from(published));
        assert_eq!(summary.cas_parts, PRIOR_PARTS + 3 * u64::from(published));
        assert_eq!(summary.committed_end, self.committed(published));
        assert_eq!(summary.tail_bytes, tail);
        assert_eq!(summary.bytes_quota.used, self.committed(published) + tail);
        assert_eq!(summary.segment_writable, writable);
    }

    fn replay_after_tail(&self, dir: &Path, appended: usize) {
        let tail = appended as u64;
        let mut store = self.open(dir, true);
        self.check(&store, false, tail, true);
        let key = digest(&self.parent);
        let revision = store.inventory_summary().unwrap();
        assert_eq!(
            self.register(&mut store, key).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(store.inventory_summary().unwrap(), revision);
        assert!(fs::read(dir.join(PAYLOAD)).unwrap() == self.physical(appended));

        assert_eq!(store.trim().unwrap(), tail);
        assert_eq!(store.trim().unwrap(), 0);
        assert!(fs::read(dir.join(PAYLOAD)).unwrap() == self.physical(0));
        self.register(&mut store, key).unwrap();
        self.check(&store, true, 0, true);
        let full_bytes = self.physical(self.extents.len());
        assert!(fs::read(dir.join(PAYLOAD)).unwrap() == full_bytes);
        drop(store);

        let mut store = self.open(dir, true);
        self.check(&store, true, 0, true);
        let observation = failed_sync::inject(&mut store, dir);
        let before = observation.io_counts();
        self.register(&mut store, key).unwrap();
        assert_eq!(
            observation.io_counts(),
            before,
            "idempotent retry wrote the index"
        );
        assert!(fs::read(dir.join(PAYLOAD)).unwrap() == full_bytes);
        let audited = store.audit(None).unwrap();
        assert_eq!(
            (audited.end, audited.parts),
            (self.committed(true), TOTAL_PARTS)
        );
    }
}

#[test]
fn wrong_parent_digest_leaves_assembly_extents_unpublished() {
    let dir = Dir::new();
    let case = Assembly::new();
    let mut store = case.seed(&dir.0);
    let observation = failed_sync::inject(&mut store, &dir.0);
    let writes = observation.io_counts();
    let error = case.register(&mut store, case.wrong).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(observation.io_counts(), writes);
    case.check(&store, false, 0, true);
    assert!(fs::read(dir.0.join(PAYLOAD)).unwrap() == case.physical(0));
    drop(store);

    let mut store = case.open(&dir.0, true);
    case.check(&store, false, 0, true);
    case.register(&mut store, digest(&case.parent)).unwrap();
    case.check(&store, true, 0, true);
    // The third logical part repeats the first. Only two physical extents
    // fit under the byte quota, while all three count toward the part quota.
    assert!(fs::read(dir.0.join(PAYLOAD)).unwrap() == case.physical(case.extents.len()));
}

#[test]
fn assembly_index_write_after_payload_append_leaves_only_charged_tail() {
    let dir = Dir::new();
    let case = Assembly::new();
    let mut store = case.seed(&dir.0);
    let failure = failed_sync::inject_with_cache_size(&mut store, &dir.0, 0);
    let syncs = failure.io_counts().1;
    let path = dir.0.join(PAYLOAD);
    failure.arm_post_payload_write(&path, case.committed(true));
    let error = case.register(&mut store, digest(&case.parent)).unwrap_err();
    assert!(error.to_string().contains("injected redb write"), "{error}");
    assert!(failure.write_failed());
    assert_eq!(failure.io_counts().1, syncs);
    assert!(
        store.inventory_summary().is_err(),
        "uncertain index was still readable"
    );
    assert!(fs::read(&path).unwrap() == case.physical(case.extents.len()));
    drop(store);
    case.replay_after_tail(&dir.0, case.extents.len());
}

#[test]
fn physical_short_write_fences_assembly_until_reopen_and_trim() {
    let dir = Dir::new();
    let case = Assembly::new();
    drop(case.seed(&dir.0));

    // Set the disposition in the private subprocess, then apply a soft
    // file-size limit there. The test harness and parallel tests are untouched.
    let module = module_path!().split_once("::").unwrap().1;
    let fence = super::SPAWN_FENCE.lock().unwrap();
    let mut child = Command::new("/bin/sh")
        .env_clear()
        .env(SHORT_WRITE_ROOT, &dir.0)
        .args([
            "-c",
            "trap '' \"$1\" || exit 125; shift; exec \"$@\"",
            "register-short-write",
        ])
        .arg(Signal::XFSZ.as_raw().to_string())
        .arg(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::short_write_child"),
        ])
        .stdin(Stdio::null())
        .spawn()
        .expect("spawn isolated file limit fixture");
    drop(fence);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                assert!(status.success(), "short-write child exited with {status}");
                break;
            }
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
            other => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("short-write child did not exit within its deadline: {other:?}");
            }
        }
    }
    case.replay_after_tail(&dir.0, SHORT_CHUNK + 731);
}

#[test]
#[ignore = "subprocess for physical_short_write_fences_assembly_until_reopen_and_trim"]
fn short_write_child() {
    let root = std::env::var_os(SHORT_WRITE_ROOT).expect("private short-write fixture directory");
    let root = Path::new(&root);
    let case = Assembly::new();
    let mut store = case.open(root, true);
    let appended = SHORT_CHUNK + 731;
    let cap = case.committed(false) + appended as u64;
    let index_len = fs::metadata(root.join(INDEX)).unwrap().len();
    assert!(
        index_len < cap,
        "index {index_len} must be shorter than file limit {cap}"
    );
    let old_limit = getrlimit(Resource::Fsize);
    setrlimit(
        Resource::Fsize,
        Rlimit {
            current: Some(cap),
            maximum: old_limit.maximum,
        },
    )
    .unwrap();
    let result = case.register(&mut store, digest(&case.parent));
    setrlimit(Resource::Fsize, old_limit).unwrap();
    assert_eq!(result.unwrap_err().kind(), ErrorKind::FileTooLarge);
    // The live handle charges the full attempted reservation. Reopen
    // subsequently charges only the physically present, unpublished prefix.
    case.check(&store, false, case.extents.len() as u64, false);
    assert!(store.trim().is_err());
    assert!(case.register(&mut store, digest(&case.parent)).is_err());
    assert!(fs::read(root.join(PAYLOAD)).unwrap() == case.physical(appended));
}

#[test]
fn full_volume_assembly_reuses_distinct_extents_but_enforces_part_quota() {
    let dir = Dir::new();
    let a = short_chunk(81);
    let b = short_chunk(82);
    let physical = [&a[..], &b].concat();
    let parent = [&b[..], &a, &b].concat();
    let (key, size) = object(&parent);
    let recipe = [object(&b), object(&a), object(&b)];
    let cap = physical.len() as u64;
    let mut store = Store::open_mapping(&dir.0, cap, 3, 4, false).unwrap();
    for source in [&a, &b] {
        store.put(digest(source), source).unwrap();
    }
    let before = store.inventory_summary().unwrap();
    assert_eq!(
        (before.bytes_quota.remaining, before.parts_quota.remaining),
        (0, 2)
    );
    assert_eq!(
        store
            .register_chunk_mapping(key, size, &recipe)
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(store.inventory_summary().unwrap(), before);
    drop(store);

    let mut store = Store::open_mapping(&dir.0, cap, 3, 5, true).unwrap();
    assert!(!store.contains(key, size).unwrap());
    assert!(fs::read(dir.0.join(PAYLOAD)).unwrap() == physical);
    store.register_chunk_mapping(key, size, &recipe).unwrap();
    let summary = store.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.chunks, summary.cas_parts),
        (3, 2, 5)
    );
    assert_eq!(
        (
            summary.bytes_quota.remaining,
            summary.objects_quota.remaining,
            summary.parts_quota.remaining
        ),
        (0, 0, 0)
    );
    drop(store);

    let mut store = Store::open_mapping(&dir.0, cap, 3, 5, true).unwrap();
    for data in [&a, &b, &parent] {
        assert!(
            store
                .get(digest(data), data.len() as u64)
                .unwrap()
                .as_deref()
                == Some(data.as_slice())
        );
    }
    let observation = failed_sync::inject(&mut store, &dir.0);
    let writes = observation.io_counts();
    store.register_chunk_mapping(key, size, &recipe).unwrap();
    assert_eq!(observation.io_counts(), writes);
    assert_eq!(store.inventory_summary().unwrap(), summary);
    assert!(fs::read(dir.0.join(PAYLOAD)).unwrap() == physical);
}
