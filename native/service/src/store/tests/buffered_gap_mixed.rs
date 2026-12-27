//! A mixed sparse batch must leave both manifests unpublished on a short append.
#![cfg(target_os = "linux")]

use crate::store::{
    LARGE_INDEX_FILE, LargeRetirement, SPAWN_FENCE, STORE_SEGMENT_FILE, Store, cas_dir::Dir, digest,
};
use rustix::process::{Resource, Rlimit, Signal, getrlimit, setrlimit};
use std::{
    fs::{self, File},
    io::ErrorKind,
    os::unix::fs::FileExt,
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const LEFT_TAGS: std::ops::Range<u8> = 20..44;
const LEFT_END: usize = 24 * CHUNK;
const OLD_END: usize = LEFT_END + 2 * BLOCK;
const CAPACITY: u64 = (OLD_END + BLOCK) as u64;
const APPEND_PREFIX: usize = 731;
const OBJECTS: u64 = 8;
const PARTS: u64 = 64;
const CHILD_ROOT: &str = "TEST_BUFFERED_GAP_MIXED_ROOT";
const VICTIM: [u8; BLOCK] = [51; BLOCK];
const RIGHT: [u8; BLOCK] = [52; BLOCK];
const APPEND: [u8; BLOCK] = [53; BLOCK];
const REFILL: [u8; BLOCK] = [54; BLOCK];

fn batch() -> [([u8; 32], &'static [u8]); 2] {
    // The first item uses all EOF headroom. The second must use the only gap.
    [(digest(&APPEND), &APPEND), (digest(&REFILL), &REFILL)]
}

fn open(root: &Path, strict: bool) -> Store {
    Store::open_large(root, CAPACITY, OBJECTS, PARTS, strict).unwrap()
}

fn expect_bytes(store: &Store, data: &[u8]) {
    assert!(
        store
            .get(digest(data), data.len() as u64)
            .unwrap()
            .as_deref()
            == Some(data),
        "expected exact committed bytes for {}-byte object",
        data.len()
    );
}

fn check_store(root: &Path, store: &Store, member: [u8; 32], left: &[u8], published: bool) {
    assert_eq!(store.member_id().unwrap(), Some(member));
    let summary = store.inventory_summary().unwrap();
    let count = if published { 4 } else { 2 };
    let end = if published { CAPACITY } else { OLD_END as u64 };
    assert_eq!(summary.objects, count);
    assert_eq!(summary.committed_end, end);
    assert_eq!(summary.tail_bytes, 0);
    assert!(summary.segment_writable);
    assert_eq!(
        fs::metadata(root.join(STORE_SEGMENT_FILE)).unwrap().len(),
        end
    );
    expect_bytes(store, left);
    expect_bytes(store, &RIGHT);
    assert!(store.get(digest(&VICTIM), BLOCK as u64).unwrap().is_none());
    for data in [&APPEND, &REFILL] {
        if published {
            expect_bytes(store, data);
        } else {
            assert!(store.get(digest(data), BLOCK as u64).unwrap().is_none());
        }
    }
}

fn check_segment(root: &Path, gap: &[u8; BLOCK], appended: &[u8]) {
    // Inspect bounded raw ranges before opening the Store, which can trim EOF.
    let file = File::open(root.join(STORE_SEGMENT_FILE)).unwrap();
    assert_eq!(
        file.metadata().unwrap().len(),
        (OLD_END + appended.len()) as u64
    );
    let mut blocks = [0; 3 * BLOCK];
    file.read_exact_at(&mut blocks, (LEFT_END - BLOCK) as u64)
        .unwrap();
    assert_eq!(&blocks[..BLOCK], &[LEFT_TAGS.end - 1; BLOCK]);
    assert_eq!(&blocks[BLOCK..2 * BLOCK], gap);
    assert_eq!(&blocks[2 * BLOCK..], &RIGHT);
    let mut suffix = [0; BLOCK];
    file.read_exact_at(&mut suffix[..appended.len()], OLD_END as u64)
        .unwrap();
    assert_eq!(&suffix[..appended.len()], appended);
}

#[test]
fn mixed_batch_short_append_keeps_both_manifests_unpublished() {
    let dir = Dir::new();
    let root = &dir.0;
    // Distinct, maximum-width chunks keep the disposable segment comfortably
    // above the redb file size, since the child limit applies to both files.
    let left: Vec<u8> = LEFT_TAGS
        .flat_map(|tag| std::iter::repeat_n(tag, CHUNK))
        .collect();
    let mut store = open(root, false);
    let member = store.ensure_member_id().unwrap();
    for data in [left.as_slice(), &VICTIM, &RIGHT] {
        store.put(digest(data), data).unwrap();
    }
    drop(store);
    assert_eq!(
        LargeRetirement::inspect(
            root,
            member,
            CAPACITY,
            OBJECTS,
            PARTS,
            &[(digest(&VICTIM), BLOCK as u64)],
        )
        .unwrap()
        .apply()
        .unwrap(),
        (1, 0)
    );
    check_segment(root, &VICTIM, &[]);

    run_short_append_child(root);
    // Both payload writes reached their intended locations. The interior
    // transaction had to finish its sync before the append could start.
    check_segment(root, &REFILL, &APPEND[..APPEND_PREFIX]);

    let mut store = open(root, true);
    check_store(root, &store, member, &left, false);
    assert_eq!(
        store.large_gap,
        Some(LEFT_END as u64..(LEFT_END + BLOCK) as u64)
    );
    let results = store.put_batch(&batch()).unwrap();
    assert_eq!(results.len(), 2);
    for result in results {
        result.expect("both original batch items must succeed on retry");
    }
    drop(store);

    check_segment(root, &REFILL, &APPEND);
    let store = open(root, true);
    check_store(root, &store, member, &left, true);
}

fn run_short_append_child(root: &Path) {
    let module = module_path!().split_once("::").unwrap().1;
    let fence = SPAWN_FENCE.lock().unwrap();
    // All seed handles are closed. Use the shared fork-to-exec fence, and
    // ignore SIGXFSZ only in this child so the write returns EFBIG.
    let mut child = Command::new("/bin/sh")
        .env_clear()
        .env(CHILD_ROOT, root)
        .args([
            "-c",
            "trap '' \"$1\" || exit 125; shift; exec \"$@\"",
            "buffered-gap-mixed",
        ])
        .arg(Signal::XFSZ.as_raw().to_string())
        .arg(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::short_append_child"),
        ])
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    drop(fence);

    let until = Instant::now() + Duration::from_secs(20);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                assert!(status.success(), "short-append child exited with {status}");
                return;
            }
            Ok(None) if Instant::now() < until => thread::sleep(Duration::from_millis(5)),
            other => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("short-append child failed to exit within its deadline: {other:?}");
            }
        }
    }
}

#[test]
#[ignore = "private subprocess for mixed_batch_short_append_keeps_both_manifests_unpublished"]
fn short_append_child() {
    let root = std::env::var_os(CHILD_ROOT).expect("private mixed short-append fixture directory");
    let root = Path::new(&root);
    let mut store = open(root, true);
    let limit = (OLD_END + APPEND_PREFIX) as u64;
    assert!(fs::metadata(root.join(LARGE_INDEX_FILE)).unwrap().len() < OLD_END as u64);
    let old_limit = getrlimit(Resource::Fsize);
    setrlimit(
        Resource::Fsize,
        Rlimit {
            current: Some(limit),
            maximum: old_limit.maximum,
        },
    )
    .unwrap();
    let result = store.put_batch(&batch());
    setrlimit(Resource::Fsize, old_limit).unwrap();

    let error = result.expect_err("the physical short write must fail the whole batch");
    assert_eq!(error.kind(), ErrorKind::FileTooLarge, "{error}");
    assert!(!store.inventory_summary().unwrap().segment_writable);
}
