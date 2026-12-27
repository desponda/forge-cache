//! Real short write between the two extents of a split refill.
use super::*;

// Keep the index smaller than the segment when constraining file growth.
const SHORT_CHUNKS: usize = 24;
const SHORT_LEFT: usize = SHORT_CHUNKS * CHUNK + COMMAND.len();
const SHORT_END: usize = SHORT_LEFT + OBJECT + GUARD.len();
const SHORT_LIMIT: usize = SHORT_END + 731;
const SHORT_CAPACITY: usize = SHORT_END + REST;
const SHORT_PARTS: u64 = 64;
const SHORT_CHILD_ROOT: &str = "TEST_DISPOSABLE_MIXED_SHORT_ROOT";

fn short_left() -> Vec<u8> {
    let mut bytes: Vec<_> = (40..40 + SHORT_CHUNKS as u8)
        .flat_map(|tag| std::iter::repeat_n(tag, CHUNK))
        .collect();
    bytes.extend_from_slice(&COMMAND);
    assert!(
        split(&bytes)
            .map(<[u8]>::len)
            .eq(std::iter::repeat_n(CHUNK, SHORT_CHUNKS).chain([COMMAND.len()]))
    );
    bytes
}

fn open_short(root: &Path, strict: bool) -> Store {
    Store::open_disposable(
        root,
        SHORT_CAPACITY as u64,
        WIDE_OBJECTS,
        SHORT_PARTS,
        strict,
    )
    .unwrap()
}

#[test]
fn short_append_after_gap_write_reopens_without_either_manifest_and_retries() {
    let dir = Dir::new();
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let left = short_left();
    let old = content(16);
    let incoming = content(23);
    let mut store = open_short(&dir.0, false);
    let pin = store.ensure_member_id().unwrap();
    for data in [left.as_slice(), &old, &GUARD] {
        store.put(digest(data), data).unwrap();
    }
    drop(store);
    let before = fs::read(&segment).unwrap();
    assert_eq!(before.len(), SHORT_END);

    run_short_child(&dir.0);
    let interrupted = fs::read(&segment).unwrap();
    let lo = SHORT_LEFT.next_multiple_of(BLOCK);
    let hi = (SHORT_LEFT + OBJECT) / BLOCK * BLOCK;
    assert_eq!(interrupted.len(), SHORT_LIMIT);
    assert_eq!(&interrupted[..lo], &before[..lo]);
    assert_eq!(&interrupted[hi..SHORT_END], &before[hi..]);
    assert!(
        (lo..=hi - CHUNK)
            .step_by(BLOCK)
            .any(|offset| { interrupted[offset..offset + CHUNK] == incoming[..CHUNK] })
    );
    assert_eq!(
        &interrupted[SHORT_END..],
        &incoming[CHUNK..CHUNK + SHORT_LIMIT - SHORT_END]
    );

    let mut cache = retain(open_short(&dir.0, true));
    check_usage(
        cache.store(),
        pin,
        2,
        SHORT_CHUNKS as u64 + 2,
        SHORT_END,
        SHORT_LEFT + GUARD.len(),
    );
    assert!(fs::read(&segment).unwrap() == interrupted[..SHORT_END]);
    committed(cache.store(), &left);
    committed(cache.store(), &GUARD);
    absent(cache.store(), &old);
    absent(cache.store(), &incoming);
    let restored = cache.put(digest(&incoming), &incoming).unwrap();
    assert_eq!(
        restored.placement,
        Placement::Stored,
        "the audited hole can be reused without another eviction"
    );
    drop(cache);

    let cache = retain(open_short(&dir.0, true));
    check_usage(
        cache.store(),
        pin,
        3,
        SHORT_CHUNKS as u64 + 4,
        SHORT_CAPACITY,
        SHORT_END,
    );
    check_mixed(cache.store(), &segment, &before, SHORT_LEFT, &incoming);
    committed(cache.store(), &left);
    committed(cache.store(), &GUARD);
    committed(cache.store(), &incoming);
    absent(cache.store(), &old);
}

fn run_short_child(root: &Path) {
    use rustix::process::Signal;
    use std::{
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    let test = module_path!().split_once("::").unwrap().1;
    // The parent has closed the store, and the signal policy applies only
    // to this child. A write past RLIMIT_FSIZE returns EFBIG after a short write.
    let fence = crate::store::SPAWN_FENCE.lock().unwrap();
    let mut child = Command::new("/bin/sh")
        .env_clear()
        .env(SHORT_CHILD_ROOT, root)
        .args([
            "-c",
            r#"trap '' "$1" || exit 125; shift; exec "$@""#,
            "disposable-short-append",
        ])
        .arg(Signal::XFSZ.as_raw().to_string())
        .arg(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{test}::disposable_short_append_child"),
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
                panic!("short-append child did not finish: {other:?}");
            }
        }
    }
}

#[test]
#[ignore = "private subprocess for the disposable short-append test"]
fn disposable_short_append_child() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let root = std::env::var_os(SHORT_CHILD_ROOT).expect("private fixture directory");
    let root = Path::new(&root);
    let mut cache = open_short(root, true)
        .into_retaining(
            |_| panic!("CAS-only fixture"),
            RetentionPolicy::SecondChance,
        )
        .unwrap();
    let left = short_left();
    let incoming = content(23);
    // Warm both neighbours. The only cold victim must be the middle
    // object, independent of digest order after strict reopen.
    for guard in [left.as_slice(), &GUARD] {
        assert!(
            cache
                .get(digest(guard), guard.len() as u64)
                .unwrap()
                .as_deref()
                == Some(guard)
        );
    }
    // Keep redb's ordinary eviction commit well below the limit.
    assert!(
        fs::metadata(root.join(DISPOSABLE_INDEX_FILE))
            .unwrap()
            .len()
            < SHORT_END as u64
    );
    let original = getrlimit(Resource::Fsize);
    setrlimit(
        Resource::Fsize,
        Rlimit {
            current: Some(SHORT_LIMIT as u64),
            maximum: original.maximum,
        },
    )
    .unwrap();
    let result = cache.put(digest(&incoming), &incoming);
    setrlimit(Resource::Fsize, original).unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::FileTooLarge, "{error}");
    assert!(cache.requires_reopen());
}
