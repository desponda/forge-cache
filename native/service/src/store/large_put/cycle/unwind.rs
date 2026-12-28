//! A second panic during destruction would abort the harness. Run that
//! case in a bounded child and require a completion witness from its body.
use super::*;
use crate::store::cas_dir::Dir;
use std::{
    io::Cursor,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::AtomicUsize,
    thread,
};

const CHUNK: usize = 256 << 10;

struct Replay<'a> {
    bytes: Cursor<&'a [u8]>,
    scanned: bool,
}
impl Seek for Replay<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        self.bytes.seek(from)
    }
}
impl Read for Replay<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.scanned {
            panic!("replay interrupted");
        }
        let n = self.bytes.read(buf)?;
        self.scanned = n == 0;
        Ok(n)
    }
}

fn exercise(dir: &Path, fail_notice: bool) {
    let cap = (CHUNK + 4096) as u64;
    let mut owner = LargeCycle::create(dir, cap, 2, 66).unwrap();
    let id = owner.member_id();
    let side = [3; 4096];
    let old = vec![9; CHUNK];
    let next = vec![7; OBJECT_LIMIT + CHUNK];
    let key = digest(&next);
    owner.put(digest(&side), &side).unwrap();
    owner.put(digest(&old), &old).unwrap();
    owner.get(digest(&side), 4096).unwrap().unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let unwinding = Arc::new(AtomicBool::new(true));
    let observed = unwinding.clone();
    owner.on_commit_failure(move || {
        counter.fetch_add(1, Relaxed);
        observed.store(thread::panicking(), Relaxed);
        if fail_notice {
            panic!("restart callback failed");
        }
    });
    let input = Replay {
        bytes: Cursor::new(&next),
        scanned: false,
    };
    let finish = LargeCycle::prepare_large(key, next.len() as u64, input).unwrap();
    let panic = catch_unwind(AssertUnwindSafe(|| finish(&mut owner))).unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"replay interrupted"));
    assert_eq!(calls.load(Relaxed), 1);
    assert!(!unwinding.load(Relaxed));
    assert!(owner.contains(digest(&side), 4096).is_err());
    assert!(owner.get(digest(&side), 4096).is_err());
    assert!(owner.put(digest(&old), &old).is_err());
    assert!(owner.put_batch(&[(digest(&old), &old)]).is_err());
    assert_eq!(calls.load(Relaxed), 1);
    drop(owner);

    let owner = LargeCycle::open(dir, id, cap, 2, 66).unwrap();
    assert_eq!(owner.get(digest(&side), 4096).unwrap().unwrap(), side);
    assert!(!owner.contains(digest(&old), CHUNK as u64).unwrap());
    assert!(!owner.contains(key, next.len() as u64).unwrap());
    let summary = owner.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.cas_parts, summary.committed_end),
        (1, 1, 4096)
    );
}

#[test]
fn replay_unwind_signals_once_and_requires_audited_reopen() {
    exercise(&Dir::new().0, false);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn restart_panic_preserves_original_replay_unwind() {
    use crate::store::SPAWN_FENCE;
    use std::{
        io::Write,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    const CHILD: &str = "FORGE_TEST_CYCLE_UNWIND";

    let dir = Dir::new();
    if let Some(witness) = std::env::var_os(CHILD) {
        use rustix::process::{Resource, Rlimit, setrlimit};
        setrlimit(
            Resource::Core,
            Rlimit {
                current: Some(0),
                maximum: Some(0),
            },
        )
        .unwrap();
        exercise(&dir.0, true);
        fs::File::create_new(witness)
            .unwrap()
            .write_all(b"reopened")
            .unwrap();
        return;
    }
    let marker = dir.0.join("complete");
    let module = module_path!().split_once("::").unwrap().1;
    let guard = SPAWN_FENCE.lock().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .env(CHILD, &marker)
        .env("TMPDIR", &dir.0)
        .args([
            "--exact",
            &format!("{module}::restart_panic_preserves_original_replay_unwind"),
        ])
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    drop(guard);
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                assert!(status.success(), "isolated replay failed: {status}");
                break;
            }
            Ok(None) if Instant::now() < end => thread::sleep(Duration::from_millis(5)),
            other => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("isolated replay missed deadline: {other:?}");
            }
        }
    }
    assert_eq!(fs::read(marker).unwrap(), b"reopened");
}

#[test]
fn failed_notice_does_not_replace_a_retirement_io_error() {
    use crate::store::failed_sync::{Timing, inject};
    let dir = Dir::new();
    let mut owner = LargeCycle::create(&dir.0, 4096, 1, 1).unwrap();
    let first = [1; 4096];
    let second = [2; 4096];
    owner.put(digest(&first), &first).unwrap();
    let trigger = inject(&mut owner.store, &dir.0);
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    owner.on_commit_failure(move || {
        count.fetch_add(1, Relaxed);
        panic!("notification failed");
    });
    trigger.arm(1, Timing::Before);
    let error = owner.put(digest(&second), &second).unwrap_err();
    assert!(trigger.fired());
    assert!(
        error.to_string().contains("injected redb sync failure"),
        "{error}"
    );
    assert!(owner.inventory_summary().is_err());
    assert_eq!(calls.load(Relaxed), 1);
}
