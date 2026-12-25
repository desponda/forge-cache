use super::*;
use crate::{cas_dir::Dir, frontend::cluster::members};
use rustix::fs::{major, minor};
use std::{
    fs,
    future::pending,
    io::Read as _,
    os::unix::fs::{MetadataExt, symlink},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};

fn initialize(root: &Path) {
    fs::write(root.join(LAYOUT), b"base layout").unwrap();
    fs::write(root.join(MEMBERS), b"first members").unwrap();
}

fn capture(root: &Path) -> LeaseIndex {
    let _guard = members::lock(root, true).unwrap();
    LeaseIndex::capture(root).unwrap()
}

#[test]
fn leases_are_independent_and_conflict_with_exclusive_publication() {
    let dir = Dir::new();
    initialize(&dir.0);
    let index = capture(&dir.0);
    let Read::Current(first) = index.try_read().unwrap() else {
        panic!("expected the first shared guard");
    };
    let Read::Current(second) = index.try_read().unwrap() else {
        panic!("expected an independent shared guard");
    };
    drop(first);
    assert!(members::lock(&dir.0, false).is_err());
    drop(second);

    let writer = members::lock(&dir.0, false).unwrap();
    assert!(matches!(index.try_read().unwrap(), Read::Busy));
    fs::write(dir.0.join("members.pending"), b"second members").unwrap();
    fs::rename(dir.0.join("members.pending"), dir.0.join(MEMBERS)).unwrap();
    assert!(matches!(index.try_read().unwrap(), Read::Busy));
    drop(writer);

    let Read::Changed(guard) = index.try_read().unwrap() else {
        panic!("membership rename must require refresh");
    };
    assert!(members::lock(&dir.0, false).is_err());
    let refreshed = LeaseIndex::capture(&dir.0).unwrap();
    drop(guard);
    assert!(matches!(refreshed.try_read().unwrap(), Read::Current(_)));
    assert!(members::lock(&dir.0, false).is_ok());
}

#[test]
fn replaced_root_and_layout_are_errors_even_with_identical_files() {
    let dir = Dir::new();
    let root = dir.0.join("authority");
    fs::create_dir(&root).unwrap();
    initialize(&root);
    let index = capture(&root);
    let intent = try_intent(&root).unwrap();

    let previous_root = dir.0.join("previous");
    fs::rename(&root, &previous_root).unwrap();
    fs::create_dir(&root).unwrap();
    // Even with the exact inodes linked into the replacement directory,
    // the old route cannot serve under a different authority path.
    for name in [LAYOUT, MEMBERS] {
        fs::hard_link(previous_root.join(name), root.join(name)).unwrap();
    }
    assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    fs::remove_dir_all(&root).unwrap();
    fs::rename(&previous_root, &root).unwrap();
    assert!(matches!(index.try_read().unwrap(), Read::Busy));
    drop(intent);
    assert!(matches!(index.try_read().unwrap(), Read::Current(_)));

    let replacement = root.join("layout.pending");
    fs::write(&replacement, b"base layout").unwrap();
    fs::rename(replacement, root.join(LAYOUT)).unwrap();
    let writer = members::lock(&root, false).unwrap();
    assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    drop(writer);
}

#[test]
fn exclusive_intent_is_nonblocking_and_requires_a_directory() {
    let dir = Dir::new();
    initialize(&dir.0);
    let path = dir.0.join(LAYOUT);
    assert_eq!(
        try_intent(&path).unwrap_err().kind(),
        io::ErrorKind::NotADirectory
    );
    let admission = File::open(&dir.0).unwrap();
    admission.try_lock_shared().unwrap();
    assert_eq!(
        try_intent(&dir.0).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(admission);
    assert!(try_intent(&dir.0).is_ok());
}

#[test]
fn invalid_member_paths_and_in_place_writes_fail_closed() {
    let dir = Dir::new();
    initialize(&dir.0);
    let index = capture(&dir.0);
    let path = dir.0.join(MEMBERS);
    fs::write(&path, b"truncated").unwrap();
    assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    fs::remove_file(&path).unwrap();
    assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::NotFound));
    symlink(LAYOUT, path).unwrap();
    assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    assert!(LeaseIndex::capture(&dir.0).is_err());
}

const HANDLERS: usize = 24;
const DEADLINE: Duration = Duration::from_secs(5);

fn current(index: &LeaseIndex) -> File {
    let Read::Current(guard) = index.try_read().unwrap() else {
        panic!("expected a current shared lease");
    };
    guard
}

async fn wait_for_kernel_queue(path: &Path) {
    let metadata = fs::metadata(path).unwrap();
    let key = format!(
        "{:02x}:{:02x}:{}",
        major(metadata.dev()),
        minor(metadata.dev()),
        metadata.ino(),
    );
    // Observe a blocked flock, rather than just a task about to call lock().
    // Match the unique fixture device and inode among the system lock rows.
    const MAX_PROC_BYTES: u64 = 1 << 20;
    let mut rows = String::new();
    loop {
        rows.clear();
        File::open("/proc/locks")
            .expect("the flock test requires mounted procfs")
            .take(MAX_PROC_BYTES)
            .read_to_string(&mut rows)
            .unwrap();
        assert!((rows.len() as u64) < MAX_PROC_BYTES);
        if rows.lines().any(|row| {
            let mut fields = row.split_ascii_whitespace().skip(1);
            fields
                .by_ref()
                .take(4)
                .eq(["->", "FLOCK", "ADVISORY", "WRITE"])
                && fields.nth(1) == Some(key.as_str())
        }) {
            return;
        }
        sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn intent_drains_held_leases_while_new_readers_arrive() {
    let dir = Dir::new();
    initialize(&dir.0);
    let mut index = Arc::new(capture(&dir.0));

    for next in [b"second members", b"third members!"] {
        let (ready, mut arrivals) = mpsc::channel(HANDLERS);
        let mut handlers = JoinSet::new();
        for _ in 0..HANDLERS {
            let index = Arc::clone(&index);
            let ready = ready.clone();
            handlers.spawn(async move {
                let guard = current(&index);
                ready.send(()).await.unwrap();
                pending::<()>().await;
                drop(guard);
            });
        }
        drop(ready);
        timeout(DEADLINE, async {
            for _ in 0..HANDLERS {
                arrivals.recv().await.expect("handler lease acquired");
            }
        })
        .await
        .expect("handler admission deadline");

        // Existing placement leases leave the directory available. Once
        // intent is held, fresh requests cannot add to the placement queue.
        let intent = try_intent(&dir.0).unwrap();
        assert_eq!(
            try_intent(&dir.0).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let path = dir.0.join(LAYOUT);
        let writer = File::open(&path).unwrap();
        assert!(matches!(writer.try_lock(), Err(TryLockError::WouldBlock)));
        let writer = tokio::task::spawn_blocking(move || {
            writer.lock().unwrap();
            writer
        });
        timeout(DEADLINE, wait_for_kernel_queue(&path))
            .await
            .expect("exclusive writer reached the kernel queue");

        for _ in 0..HANDLERS {
            assert!(matches!(index.try_read().unwrap(), Read::Busy));
            assert!(
                !writer.is_finished(),
                "held placement leases still exclude the writer"
            );
        }
        handlers.abort_all();
        let (exclusive, ()) = timeout(DEADLINE, async {
            tokio::join!(writer, async {
                while let Some(result) = handlers.join_next().await {
                    assert!(result.unwrap_err().is_cancelled());
                    assert!(matches!(index.try_read().unwrap(), Read::Busy));
                }
            })
        })
        .await
        .expect("exclusive writer progressed after cancelled handlers drained");
        let exclusive = exclusive.unwrap();
        assert!(matches!(index.try_read().unwrap(), Read::Busy));

        let root = dir.0.clone();
        let publish = tokio::task::spawn_blocking(move || {
            let pending = root.join("members.pending");
            fs::write(&pending, next).unwrap();
            fs::rename(pending, root.join(MEMBERS)).unwrap();
            exclusive
        });
        let (exclusive, ()) = timeout(DEADLINE, async {
            tokio::join!(publish, async {
                for _ in 0..HANDLERS {
                    assert!(matches!(index.try_read().unwrap(), Read::Busy));
                    tokio::task::yield_now().await;
                }
            })
        })
        .await
        .expect("membership publication deadline");
        let exclusive = exclusive.unwrap();
        assert!(matches!(index.try_read().unwrap(), Read::Busy));
        drop(exclusive);
        assert!(matches!(index.try_read().unwrap(), Read::Busy));
        drop(intent);

        let Read::Changed(guard) = index.try_read().unwrap() else {
            panic!("the retired index must observe the membership rename");
        };
        assert_eq!(fs::read(dir.0.join(MEMBERS)).unwrap(), next);
        let refreshed = Arc::new(LeaseIndex::capture(&dir.0).unwrap());
        drop(guard);
        drop(current(&refreshed));
        assert!(members::lock(&dir.0, false).is_ok());
        index = refreshed;
    }
}
