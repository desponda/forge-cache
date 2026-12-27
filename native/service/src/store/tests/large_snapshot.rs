use super::{LargeSnapshot, OBJECT_LIMIT, STORE_SEGMENT_FILE, Store, cas_dir::Dir, digest};
use forge_storage::segment::Segment;
use std::{
    fs::OpenOptions,
    io::{self, Cursor, ErrorKind, Read, Seek, SeekFrom},
    os::unix::fs::FileExt,
    sync::{
        RwLock, TryLockError,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::Duration,
};

const DISK_LIMIT: u64 = 32 << 20;
const MAX_PARTS: u64 = 2048;
const WAIT: Duration = Duration::from_secs(10);

fn large_owner(dir: &Dir) -> Store {
    Store::open_large(&dir.0, DISK_LIMIT, 8, MAX_PARTS, false).unwrap()
}

struct PausedReplay<'a> {
    input: Cursor<&'a [u8]>,
    armed: &'a AtomicBool,
    gate: Option<(Sender<()>, Receiver<()>)>,
}

impl Read for PausedReplay<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        // The scan runs before the hook is armed. The replay runs with the
        // store writer guard and redb write transaction already held.
        if self.armed.load(Ordering::Acquire)
            && let Some((entered, release)) = self.gate.take()
        {
            entered.send(()).map_err(io::Error::other)?;
            release.recv_timeout(WAIT).map_err(io::Error::other)?;
        }
        self.input.read(output)
    }
}

impl Seek for PausedReplay<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        self.input.seek(from)
    }
}

#[test]
fn snapshot_reads_progress_during_staged_write_and_keeps_its_revision() {
    fn require_send_sync<T: Send + Sync>() {}
    require_send_sync::<LargeSnapshot>();

    let dir = Dir::new();
    let mut owner = large_owner(&dir);
    let resident = b"committed prefix";
    let resident_key = digest(resident);
    let resident_size = resident.len() as u64;
    owner.put(resident_key, resident).unwrap();

    let mut fresh = vec![7; OBJECT_LIMIT + 97];
    for (index, byte) in fresh[OBJECT_LIMIT..].iter_mut().enumerate() {
        *byte = index as u8;
    }
    let key = digest(&fresh);
    let size = fresh.len() as u64;
    let backend = RwLock::new(owner);
    let before = backend.read().unwrap().large_snapshot().unwrap();
    let presence = before.presence_index().unwrap();
    let armed = AtomicBool::new(false);
    let (entered, replay_entered) = mpsc::channel();
    let (release_replay, released) = mpsc::channel();
    let staged = Store::prepare_large(
        key,
        size,
        PausedReplay {
            input: Cursor::new(fresh.as_slice()),
            armed: &armed,
            gate: Some((entered, released)),
        },
    )
    .unwrap();

    armed.store(true, Ordering::Release);
    thread::scope(|threads| {
        let backend = &backend;
        let writer = threads.spawn(move || staged(&mut backend.write().unwrap()));
        replay_entered.recv_timeout(WAIT).unwrap();
        assert!(matches!(backend.try_read(), Err(TryLockError::WouldBlock)));
        assert_eq!(
            before.get_range(resident_key, resident_size, 2..8).unwrap(),
            Some(resident[2..8].to_vec())
        );
        assert!(presence.contains(resident_key, resident_size).unwrap());
        assert!(!presence.contains(key, size).unwrap());
        assert!(!before.contains(key, size).unwrap());
        assert!(
            before
                .large_read_buffered_while(key, size, 0..1, || true)
                .unwrap()
                .is_none()
        );
        release_replay.send(()).unwrap();
        writer.join().unwrap().unwrap();
    });

    assert!(!presence.contains(key, size).unwrap());
    assert!(
        before
            .large_read_while(key, size, 0..1, || true)
            .unwrap()
            .is_none()
    );
    let after = backend.read().unwrap().large_snapshot().unwrap();
    assert!(after.contains(key, size).unwrap());
    let after_presence = after.presence_index().unwrap();
    assert!(after_presence.contains(key, size).unwrap());
    assert!(!after_presence.contains(key, size + 1).unwrap());
    assert!(after_presence.contains(digest(&[]), 0).unwrap());

    let range = OBJECT_LIMIT - 3..fresh.len();
    let expected = &fresh[range.clone()];
    assert_eq!(
        after
            .large_read_buffered_while(key, size, range.clone(), || true)
            .unwrap()
            .as_deref(),
        Some(expected)
    );
    assert!(
        after
            .large_read_while(key, size, range.clone(), || false)
            .is_err_and(|error| error.kind() == ErrorKind::Interrupted)
    );

    drop(after_presence);
    drop(presence);
    drop(before);
    drop(backend);
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    assert!(Segment::open(&segment, DISK_LIMIT).is_err_and(|e| e.kind() == ErrorKind::WouldBlock));
    let mut reader = after
        .large_read_while(key, size, range, || true)
        .unwrap()
        .unwrap();
    drop(after);
    assert!(Segment::open(&segment, DISK_LIMIT).is_err_and(|e| e.kind() == ErrorKind::WouldBlock));

    let mut bytes = Vec::new();
    while let Some(chunk) = reader.next_chunk().unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, expected);
    drop(reader);
    assert!(Segment::open(&segment, DISK_LIMIT).is_ok());
}

#[test]
fn snapshot_rechecks_payload_even_when_metadata_still_reports_present() {
    let dir = Dir::new();
    let mut owner = large_owner(&dir);
    let bytes = b"unchanged range and damaged tail";
    let key = digest(bytes);
    let size = bytes.len() as u64;
    owner.put(key, bytes).unwrap();
    let snapshot = owner.large_snapshot().unwrap();
    assert_eq!(
        snapshot.get_range(key, size, 0..9).unwrap(),
        Some(bytes[..9].to_vec())
    );

    let payload = OpenOptions::new()
        .write(true)
        .open(dir.0.join(STORE_SEGMENT_FILE))
        .unwrap();
    payload.write_all_at(b"X", size - 1).unwrap();

    assert!(snapshot.contains(key, size).unwrap());
    assert!(
        snapshot
            .presence_index()
            .unwrap()
            .contains(key, size)
            .unwrap()
    );
    assert!(
        snapshot
            .get_range(key, size, 0..9)
            .is_err_and(|error| error.kind() == ErrorKind::InvalidData)
    );
}

#[test]
fn snapshot_refuses_non_large_owner_profiles() {
    let dir = Dir::new();
    let authority_dir = Dir::new();
    let mapping_dir = Dir::new();
    for store in [
        Store::open(&dir.0, 4096, 8, 16).unwrap(),
        Store::open_large_authority(&authority_dir.0, 4096, 8, 16, false).unwrap(),
        Store::open_mapping(&mapping_dir.0, 4096, 8, 16, false).unwrap(),
    ] {
        assert!(
            store
                .large_snapshot()
                .is_err_and(|error| error.kind() == ErrorKind::Unsupported)
        );
    }
}
