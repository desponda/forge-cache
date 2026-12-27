//! Ordinary write admission on a strictly reopened, pinned owner.
use super::*;
use failed_sync::{Timing, inject};
use std::{
    fs::{self, OpenOptions},
    os::unix::{fs::FileExt, process::ExitStatusExt},
    process::{Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
    thread,
    time::{Duration, Instant},
};

const BLOCK: usize = 4096;
const SHARED: usize = 256 << 10;
const END: usize = SHARED + 5 * BLOCK;
const OBJECTS_LIMIT: u64 = 12;
const PARTS_LIMIT: u64 = 24;

struct Image {
    dir: Dir,
    capacity: u64,
    pin: Key,
    shared: Vec<u8>,
    repeated: Vec<u8>,
    right: Vec<u8>,
    removed: Vec<u8>,
    initial: Vec<u8>,
}

#[derive(Clone, Copy)]
struct Counts {
    chunks: u64,
    parts: u64,
    indexed: u64,
}

const ORIGINAL: Counts = Counts {
    chunks: 2,
    parts: 4,
    indexed: (SHARED + BLOCK) as u64,
};

impl Image {
    fn new(spare: usize) -> Self {
        // Constant 7 has one canonical chunk at the CDC-v1 maximum.
        // The sub-minimum suffix of `removed` is its only exclusive chunk.
        let shared = vec![7; SHARED];
        let repeated = [&shared[..], &shared].concat();
        let victim_suffix = [8; 4 * BLOCK];
        let removed = [&shared[..], &victim_suffix].concat();
        let right = vec![9; BLOCK];
        let initial = [&shared[..], &victim_suffix, &right].concat();
        assert_eq!(initial.len(), END);
        let dir = Dir::new();
        let capacity = (END + spare) as u64;
        let mut db = Store::open(&dir.0, capacity, OBJECTS_LIMIT, PARTS_LIMIT).unwrap();
        let pin = db.ensure_member_id().unwrap();
        for data in [&shared, &removed, &repeated, &right] {
            db.put(digest(data), data).unwrap();
        }
        let victim = db.audit(Some(digest(&removed))).unwrap().victim.unwrap();
        assert_eq!(victim.parts, 2);
        assert_eq!(victim.exclusive, [digest(&victim_suffix)]);
        assert_eq!(victim.remaining_end, END as u64);
        assert_eq!(
            db.evict(digest(&removed), |_| unreachable!("CAS-only fixture"))
                .unwrap(),
            Some((0, 0))
        );
        drop(db);
        let image = Self {
            dir,
            capacity,
            pin,
            shared,
            repeated,
            right,
            removed,
            initial,
        };
        assert_eq!(fs::read(image.segment()).unwrap(), image.initial);
        image
    }

    fn segment(&self) -> std::path::PathBuf {
        self.dir.0.join("payload.v1.seg")
    }

    #[track_caller]
    fn open(&self) -> Store {
        let db =
            Store::open_existing(&self.dir.0, self.capacity, OBJECTS_LIMIT, PARTS_LIMIT).unwrap();
        assert_eq!(db.member_id().unwrap(), Some(self.pin));
        db
    }

    #[track_caller]
    fn enable(&self) -> Store {
        let mut db = self.open();
        db.enable_gap_reuse().unwrap();
        db
    }

    fn check(&self, db: &Store, additional: &[&[u8]], physical: &[u8], counts: Counts) {
        let live = [&self.shared[..], &self.repeated, &self.right]
            .into_iter()
            .chain(additional.iter().copied());
        let mut rows: Vec<_> = live
            .clone()
            .map(|data| (digest(data), data.len() as u64))
            .collect();
        rows.sort_unstable();
        let mut inventory = db.inventory().unwrap();
        let s = *inventory.summary();
        assert_eq!(s.objects, rows.len() as u64);
        assert_eq!((s.chunks, s.cas_parts), (counts.chunks, counts.parts));
        assert_eq!(s.indexed_bytes, Some(counts.indexed));
        assert_eq!((s.committed_end, s.tail_bytes), (physical.len() as u64, 0));
        assert_eq!((s.actions, s.action_bytes), (0, 0));
        assert_eq!(s.objects_quota.used, s.objects);
        assert_eq!(s.objects_quota.remaining, OBJECTS_LIMIT - s.objects);
        assert_eq!(s.parts_quota.used, counts.parts);
        assert_eq!(s.parts_quota.remaining, PARTS_LIMIT - counts.parts);
        assert_eq!(s.bytes_quota.used, physical.len() as u64);
        assert_eq!(
            s.bytes_quota.remaining,
            self.capacity - physical.len() as u64
        );
        assert!(s.segment_writable);
        let page = inventory.page(32).unwrap();
        assert!(!page.more);
        assert_eq!(
            page.entries
                .into_iter()
                .map(|entry| (entry.digest, entry.bytes))
                .collect::<Vec<_>>(),
            rows
        );
        assert_eq!(fs::read(self.segment()).unwrap(), physical);
        for data in live {
            assert_eq!(
                db.get(digest(data), data.len() as u64).unwrap().as_deref(),
                Some(data)
            );
        }
        absent(db, &self.removed);
        let shared = db.ownership(digest(&self.shared)).unwrap().unwrap();
        let repeated = db.ownership(digest(&self.repeated)).unwrap().unwrap();
        assert_eq!((shared.parts, shared.exclusive_chunks), (1, 0));
        assert_eq!((repeated.parts, repeated.exclusive_chunks), (2, 0));
        // Inspect incremental counts before performing a full integrity audit.
        let audit = db.audit(None).unwrap();
        assert_eq!(
            (audit.parts, audit.end, audit.indexed_bytes),
            (counts.parts, physical.len() as u64, counts.indexed)
        );
    }
}

fn absent(db: &Store, data: &[u8]) {
    assert!(db.get(digest(data), data.len() as u64).unwrap().is_none());
}

fn refuse(result: io::Result<()>) {
    assert_eq!(result.unwrap_err().kind(), ErrorKind::StorageFull);
}

fn apply(
    db: &mut Store,
    prepared: bool,
    items: &[(Key, &[u8])],
) -> io::Result<Vec<io::Result<()>>> {
    if !prepared {
        return db.put_batch(items);
    }
    let inputs: Vec<_> = items
        .iter()
        .map(|&(key, data)| {
            let mut input = BatchInput::new(key, data.to_vec());
            input.prevalidate();
            input
        })
        .collect();
    db.put_batch_inputs(&inputs.iter().collect::<Vec<_>>())
}

#[test]
fn mixed_one_block_append_and_gap_preserve_both_live_guards() {
    let dir = Dir::new();
    let segment = dir.0.join("payload.v1.seg");
    let [left, victim, right, append, refill] = [20, 21, 22, 23, 24].map(|id| [id; BLOCK]);
    let refused = [25; 2 * BLOCK];
    let open = || Store::open_existing(&dir.0, (4 * BLOCK) as u64, 8, 8).unwrap();
    let mut db = Store::open(&dir.0, (4 * BLOCK) as u64, 8, 8).unwrap();
    let pin = db.ensure_member_id().unwrap();
    for data in [&left, &victim, &right] {
        db.put(digest(data), data).unwrap();
    }
    assert_eq!(
        db.evict(digest(&victim), |_| unreachable!("CAS-only fixture"))
            .unwrap(),
        Some((0, 0))
    );
    drop(db);
    assert_eq!(
        fs::read(&segment).unwrap(),
        [&left[..], &victim, &right].concat()
    );

    // The only audited hole is [4096, 8192). Exactly one object fits at
    // EOF. Sending both new payloads to the gap writer would overwrite
    // the acknowledged right guard at [8192, 12288).
    let mut db = open();
    db.enable_gap_reuse().unwrap();
    let outcomes = db
        .put_batch(&[
            (digest(&append), &append),
            (digest(&refused), &refused),
            (digest(&refill), &refill),
        ])
        .unwrap();
    assert_eq!(
        outcomes
            .into_iter()
            .map(|r| r.err().map(|e| e.kind()))
            .collect::<Vec<_>>(),
        [None, Some(ErrorKind::StorageFull), None]
    );
    let physical = [&left[..], &refill, &right, &append].concat();
    let check = |db: &Store| {
        assert_eq!(db.member_id().unwrap(), Some(pin));
        assert_eq!(fs::read(&segment).unwrap(), physical);
        for data in [&left, &right, &append, &refill] {
            assert_eq!(
                db.get(digest(data), BLOCK as u64).unwrap().as_deref(),
                Some(&data[..])
            );
        }
        absent(db, &victim);
        absent(db, &refused);
        let s = db.inventory_summary().unwrap();
        assert_eq!((s.objects, s.chunks, s.cas_parts), (4, 4, 4));
        assert_eq!(
            (s.committed_end, s.indexed_bytes, s.tail_bytes),
            ((4 * BLOCK) as u64, Some((4 * BLOCK) as u64), 0)
        );
        assert_eq!(s.bytes_quota.remaining, 0);
    };
    check(&db);
    drop(db);
    let mut db = open();
    db.enable_gap_reuse().unwrap();
    check(&db);
}

#[test]
fn automatic_batch_reuse_keeps_append_order_and_counts_same_commit_references() {
    for prepared in [false, true] {
        let image = Image::new(BLOCK);
        let append = [10; BLOCK];
        let fresh = [11; BLOCK];
        let object = [&image.shared[..], &fresh].concat();
        let shares_pending = [&image.repeated[..], &fresh].concat();
        let other = [12; 2 * BLOCK];
        let too_wide = [13; 4 * BLOCK];
        let last = [14; BLOCK];
        let too_long = [15; BLOCK + 1];

        let mut disabled = image.open();
        refuse(disabled.put(digest(&too_wide), &too_wide));
        assert_eq!(fs::read(image.segment()).unwrap(), image.initial);
        drop(disabled);

        let mut db = image.enable();
        image.check(&db, &[], &image.initial, ORIGINAL);
        let key = digest(&object);
        let mut bad_duplicate = object.clone();
        bad_duplicate[0] ^= 1;
        let outcomes = apply(
            &mut db,
            prepared,
            &[
                (digest(&append), &append),
                (key, &object),
                (key, &bad_duplicate),
                (digest(&too_wide), &too_wide),
                (key, &object),
                (digest(&shares_pending), &shares_pending),
                (digest(&other), &other),
            ],
        )
        .unwrap();
        assert_eq!(
            outcomes
                .into_iter()
                .map(|r| r.err().map(|e| e.kind()))
                .collect::<Vec<_>>(),
            [
                None,
                None,
                Some(ErrorKind::InvalidInput),
                Some(ErrorKind::StorageFull),
                None,
                None,
                None,
            ]
        );

        let mut physical = image.initial.clone();
        physical[SHARED..SHARED + BLOCK].copy_from_slice(&fresh);
        physical[SHARED + BLOCK..SHARED + 3 * BLOCK].copy_from_slice(&other);
        physical.extend_from_slice(&append);
        let additional = [&append[..], &object, &shares_pending, &other];
        let grouped = || Counts {
            chunks: 5,
            parts: 11,
            indexed: (SHARED + 5 * BLOCK) as u64,
        };
        image.check(&db, &additional, &physical, grouped());
        let pending = db.ownership(key).unwrap().unwrap();
        assert_eq!(
            (
                pending.parts,
                pending.exclusive_chunks,
                pending.exclusive_bytes
            ),
            (2, 0, 0)
        );
        absent(&db, &too_wide);
        drop(db);

        let mut db = image.enable();
        image.check(&db, &additional, &physical, grouped());
        refuse(db.put(digest(&too_long), &too_long));
        absent(&db, &too_long);
        image.check(&db, &additional, &physical, grouped());

        if prepared {
            let mut last_input = BatchInput::new(digest(&last), last.to_vec());
            last_input.prevalidate();
            db.put_input(&last_input).unwrap();
        } else {
            db.put(digest(&last), &last).unwrap();
        }
        physical[SHARED + 3 * BLOCK..SHARED + 4 * BLOCK].copy_from_slice(&last);
        refuse(db.put(digest(b"x"), b"x"));
        db.put(key, &object).unwrap();
        let final_objects = [&append[..], &object, &shares_pending, &other, &last];
        let filled = || Counts {
            chunks: 6,
            parts: 12,
            indexed: (SHARED + 6 * BLOCK) as u64,
        };
        image.check(&db, &final_objects, &physical, filled());
        drop(db);
        image.check(&image.enable(), &final_objects, &physical, filled());
    }
}

fn commit_syncs() -> usize {
    let image = Image::new(0);
    let mut db = image.open();
    let backend = inject(&mut db, &image.dir.0);
    db.enable_gap_reuse().unwrap();
    let first = [41; BLOCK];
    let second = [42; BLOCK];
    let before = backend.io_counts().1;
    let results = db
        .put_batch(&[(digest(&first), &first), (digest(&second), &second)])
        .unwrap();
    assert!(results.iter().all(Result::is_ok));
    let syncs = backend.io_counts().1 - before;
    assert!(
        (1..=4).contains(&syncs),
        "unexpected index publication sync count {syncs}"
    );
    syncs as usize
}

#[test]
fn failed_automatic_gap_commit_is_fenced_and_recovers_only_complete_revisions() {
    let final_sync = commit_syncs();
    for (nth, timing) in [(1, Timing::Before), (final_sync, Timing::After)] {
        let image = Image::new(0);
        let mut db = image.open();
        let fault = inject(&mut db, &image.dir.0);
        db.enable_gap_reuse().unwrap();
        let notices = Arc::new(AtomicUsize::new(0));
        let signal = Arc::clone(&notices);
        db.on_commit_failure(move || {
            signal.fetch_add(1, SeqCst);
        });

        let a = [41; BLOCK];
        let b = [42; BLOCK];
        let rows = [(digest(&a), &a[..]), (digest(&b), &b[..])];
        fault.arm(nth, timing);
        let error = db.put_batch(&rows).unwrap_err();
        assert!(error.to_string().contains("injected redb sync"), "{error}");
        assert!(fault.fired());
        assert_eq!(notices.load(SeqCst), 1);
        assert!(db.inventory().is_err());
        assert!(db.get(digest(&image.shared), SHARED as u64).is_err());
        assert!(db.put(digest(b"blocked"), b"blocked").is_err());
        assert_eq!(notices.load(SeqCst), 1);

        let mut physical = image.initial.clone();
        physical[SHARED..SHARED + BLOCK].copy_from_slice(&a);
        physical[SHARED + BLOCK..SHARED + 2 * BLOCK].copy_from_slice(&b);
        assert_eq!(fs::read(image.segment()).unwrap(), physical);
        drop(db);

        let mut db = image.enable();
        let published = db.contains(rows[0].0, BLOCK as u64).unwrap();
        assert_eq!(db.contains(rows[1].0, BLOCK as u64).unwrap(), published);
        if matches!(timing, Timing::After) {
            assert!(
                published,
                "an error after the final sync lost the durable revision"
            );
        }

        let mut live: Vec<&[u8]> = Vec::new();
        let mut counts = ORIGINAL;
        if published {
            live.extend([&a[..], &b]);
            counts = Counts {
                chunks: 4,
                parts: 6,
                indexed: (SHARED + 3 * BLOCK) as u64,
            };
        } else {
            absent(&db, &a);
            absent(&db, &b);
        }
        image.check(&db, &live, &physical, counts);

        // Use a different digest after recovery. In the old revision it
        // overwrites the unpublished bytes. In the new revision it follows
        // both recovered chunks and must leave both readable.
        let replacement = [43; 2 * BLOCK];
        let start = SHARED + if published { 2 * BLOCK } else { 0 };
        db.put(digest(&replacement), &replacement).unwrap();
        physical[start..start + replacement.len()].copy_from_slice(&replacement);
        live.push(&replacement);
        let counts = Counts {
            chunks: 3 + 2 * u64::from(published),
            parts: 5 + 2 * u64::from(published),
            indexed: (SHARED + 3 * BLOCK) as u64 + 2 * BLOCK as u64 * u64::from(published),
        };
        image.check(&db, &live, &physical, counts);
        drop(db);
        image.check(&image.enable(), &live, &physical, counts);
    }
}

const CHILD_ROOT: &str = "FORGE_TEST_GAP_REUSE_CHILD_ROOT";
const ACK_FILE: &str = "gap-ack";
const ACK: &[u8] = b"group acknowledged
";

#[test]
fn acknowledged_gap_batch_survives_sigkill_before_clean_close() {
    let image = Image::new(0);
    let module = module_path!().split_once("::").unwrap().1;
    let fence = super::SPAWN_FENCE.lock().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .env(CHILD_ROOT, &image.dir.0)
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::gap_crash_child"),
        ])
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    drop(fence);
    let wait = Instant::now() + Duration::from_secs(15);
    let ack = image.dir.0.join(ACK_FILE);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => panic!("gap writer exited before fault: {status}"),
            Ok(None) if Instant::now() < wait => {
                if fs::read(&ack).is_ok_and(|bytes| bytes == ACK) {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            other => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("gap writer did not acknowledge within its deadline: {other:?}");
            }
        }
    }
    child.kill().unwrap();
    assert_eq!(
        child.wait().unwrap().signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );

    let first = [61; BLOCK];
    let second = [62; 2 * BLOCK];
    let tail = [63; BLOCK];
    let mut physical = image.initial.clone();
    physical[SHARED..SHARED + BLOCK].copy_from_slice(&first);
    physical[SHARED + BLOCK..SHARED + 3 * BLOCK].copy_from_slice(&second);
    let mut db = image.enable();
    image.check(
        &db,
        &[&first, &second],
        &physical,
        Counts {
            chunks: 4,
            parts: 6,
            indexed: (SHARED + 4 * BLOCK) as u64,
        },
    );
    db.put(digest(&tail), &tail).unwrap();
    physical[SHARED + 3 * BLOCK..SHARED + 4 * BLOCK].copy_from_slice(&tail);
    drop(db);
    image.check(
        &image.enable(),
        &[&first, &second, &tail],
        &physical,
        Counts {
            chunks: 5,
            parts: 7,
            indexed: (SHARED + 5 * BLOCK) as u64,
        },
    );
}

#[test]
#[ignore = "child of acknowledged_gap_batch_survives_sigkill_before_clean_close"]
fn gap_crash_child() {
    let root = std::env::var_os(CHILD_ROOT).expect("private gap crash fixture");
    let root = Path::new(&root);
    let mut db = Store::open_existing(root, END as u64, OBJECTS_LIMIT, PARTS_LIMIT).unwrap();
    db.enable_gap_reuse().unwrap();
    let a = [61; BLOCK];
    let b = [62; 2 * BLOCK];
    let outcomes = apply(
        &mut db,
        true,
        &[(digest(&a), &a), (digest(&b), &b), (digest(&a), &a)],
    )
    .unwrap();
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes.iter().all(Result::is_ok));
    let temporary = root.join("gap-ack.tmp");
    fs::write(&temporary, ACK).unwrap();
    fs::rename(temporary, root.join(ACK_FILE)).unwrap();
    thread::sleep(Duration::from_secs(30));
    panic!("gap crash fixture was left running");
}

#[test]
fn strict_enablement_reaudits_bytes_in_a_previously_reused_gap() {
    let image = Image::new(0);
    let fill = [53; BLOCK];
    let key = digest(&fill);
    let mut db = image.enable();
    db.put(key, &fill).unwrap();
    drop(db);

    let file = OpenOptions::new()
        .write(true)
        .open(image.segment())
        .unwrap();
    file.write_all_at(&[54], SHARED as u64).unwrap();
    file.sync_data().unwrap();
    drop(file);
    let damaged = fs::read(image.segment()).unwrap();
    let mut db = image.open();
    assert_eq!(
        db.enable_gap_reuse().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(fs::read(image.segment()).unwrap(), damaged);
    assert_eq!(
        db.get(digest(&image.right), BLOCK as u64)
            .unwrap()
            .as_deref(),
        Some(image.right.as_slice())
    );
}
