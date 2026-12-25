//! Faults and independent accounting for ordinary CAS aliases of CDC chunks.
#![cfg(target_os = "linux")]

use super::*;
use failed_sync::{Timing, inject};
use std::{
    fs::{self, OpenOptions},
    os::unix::fs::FileExt as _,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

const CHUNK: usize = 256 << 10;
const ACTION_KEY: Key = [0x91; 32];
const ACTION_SIZE: u64 = 7;
const ACTION: &[u8] = b"prior acknowledged action";

struct Case {
    aliases: [Vec<u8>; 3],
    parent: Vec<u8>,
    mapping: Vec<(Key, u64)>,
}

impl Case {
    fn new(repeats: usize) -> Self {
        // Each full constant run has a known 256 KiB boundary. Keep the
        // expected cuts fixed independently of Store's returned mapping.
        let aliases = [vec![7; CHUNK], vec![8; CHUNK], b"short CDC tail".to_vec()];
        let items = std::iter::repeat_n(&aliases[0], repeats).chain(&aliases[1..]);
        let parent: Vec<_> = items.clone().flatten().copied().collect();
        let mapping = items
            .map(|bytes| (digest(bytes), bytes.len() as u64))
            .collect();
        Self {
            aliases,
            parent,
            mapping,
        }
    }

    fn physical(&self) -> Vec<u8> {
        self.aliases.concat()
    }

    fn byte_limit(&self) -> u64 {
        self.aliases
            .iter()
            .map(|chunk| chunk.len() as u64)
            .sum::<u64>()
            + ACTION.len() as u64
    }

    fn part_limit(&self) -> u64 {
        self.mapping.len() as u64 + 4 // Three alias references and one action.
    }

    fn seed(&self, dir: &Dir, objects: u64, parts: u64) -> (Store, Key) {
        let mut store =
            Store::open_mapping(&dir.0, self.byte_limit(), objects, parts, false).unwrap();
        let member = store.ensure_member_id().unwrap();
        store.put(digest(&self.parent), &self.parent).unwrap();
        store.put_action(ACTION_KEY, ACTION_SIZE, ACTION).unwrap();
        assert_eq!(
            fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            self.physical()
        );
        (store, member)
    }

    fn map(&self, store: &mut Store) -> io::Result<Option<Vec<(Key, u64)>>> {
        store.chunk_mapping(digest(&self.parent), self.parent.len() as u64)
    }

    fn assert_revision(&self, store: &Store, member: Key, aliases: [bool; 3]) {
        assert_eq!(store.member_id().unwrap(), Some(member));
        assert_eq!(
            store
                .get(digest(&self.parent), self.parent.len() as u64)
                .unwrap()
                .as_deref(),
            Some(self.parent.as_slice())
        );
        assert_eq!(
            store
                .get_action(ACTION_KEY, ACTION_SIZE)
                .unwrap()
                .as_deref(),
            Some(ACTION)
        );
        for (bytes, present) in self.aliases.iter().zip(aliases) {
            assert_eq!(
                store
                    .get(digest(bytes), bytes.len() as u64)
                    .unwrap()
                    .as_deref(),
                present.then_some(bytes.as_slice())
            );
        }
        let count = aliases.into_iter().filter(|present| *present).count() as u64;
        let inventory = store.inventory_summary().unwrap();
        assert_eq!(inventory.objects, 1 + count);
        assert_eq!(inventory.cas_parts, self.mapping.len() as u64 + count);
        assert_eq!(inventory.chunks, 3);
        assert_eq!(
            inventory.committed_end,
            self.byte_limit() - ACTION.len() as u64
        );
        assert_eq!(inventory.tail_bytes, 0);
        assert_eq!(
            (inventory.actions, inventory.action_bytes),
            (1, ACTION.len() as u64)
        );
        for (quota, used) in [
            (inventory.bytes_quota, self.byte_limit()),
            (inventory.objects_quota, 2 + count),
            (inventory.parts_quota, self.mapping.len() as u64 + count + 1),
        ] {
            assert_eq!((quota.used, quota.remaining), (used, quota.limit - used));
        }
        let audited = store.audit(None).unwrap();
        assert_eq!(audited.parts, inventory.cas_parts);
        assert_eq!(audited.end, inventory.committed_end);
    }
}

#[test]
fn chunk_mapping_sync_uncertainty_recovers_whole_alias_set_or_none() {
    let case = Case::new(2);
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let (mut store, member) = case.seed(&dir, 5, case.part_limit());
        case.assert_revision(&store, member, [false; 3]);
        let trace = inject(&mut store, &dir.0);
        let prior_syncs = trace.io_counts().1;
        let notices = Arc::new(AtomicUsize::new(0));
        let called = Arc::clone(&notices);
        store.on_commit_failure(move || {
            called.fetch_add(1, SeqCst);
        });
        trace.arm(1, timing);

        let error = case
            .map(&mut store)
            .expect_err("uncertain commit cannot return a mapping");
        assert!(
            error.to_string().contains("injected redb sync failure"),
            "{error}"
        );
        assert!(trace.fired());
        assert_eq!(trace.io_counts().1, prior_syncs + 1);
        assert_eq!(notices.load(SeqCst), 1);
        assert!(store.uncertain);
        assert!(case.map(&mut store).is_err());
        assert!(store.inventory_summary().is_err());
        assert_eq!(trace.io_counts().1, prior_syncs + 1);
        drop(store);

        let reopened =
            Store::open_mapping(&dir.0, case.byte_limit(), 5, case.part_limit(), true).unwrap();
        let aliases = case.aliases.each_ref().map(|bytes| {
            reopened
                .contains(digest(bytes), bytes.len() as u64)
                .unwrap()
        });
        assert!(
            aliases == [false; 3] || aliases == [true; 3],
            "partial alias set: {aliases:?}"
        );
        if matches!(timing, Timing::After) {
            assert_eq!(aliases, [true; 3], "the synced alias set must be durable");
        }
        case.assert_revision(&reopened, member, aliases);
        assert_eq!(
            fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            case.physical()
        );
    }
}

#[test]
fn chunk_mapping_quota_decline_does_not_publish_a_fitting_prefix() {
    let case = Case::new(2);
    // The prior action occupies one object and one part. Without accounting
    // for it, both of these one-short admissions would incorrectly fit.
    for (objects, parts) in [(4, case.part_limit()), (5, case.part_limit() - 1)] {
        let dir = Dir::new();
        let (mut store, member) = case.seed(&dir, objects, parts);
        let trace = inject(&mut store, &dir.0);
        let before = trace.io_counts();
        assert_eq!(
            case.map(&mut store).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(trace.io_counts(), before);
        case.assert_revision(&store, member, [false; 3]);
        drop(store);
        let reopened =
            Store::open_mapping(&dir.0, case.byte_limit(), objects, parts, true).unwrap();
        case.assert_revision(&reopened, member, [false; 3]);
        assert_eq!(
            fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            case.physical()
        );
    }
}

#[test]
fn chunk_mapping_refuses_damage_and_never_publishes_healthy_siblings() {
    let case = Case::new(2);
    for damaged_parent in [true, false] {
        let dir = Dir::new();
        let (mut store, member) = case.seed(&dir, 5, case.part_limit());
        let first = &case.aliases[0];
        let other = &case.aliases[1];
        store.put(digest(first), first).unwrap(); // An existing ordinary object.
        case.assert_revision(&store, member, [true, false, false]);
        let path = dir.0.join("payload.v1.seg");
        if damaged_parent {
            // Damage the second extent after the original reads warmed proofs.
            OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .write_all_at(&[0xd7], CHUNK as u64 + 5)
                .unwrap();
            assert_eq!(
                store
                    .get(digest(first), first.len() as u64)
                    .unwrap()
                    .as_deref(),
                Some(first.as_slice())
            );
        } else {
            // A present metadata row of the right length now reconstructs
            // another object's bytes. The parent still has valid extents.
            let mut tx = store.db.begin_write().unwrap();
            tx.set_durability(Durability::Immediate);
            tx.open_table(OBJECTS)
                .unwrap()
                .insert(&digest(first), (CHUNK as u32, digest(other).as_slice()))
                .unwrap();
            tx.commit().unwrap();
            assert!(store.contains(digest(first), first.len() as u64).unwrap());
            assert_eq!(
                store
                    .get(digest(first), first.len() as u64)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData
            );
            assert!(
                store
                    .verify(digest(&case.parent), case.parent.len() as u64)
                    .unwrap()
            );
        }
        let expected_segment = fs::read(&path).unwrap();
        let before = store.inventory_summary().unwrap();
        let trace = inject(&mut store, &dir.0);
        let io = trace.io_counts();
        assert_eq!(
            case.map(&mut store).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(trace.io_counts(), io);
        assert_eq!(store.inventory_summary().unwrap(), before);
        assert_eq!(fs::read(path).unwrap(), expected_segment);
        for bytes in &case.aliases[1..] {
            assert!(!store.contains(digest(bytes), bytes.len() as u64).unwrap());
        }
        assert!(!store.uncertain);
    }
}

fn thread_read_chars() -> u64 {
    fs::read_to_string("/proc/thread-self/io")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("rchar:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[test]
fn chunk_mapping_repeated_chunks_keep_order_and_reuse_one_alias_per_digest() {
    let case = Case::new(32);
    let dir = Dir::new();
    let (mut store, member) = case.seed(&dir, 5, case.part_limit());
    let trace = inject(&mut store, &dir.0);
    let syncs = trace.io_counts().1;
    assert_eq!(case.map(&mut store).unwrap().as_ref(), Some(&case.mapping));
    assert_eq!(trace.io_counts().1, syncs + 1);
    case.assert_revision(&store, member, [true; 3]);

    let io = trace.io_counts();
    let reads = thread_read_chars();
    assert_eq!(case.map(&mut store).unwrap().as_ref(), Some(&case.mapping));
    let delta = thread_read_chars().checked_sub(reads).unwrap();
    // Require at least the distinct extents to have been read. The upper
    // bound permits parent verification plus an alias pass, with 1 MiB
    // slack for redb and the procfs sample, while rejecting quadratic replay.
    assert!(
        (case.byte_limit() - ACTION.len() as u64..=2 * case.parent.len() as u64 + (1 << 20))
            .contains(&delta),
        "unexpected read syscall bytes on repeated lookup: {delta}"
    );
    assert_eq!(trace.io_counts(), io);
    assert_eq!(
        fs::read(dir.0.join("payload.v1.seg")).unwrap(),
        case.physical()
    );
}
