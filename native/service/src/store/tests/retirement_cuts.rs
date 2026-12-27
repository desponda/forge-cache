//! Reconstruct the on-disk cut between retirement commit and tail truncation.
#![cfg(target_os = "linux")]

use crate::store::{
    Key, LARGE_INDEX_FILE, LargeRetirement, STORE_SEGMENT_FILE, Store, cas_dir::Dir, digest,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    os::unix::fs::FileExt,
    path::PathBuf,
};

const BLOCK: usize = 4096;
const END: usize = 3 * BLOCK;
const CAPACITY: u64 = (4 * BLOCK) as u64;
const OBJECTS: u64 = 8;
const PARTS: u64 = 16;
const LEFT: [u8; BLOCK] = [3; BLOCK];
const GAP: [u8; BLOCK] = [5; BLOCK];
const RIGHT: [u8; BLOCK] = [7; BLOCK];
const TAIL: [u8; BLOCK] = [11; BLOCK];

struct Cut {
    dir: Dir,
    files: [File; 2],
    member: Key,
    interrupted: Vec<u8>,
}

fn item(bytes: &[u8]) -> (Key, u64) {
    (digest(bytes), bytes.len() as u64)
}

impl Cut {
    fn new() -> Self {
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, CAPACITY, OBJECTS, PARTS, false).unwrap();
        let member = store.ensure_member_id().unwrap();
        for bytes in [&LEFT, &GAP, &RIGHT, &TAIL] {
            store.put(digest(bytes), bytes).unwrap();
        }
        assert_eq!(store.inventory_summary().unwrap().committed_end, CAPACITY);
        drop(store);

        // Pin the original inodes, before the retirement that changes the format.
        let files = [STORE_SEGMENT_FILE, LARGE_INDEX_FILE]
            .map(|name| File::open(dir.0.join(name)).unwrap());
        let mut retired = [item(&GAP), item(&TAIL)];
        retired.sort_unstable();
        let plan =
            LargeRetirement::inspect(&dir.0, member, CAPACITY, OBJECTS, PARTS, &retired).unwrap();
        assert_eq!(plan.apply().unwrap(), (2, BLOCK as u64));

        let interrupted = [
            LEFT.as_slice(),
            GAP.as_slice(),
            RIGHT.as_slice(),
            TAIL.as_slice(),
        ]
        .concat();
        let cut = Self {
            dir,
            files,
            member,
            interrupted,
        };
        assert_eq!(fs::read(cut.segment()).unwrap(), cut.interrupted[..END]);

        // Restore only the bytes dropped by the truncate. The index remains
        // at the committed retirement, with one interior hole and a stale tail.
        cut.overwrite(END, &TAIL);
        assert_eq!(fs::read(cut.segment()).unwrap(), cut.interrupted);
        cut
    }

    fn segment(&self) -> PathBuf {
        self.dir.0.join(STORE_SEGMENT_FILE)
    }

    fn overwrite(&self, offset: usize, bytes: &[u8]) {
        OpenOptions::new()
            .write(true)
            .open(self.segment())
            .unwrap()
            .write_all_at(bytes, offset as u64)
            .unwrap();
    }

    fn reopen(&self) -> io::Result<Store> {
        Store::open_large_pinned(
            &self.dir.0,
            CAPACITY,
            OBJECTS,
            PARTS,
            [self.files[0].try_clone()?, self.files[1].try_clone()?],
            self.member,
        )
    }

    fn assert_recovered(&self) {
        let store = self.reopen().unwrap();
        let summary = store.inventory_summary().unwrap();
        assert_eq!(
            (summary.objects, summary.chunks, summary.cas_parts),
            (2, 2, 2)
        );
        assert_eq!(summary.committed_end, END as u64);
        assert_eq!(summary.tail_bytes, 0);
        assert_eq!(store.member_id().unwrap(), Some(self.member));
        for bytes in [&LEFT, &RIGHT] {
            let (key, size) = item(bytes);
            assert_eq!(
                store.get(key, size).unwrap().as_deref(),
                Some(bytes.as_slice())
            );
        }
        for bytes in [&GAP, &TAIL] {
            let (key, size) = item(bytes);
            assert_eq!(store.get(key, size).unwrap(), None);
        }
        assert_eq!(fs::read(self.segment()).unwrap(), self.interrupted[..END]);
    }
}

#[test]
fn pinned_sparse_reopen_trims_only_the_unpublished_retirement_tail() {
    let cut = Cut::new();
    cut.assert_recovered();
    cut.assert_recovered();
}

#[test]
fn corrupt_live_extent_after_the_hole_preserves_unpublished_tail() {
    let cut = Cut::new();
    let offset = 2 * BLOCK + 23;
    let mut damaged = cut.interrupted.clone();
    damaged[offset] ^= 1;
    cut.overwrite(offset, &damaged[offset..offset + 1]);

    let error = cut
        .reopen()
        .err()
        .expect("damaged committed bytes must fence recovery");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(fs::read(cut.segment()).unwrap(), damaged);

    // Restoring the one bad byte makes the same pinned volume recoverable.
    cut.overwrite(offset, &cut.interrupted[offset..offset + 1]);
    cut.assert_recovered();
}
