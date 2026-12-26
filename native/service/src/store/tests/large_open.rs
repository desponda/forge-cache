use super::*;
use crate::store::cas_dir::Dir;
use std::{fs, io::Cursor, os::unix::fs::symlink, sync::Barrier};

const SEGMENT: &str = STORE_SEGMENT_FILE;
const STANDARD_INDEX: &str = STANDARD_INDEX_FILE;
const LARGE_INDEX: &str = LARGE_INDEX_FILE;

fn open(path: &Path, large: bool, existing: bool) -> io::Result<Store> {
    match (large, existing) {
        (true, _) => Store::open_large(path, 1 << 20, 8, 16, existing),
        (false, true) => Store::open_existing(path, 1 << 20, 8, 16),
        (false, false) => Store::open(path, 1 << 20, 8, 16),
    }
}

#[test]
fn opens_only_the_requested_format_and_preserves_the_pair() {
    for large in [false, true] {
        let dir = Dir::new();
        assert!(open(&dir.0, large, true).is_err());
        assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
        let mut store = open(&dir.0, large, false).unwrap();
        let expected_limit = if large {
            LARGE_OBJECT_LIMIT
        } else {
            OBJECT_LIMIT
        };
        assert_eq!(store.object_limit(), expected_limit);
        let key = digest(b"kept");
        store.put(key, b"kept").unwrap();
        if !large {
            assert_eq!(
                store
                    .put_large([0; 32], OBJECT_LIMIT as u64 + 1, Cursor::new([]))
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unsupported
            );
        }
        drop(store);

        let (index, other) = if large {
            (LARGE_INDEX, STANDARD_INDEX)
        } else {
            (STANDARD_INDEX, LARGE_INDEX)
        };
        for existing in [false, true] {
            assert!(open(&dir.0, !large, existing).is_err());
        }
        assert!(!dir.0.join(other).exists());

        let mismatched = dir.0.join(other);
        fs::write(&mismatched, b"foreign index").unwrap();
        for (requested, existing) in [(true, true), (true, false), (false, true), (false, false)] {
            assert!(open(&dir.0, requested, existing).is_err());
        }
        assert_eq!(fs::read(&mismatched).unwrap(), b"foreign index");
        fs::remove_file(mismatched).unwrap();
        assert!(dir.0.join(index).is_file());
        let reopened = open(&dir.0, large, true).unwrap();
        assert_eq!(reopened.object_limit(), expected_limit);
        assert_eq!(reopened.get(key, 4).unwrap().as_deref(), Some(&b"kept"[..]));
    }
}

#[test]
fn rejects_partial_or_nonregular_pairs_without_creation() {
    for file in [SEGMENT, STANDARD_INDEX, LARGE_INDEX] {
        let dir = Dir::new();
        let path = dir.0.join(file);
        for kind in ["regular", "directory", "dangling", "linked"] {
            let target = dir.0.join("target");
            match kind {
                "regular" => fs::write(&path, b"partial").unwrap(),
                "directory" => fs::create_dir(&path).unwrap(),
                "dangling" => symlink(&target, &path).unwrap(),
                "linked" => {
                    fs::write(&target, b"untouched").unwrap();
                    symlink(&target, &path).unwrap();
                }
                _ => unreachable!(),
            }
            for (large, existing) in [(true, true), (true, false), (false, true), (false, false)] {
                assert!(open(&dir.0, large, existing).is_err(), "{file} {kind}");
            }
            assert_eq!(
                fs::read_dir(&dir.0).unwrap().count(),
                if kind == "linked" { 2 } else { 1 }
            );
            match kind {
                "directory" => fs::remove_dir(&path).unwrap(),
                "regular" => {
                    assert_eq!(fs::read(&path).unwrap(), b"partial");
                    fs::remove_file(&path).unwrap();
                }
                _ => {
                    assert_eq!(fs::read_link(&path).unwrap(), target);
                    if kind == "linked" {
                        assert_eq!(fs::read(&target).unwrap(), b"untouched");
                    }
                    fs::remove_file(&path).unwrap();
                }
            }
        }
    }
}

#[test]
fn rejects_linked_members_of_complete_pairs() {
    for (large, index) in [(false, STANDARD_INDEX), (true, LARGE_INDEX)] {
        let dir = Dir::new();
        drop(open(&dir.0, large, false).unwrap());
        for file in [SEGMENT, index] {
            let path = dir.0.join(file);
            let target = dir.0.join("detached");
            fs::rename(&path, &target).unwrap();
            symlink(&target, &path).unwrap();
            assert!(open(&dir.0, large, false).is_err(), "{file}");
            assert!(open(&dir.0, large, true).is_err(), "{file}");
            assert_eq!(fs::read_link(&path).unwrap(), target);
            fs::remove_file(&path).unwrap();
            fs::rename(target, path).unwrap();
        }
        assert!(open(&dir.0, large, true).is_ok());
    }
}

#[test]
fn rejects_an_index_left_before_schema_commit() {
    let dir = Dir::new();
    drop(Segment::create(&dir.0.join(SEGMENT), 1 << 20).unwrap());
    let path = dir.0.join(LARGE_INDEX);
    drop(
        Database::builder()
            .create_file(File::create_new(&path).unwrap())
            .unwrap(),
    );
    for existing in [false, true] {
        assert!(open(&dir.0, true, existing).is_err());
        assert!(open(&dir.0, false, existing).is_err());
    }
    let db = Database::builder().open(&path).unwrap();
    assert!(db.begin_read().unwrap().open_table(USAGE).is_err());
    assert!(!dir.0.join(STANDARD_INDEX).exists());
}

#[test]
fn concurrent_initializers_cannot_create_opposite_indexes() {
    let dir = Dir::new();
    let ready = Barrier::new(2);
    let (standard, large) = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            ready.wait();
            open(&dir.0, false, false).is_ok()
        });
        ready.wait();
        let large = open(&dir.0, true, false).is_ok();
        (first.join().unwrap(), large)
    });
    assert_ne!(standard, large);
    assert!(open(&dir.0, large, true).is_ok());
    assert!(open(&dir.0, !large, false).is_err());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 2);
}

fn unsupported<T>(result: io::Result<T>) {
    assert!(result.is_err_and(|e| e.kind() == ErrorKind::Unsupported));
}

#[test]
fn fences_maintenance_and_retention_on_a_small_only_large_store() {
    let dir = Dir::new();
    let mut store = open(&dir.0, true, false).unwrap();
    let key = digest(b"kept");
    store.put(key, b"kept").unwrap();
    store.payload.append(b"tail").unwrap();
    let decode = |_: &[u8]| Ok(Vec::<(Key, u64)>::new());
    unsupported(store.enable_ownership());
    unsupported(store.enable_ownership_with_actions(decode));
    unsupported(store.audit(None));
    unsupported(store.preview_eviction(key, decode));
    unsupported(store.evict(key, decode));
    unsupported(store.trim());
    unsupported(store.evict_tail(key, 1));
    unsupported(store.remove_dedicated_cas(key));
    unsupported(store.put_reusing_gap(digest(b"x"), b"x"));
    unsupported(store.compact());
    // None of the rejected maintenance paths may consume the suffix.
    assert_eq!(fs::read(dir.0.join(SEGMENT)).unwrap(), b"kepttail");
    // Exclusive reopen verifies the committed object before trimming the
    // suffix. Retention must still reject this clean large-format store.
    let reopened = open(&dir.0, true, true).unwrap();
    assert_eq!(fs::read(dir.0.join(SEGMENT)).unwrap(), b"kept");
    unsupported(reopened.into_retaining(decode, RetentionPolicy::Fifo));
    assert_eq!(fs::read(dir.0.join(SEGMENT)).unwrap(), b"kept");
    let reopened = open(&dir.0, true, true).unwrap();
    assert_eq!(reopened.get(key, 4).unwrap().as_deref(), Some(&b"kept"[..]));
}

#[cfg(target_os = "linux")]
mod pinned {
    use super::*;

    fn pins(dir: &Path) -> [File; 2] {
        [SEGMENT, LARGE_INDEX].map(|file| File::open(dir.join(file)).unwrap())
    }

    fn reopen(dir: &Path, files: &[File; 2], member: Key) -> io::Result<Store> {
        Store::open_large_pinned(
            dir,
            1 << 20,
            8,
            16,
            [files[0].try_clone()?, files[1].try_clone()?],
            member,
        )
    }

    #[test]
    fn authenticates_member_before_recovering_an_unpublished_tail() {
        let dir = Dir::new();
        let mut store = open(&dir.0, true, false).unwrap();
        let key = digest(b"kept");
        store.put(key, b"kept").unwrap();
        store.payload.append(b"tail").unwrap();
        drop(store);
        let files = pins(&dir.0);
        // An otherwise valid but unenrolled index cannot acquire this pin.
        assert!(reopen(&dir.0, &files, [1; 32]).is_err());
        assert_eq!(fs::read(dir.0.join(SEGMENT)).unwrap(), b"kepttail");

        let mut store = open(&dir.0, true, true).unwrap();
        let member = store.ensure_member_id().unwrap();
        store.payload.append(b"tail").unwrap();
        drop(store);
        let mut foreign_member = member;
        foreign_member[0] ^= 1;
        let error = reopen(&dir.0, &files, foreign_member)
            .err()
            .expect("wrong member must refuse before payload recovery");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(fs::read(dir.0.join(SEGMENT)).unwrap(), b"kepttail");

        let store = reopen(&dir.0, &files, member).unwrap();
        assert_eq!(fs::read(dir.0.join(SEGMENT)).unwrap(), b"kept");
        assert_eq!(store.member_id().unwrap(), Some(member));
        assert_eq!(store.object_limit(), LARGE_OBJECT_LIMIT);
        assert_eq!(store.get(key, 4).unwrap().as_deref(), Some(&b"kept"[..]));
    }

    #[test]
    fn rejects_live_locks_missing_files_and_byte_identical_substitutions() {
        let dir = Dir::new();
        let mut store = open(&dir.0, true, false).unwrap();
        let member = store.ensure_member_id().unwrap();
        let files = pins(&dir.0);
        let error = reopen(&dir.0, &files, member).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        drop(store);
        let index = Database::builder().open(dir.0.join(LARGE_INDEX)).unwrap();
        let error = reopen(&dir.0, &files, member).err().unwrap();
        assert!(matches!(
            error
                .get_ref()
                .and_then(|source| source.downcast_ref::<redb::DatabaseError>()),
            Some(redb::DatabaseError::DatabaseAlreadyOpen)
        ));
        drop(index);

        for (name, reason) in [
            (SEGMENT, "payload file identity changed"),
            (LARGE_INDEX, "index file identity changed"),
        ] {
            let path = dir.0.join(name);
            let parked = dir.0.join("original");
            fs::rename(&path, &parked).unwrap();
            assert!(reopen(&dir.0, &files, member).is_err());
            assert!(!path.exists());
            fs::copy(&parked, &path).unwrap();
            let error = reopen(&dir.0, &files, member).err().unwrap();
            assert_eq!(error.to_string(), reason);
            fs::rename(&parked, &path).unwrap();
            assert!(reopen(&dir.0, &files, member).is_ok());
        }
        let empty = Dir::new();
        assert!(reopen(&empty.0, &files, member).is_err());
        assert!(fs::read_dir(&empty.0).unwrap().next().is_none());

        let standard = Dir::new();
        let mut store = open(&standard.0, false, false).unwrap();
        let member = store.ensure_member_id().unwrap();
        drop(store);
        let standard_files =
            [SEGMENT, STANDARD_INDEX].map(|file| File::open(standard.0.join(file)).unwrap());
        assert!(reopen(&standard.0, &standard_files, member).is_err());
        assert!(!standard.0.join(LARGE_INDEX).exists());
    }
}
