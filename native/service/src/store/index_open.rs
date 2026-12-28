//! Prepare an optional descriptor route before the one strict redb open.
use redb::{Builder, Database, DatabaseError};
use rustix::fs::{Mode, OFlags, PROC_SUPER_MAGIC, open, statfs};
use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

pub(super) struct IndexPin {
    route: PathBuf,
    file: File,
}

impl IndexPin {
    pub(super) fn prepare(index: &Path, selected: &Metadata) -> io::Result<Option<Self>> {
        Self::prepare_at(index, selected, Path::new("/proc/self/fd"))
    }

    fn prepare_at(index: &Path, selected: &Metadata, proc_fd: &Path) -> io::Result<Option<Self>> {
        let pin = open(
            index,
            OFlags::PATH | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map(File::from);
        let result = if let Ok(file) = pin
            && let Ok(opened) = file.metadata()
        {
            check_identity(selected, &opened)?;
            Self::proc_route(proc_fd, file, selected)?
        } else {
            None
        };
        // Even when observation cannot be proved, refuse a visible change
        // to the pair selected by the ordinary store checks.
        if result.is_none()
            && let Ok(named) = index.symlink_metadata()
        {
            check_identity(selected, &named)?;
        }
        Ok(result)
    }

    fn proc_route(proc_fd: &Path, file: File, selected: &Metadata) -> io::Result<Option<Self>> {
        if !statfs(proc_fd).is_ok_and(|stat| stat.f_type == PROC_SUPER_MAGIC) {
            return Ok(None);
        }
        let route = proc_fd.join(file.as_raw_fd().to_string());
        let Ok(target) = route.metadata() else {
            return Ok(None);
        };
        check_identity(selected, &target)?;

        // Check access with the same mode redb will use, without taking a
        // writer lock or invoking redb recovery. An inaccessible optional
        // route can still fall back before the real open.
        let Ok(access) = OpenOptions::new().read(true).write(true).open(&route) else {
            return Ok(None);
        };
        let Ok(target) = access.metadata() else {
            return Ok(None);
        };
        check_identity(selected, &target)?;
        Ok(Some(Self { route, file }))
    }

    pub(super) fn open(
        builder: &Builder,
        index: &Path,
        pin: Option<Self>,
    ) -> Result<(Database, Option<File>), DatabaseError> {
        let path = pin.as_ref().map_or(index, |pin| pin.route.as_path());
        // An error can follow locking or recovery. Never try another path.
        let db = builder.open(path)?;
        Ok((db, pin.map(|pin| pin.file)))
    }
}

fn check_identity(selected: &Metadata, found: &Metadata) -> io::Result<()> {
    if found.is_file() && (selected.dev(), selected.ino()) == (found.dev(), found.ino()) {
        Ok(())
    } else {
        Err(io::Error::other(
            "index file identity changed before strict open",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{SPAWN_FENCE, cas_dir::Dir};
    use redb::TableDefinition;

    const ID: TableDefinition<u64, u64> = TableDefinition::new("identity");

    fn create(path: &Path, value: u64) {
        let db = Database::builder()
            .create_file(File::create_new(path).unwrap())
            .unwrap();
        let tx = db.begin_write().unwrap();
        tx.open_table(ID).unwrap().insert(0, value).unwrap();
        tx.commit().unwrap();
    }

    fn value(db: &Database) -> u64 {
        db.begin_read()
            .unwrap()
            .open_table(ID)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value()
    }

    #[test]
    fn absent_proc_route_still_opens_existing_index_and_rejects_selected_mismatch() {
        let dir = Dir::new();
        let _fence = SPAWN_FENCE.lock().unwrap();
        let index = dir.0.join("index");
        let missing = dir.0.join("missing-proc");
        create(&index, 1);
        let selected = index.metadata().unwrap();
        let pin = IndexPin::prepare_at(&index, &selected, &missing).unwrap();
        assert!(pin.is_none());
        let (db, observer) = IndexPin::open(&Database::builder(), &index, pin).unwrap();
        assert!(observer.is_none());
        assert_eq!(value(&db), 1);
        drop(db);

        std::fs::rename(&index, dir.0.join("original")).unwrap();
        create(&index, 2);
        assert!(IndexPin::prepare_at(&index, &selected, &missing).is_err());
        assert_eq!(value(&Database::builder().open(&index).unwrap()), 2);
    }

    #[test]
    fn strict_descriptor_open_survives_swap_and_does_not_extend_lock() {
        let dir = Dir::new();
        let _fence = SPAWN_FENCE.lock().unwrap();
        let index = dir.0.join("index");
        let original = dir.0.join("original");
        create(&index, 1);
        let selected = index.metadata().unwrap();
        let pin = IndexPin::prepare(&index, &selected).unwrap().unwrap();
        std::fs::rename(&index, &original).unwrap();
        create(&index, 2);

        let route = pin.route.clone();
        let (db, observer) = IndexPin::open(&Database::builder(), &index, Some(pin)).unwrap();
        assert_eq!(value(&db), 1);
        assert!(matches!(
            Database::builder().open(&route),
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
        ));
        assert_eq!(value(&Database::builder().open(&index).unwrap()), 2);
        drop(db);
        let db = Database::builder().open(&original).unwrap();
        assert_eq!(value(&db), 1);
        let pin = observer.unwrap();
        check_identity(&selected, &pin.metadata().unwrap()).unwrap();
        assert!(rustix::fs::fstatvfs(&pin).is_ok());
    }

    #[test]
    fn strict_descriptor_refuses_empty_and_malformed_after_swap() {
        let dir = Dir::new();
        let _fence = SPAWN_FENCE.lock().unwrap();
        for original_bytes in [&b""[..], &b"malformed"[..]] {
            let index = dir.0.join(format!("index-{}", original_bytes.len()));
            let original = index.with_extension("original");
            std::fs::write(&index, original_bytes).unwrap();
            let pin = IndexPin::prepare(&index, &index.metadata().unwrap())
                .unwrap()
                .unwrap();
            std::fs::rename(&index, &original).unwrap();
            create(&index, 2);
            assert!(matches!(
                IndexPin::open(&Database::builder(), &index, Some(pin)),
                Err(redb::DatabaseError::Storage(redb::StorageError::Io(error)))
                    if error.kind() == io::ErrorKind::InvalidData
            ));
            assert_eq!(std::fs::read(original).unwrap(), original_bytes);
            assert_eq!(value(&Database::builder().open(&index).unwrap()), 2);
        }
    }

    #[test]
    fn aborted_redb_repair_does_not_open_a_healthy_successor() {
        use std::os::unix::fs::FileExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = Dir::new();
        let _fence = SPAWN_FENCE.lock().unwrap();
        let index = dir.0.join("index");
        let original = dir.0.join("original");
        create(&index, 1);
        // redb 2.6.4 header: flags follow the nine-byte magic. Set
        // RECOVERY_REQUIRED and clear TWO_PHASE_COMMIT, as redb's own
        // repair-abort test does.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&index)
            .unwrap();
        let mut flags = [0];
        file.read_exact_at(&mut flags, 9).unwrap();
        flags[0] = (flags[0] | 2) & !4;
        file.write_all_at(&flags, 9).unwrap();
        drop(file);
        let pin = IndexPin::prepare(&index, &index.metadata().unwrap())
            .unwrap()
            .unwrap();
        std::fs::rename(&index, &original).unwrap();
        create(&index, 2);

        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut builder = Database::builder();
        builder.set_repair_callback(move |repair| {
            count.fetch_add(1, Ordering::Relaxed);
            repair.abort();
        });
        assert!(matches!(
            IndexPin::open(&builder, &index, Some(pin)),
            Err(DatabaseError::RepairAborted)
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(value(&Database::builder().open(&index).unwrap()), 2);
        assert_eq!(value(&Database::builder().open(&original).unwrap()), 1);
    }
}
