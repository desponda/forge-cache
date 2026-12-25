//! Fail one redb sync without discarding writes already in the OS page cache.
use crate::store::Store;
use redb::{
    Database, StorageBackend,
    backends::{FileBackend, InMemoryBackend},
};
use std::{
    fs::OpenOptions,
    io,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Clone, Copy, Debug)]
pub(super) enum Timing {
    Before,
    After,
}

#[derive(Debug, Default)]
pub(super) struct Trigger {
    fault: Mutex<Option<(usize, Timing)>>,
    written: AtomicU64,
    syncs: AtomicU64,
}

impl Trigger {
    pub(super) fn io_counts(&self) -> (u64, u64) {
        (
            self.written.load(Ordering::Relaxed),
            self.syncs.load(Ordering::Relaxed),
        )
    }

    /// Count syncs starting at one, after setup has finished.
    pub(super) fn arm(&self, nth: usize, timing: Timing) {
        assert!(nth > 0);
        *self.fault.lock().unwrap() = Some((nth, timing));
    }

    pub(super) fn fired(&self) -> bool {
        matches!(*self.fault.lock().unwrap(), Some((0, _)))
    }
}

#[derive(Debug)]
struct Backend {
    file: FileBackend,
    trigger: Arc<Trigger>,
}

pub(super) fn inject(store: &mut Store, dir: &Path) -> Arc<Trigger> {
    // Release the index lock while retaining the segment lock and Store state.
    let mut builder = Database::builder();
    builder.set_cache_size(16 << 20);
    store.db = Arc::new(builder.create_with_backend(InMemoryBackend::new()).unwrap());
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("index.v1.redb"))
        .unwrap();
    let trigger = Arc::new(Trigger::default());
    store.db = Arc::new(
        builder
            .create_with_backend(Backend {
                file: FileBackend::new(file).unwrap(),
                trigger: trigger.clone(),
            })
            .unwrap(),
    );
    trigger
}

impl StorageBackend for Backend {
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }

    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.file.read(offset, len)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.file.write(offset, data)?;
        self.trigger
            .written
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn sync_data(&self, eventual: bool) -> io::Result<()> {
        self.trigger.syncs.fetch_add(1, Ordering::Relaxed);
        let mut state = self.trigger.fault.lock().unwrap();
        if let Some((remaining, timing)) = state.as_mut() {
            if *remaining == 1 {
                if matches!(timing, Timing::After) {
                    self.file.sync_data(eventual)?;
                }
                *remaining = 0;
                return Err(io::Error::other("injected redb sync failure"));
            }
            *remaining = remaining.saturating_sub(1);
        }
        self.file.sync_data(eventual)
    }
}
