//! Let readers choose one committed revision before a staged write begins.
//! Only dedicated owners have a staging budget. Their live payload extents
//! cannot be retired until all readers have released the segment lease.
use super::Budget;
use crate::{Backend, Store, storage_error};
use forge_service::store::{LARGE_OBJECT_LIMIT, LargeRead, LargeSnapshot, PresenceIndex};
use std::{
    io,
    ops::Range,
    sync::{Arc, Mutex, RwLock, RwLockReadGuard},
};
use tonic::Status;

type Key = [u8; 32];

#[derive(Default)]
pub(super) struct Published {
    // A second uploader waits here, never at the reader gate.
    writers: Mutex<()>,
    active: Mutex<Option<Arc<LargeSnapshot>>>,
}

struct Publication<'a>(&'a Published);

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        // Withdraw the view before releasing the backend, including on unwind.
        let old = self
            .0
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(old);
    }
}

fn unavailable<T>(_: T) -> Status {
    Status::internal("store unavailable")
}

impl Budget {
    pub(super) fn admit<T>(
        &self,
        db: &RwLock<Backend>,
        mutate: impl FnOnce(&mut Store) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let _writer = self.views.writers.lock().map_err(unavailable)?;
        let mut active = self.views.active.lock().map_err(unavailable)?;
        let mut db = db.write().map_err(unavailable)?;
        let Backend::Standard(owner) = &mut *db else {
            return Err(Status::internal("large owner policy changed"));
        };
        *active = Some(Arc::new(owner.large_snapshot().map_err(storage_error)?));
        let _publication = Publication(&self.views);
        drop(active);
        mutate(owner)
    }
}

pub(crate) enum View<'a> {
    Live(RwLockReadGuard<'a, Backend>),
    Frozen(Arc<LargeSnapshot>),
}

pub(crate) fn read<'a>(
    db: &'a RwLock<Backend>,
    budget: Option<&Budget>,
) -> Result<View<'a>, Status> {
    let live = || db.read().map(View::Live).map_err(unavailable);
    let Some(budget) = budget else {
        return live();
    };
    // While active is empty a reader must acquire its live guard under
    // the gate, so a staged writer cannot slip between those two steps.
    let active = budget.views.active.lock().map_err(unavailable)?;
    match active.as_ref() {
        Some(snapshot) => Ok(View::Frozen(snapshot.clone())),
        None => live(),
    }
}

impl View<'_> {
    pub(super) fn frozen(&self) -> bool {
        matches!(self, Self::Frozen(_))
    }

    pub(crate) fn object_limit(&self) -> usize {
        match self {
            Self::Live(db) => db.object_limit(),
            Self::Frozen(_) => LARGE_OBJECT_LIMIT,
        }
    }

    pub(crate) fn presence_index(&self) -> io::Result<PresenceIndex<'_>> {
        match self {
            Self::Live(db) => db.presence_index(),
            Self::Frozen(db) => db.presence_index(),
        }
    }

    pub(crate) fn contains(&self, key: Key, size: u64) -> io::Result<bool> {
        match self {
            Self::Live(db) => db.contains(key, size),
            Self::Frozen(db) => db.contains(key, size),
        }
    }

    pub(crate) fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        match self {
            Self::Live(db) => db.get(key, size),
            Self::Frozen(db) => db.get_range(key, size, 0..size as usize),
        }
    }

    pub(super) fn get_range(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
    ) -> io::Result<Option<Vec<u8>>> {
        match self {
            Self::Live(db) => db.get_range(key, size, range),
            Self::Frozen(db) => db.get_range(key, size, range),
        }
    }

    pub(super) fn large_read_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<LargeRead>> {
        match self {
            Self::Live(db) => db.large_read_while(key, size, range, live),
            Self::Frozen(db) => db.large_read_while(key, size, range, live),
        }
    }

    pub(super) fn large_read_buffered_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<Vec<u8>>> {
        match self {
            Self::Live(db) => db.large_read_buffered_while(key, size, range, live),
            Self::Frozen(db) => db.large_read_buffered_while(key, size, range, live),
        }
    }
}
