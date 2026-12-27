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

    pub(crate) fn standard_member(&self) -> Result<Option<Key>, Status> {
        match self {
            Self::Live(db) => {
                let Backend::Standard(owner) = &**db else {
                    return Err(Status::failed_precondition(
                        "verification requires a standard owner",
                    ));
                };
                owner.member_id()
            }
            Self::Frozen(db) => db.member_id(),
        }
        .map_err(storage_error)
    }

    pub(crate) fn verify(&self, key: Key, size: u64, live: impl Fn() -> bool) -> io::Result<bool> {
        if size > super::OBJECT_LIMIT as u64 {
            return self
                .large_read_while(key, size, 0..0, live)
                .map(|reader| reader.is_some());
        }
        match self {
            Self::Live(db) => db.verify(key, size),
            Self::Frozen(db) => db.get_range(key, size, 0..0).map(|data| data.is_some()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};
    use std::{panic::AssertUnwindSafe, sync::mpsc, thread, time::Duration};

    const WAIT: Duration = Duration::from_secs(5);

    #[test]
    fn queued_writer_gets_its_own_cut_and_never_blocks_current_readers() {
        let dir = Dir::new();
        let db = RwLock::new(Backend::from(
            Store::open_large(&dir.0, 1 << 20, 8, 16, false).unwrap(),
        ));
        let budget = Budget::open_with_floor(&dir.0, 0).unwrap();
        let key = |b| Sha256::digest([b]).into();
        let visible = |v: &View<'_>| [1, 2].map(|b| v.contains(key(b), 1).unwrap());
        let (ready, admitted) = mpsc::channel();
        let (go1, wait1) = mpsc::channel();
        let (go2, wait2) = mpsc::channel();
        let submit = |b, gate: mpsc::Receiver<()>| {
            budget
                .admit(&db, |owner| {
                    owner.put(key(b), &[b]).unwrap();
                    ready.send(b).unwrap();
                    gate.recv_timeout(WAIT).unwrap();
                    Ok(())
                })
                .unwrap();
        };
        thread::scope(|s| {
            let submit = &submit;
            let one = s.spawn(move || submit(1, wait1));
            assert_eq!(admitted.recv_timeout(WAIT).unwrap(), 1);
            let (queued, waiting) = mpsc::channel();
            let two = s.spawn(move || {
                queued.send(()).unwrap();
                submit(2, wait2);
            });
            waiting.recv_timeout(WAIT).unwrap();
            let old = read(&db, Some(&budget)).unwrap();
            assert_eq!(visible(&old), [false, false]);
            go1.send(()).unwrap();
            one.join().unwrap();
            assert_eq!(admitted.recv_timeout(WAIT).unwrap(), 2);
            let middle = read(&db, Some(&budget)).unwrap();
            assert_eq!(visible(&middle), [true, false]);
            go2.send(()).unwrap();
            two.join().unwrap();
            assert_eq!(visible(&old), [false, false]);
            assert_eq!(visible(&middle), [true, false]);
            assert_eq!(visible(&read(&db, Some(&budget)).unwrap()), [true, true]);
        });
    }

    #[test]
    fn unwind_withdraws_the_cut_and_the_poisoned_owner_refuses_new_reads() {
        let dir = Dir::new();
        let db = RwLock::new(Backend::from(
            Store::open_large(&dir.0, 1 << 20, 8, 16, false).unwrap(),
        ));
        let budget = Budget::open_with_floor(&dir.0, 0).unwrap();
        let failed = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = budget.admit::<()>(&db, |_| {
                assert!(read(&db, Some(&budget))?.frozen());
                panic!("interrupted admission");
            });
        }));
        assert!(failed.is_err());
        assert!(budget.views.active.lock().unwrap().is_none());
        assert!(read(&db, Some(&budget)).is_err());
    }
}
