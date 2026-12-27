//! Short-lived delivery of an already verified disposable action closure.
//! Only successful action proof may publish. A cached entry is never proof
//! of current owner health or of another action's dependencies.
use crate::{
    action_record::Edge,
    frontend::spool_lease::{Reservation as SpoolReservation, SpoolFile, SpoolLease},
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use prost::bytes::Bytes;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until},
};

const HIT_BYTES: u64 = 16 << 20;
const HIT_ENTRIES: usize = 32;
const PAYLOAD_BYTES: usize = 64 << 20;
const ENTRIES: usize = 256;
const LIFETIME: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(super) struct Handoff {
    inner: Arc<Inner>,
}

struct Inner {
    entries: Mutex<BTreeMap<Edge, Published>>,
    payload_budget: Arc<Semaphore>,
    entry_budget: Arc<Semaphore>,
    spool: Option<SpoolLease>,
    expiry: Option<Arc<Notify>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(expiry) = &self.expiry {
            expiry.notify_one();
        }
    }
}

#[derive(Clone)]
enum Payload {
    Buffered(Bytes),
    File(Arc<SpoolFile>),
}

struct Published {
    payload: Payload,
    expires: Instant,
}

struct Reservation {
    _payload: OwnedSemaphorePermit,
    _entry: OwnedSemaphorePermit,
}

struct BufferedAllocation {
    // Release the allocation before making its budget available.
    bytes: Vec<u8>,
    _reservation: Reservation,
}

impl AsRef<[u8]> for BufferedAllocation {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(super) struct Stage {
    inner: Arc<Inner>,
    pieces: Vec<Piece>,
    failed: bool,
}

struct Piece {
    edge: Edge,
    state: Staged,
}

enum Staged {
    Buffer(Reservation),
    File(SpoolReservation),
    Ready(Payload),
    Failed,
}

impl Handoff {
    pub(super) fn new() -> Self {
        Self::with_spool(None)
    }

    pub(super) fn with_spool(spool: Option<SpoolLease>) -> Self {
        let expiry = spool.as_ref().map(|_| Arc::new(Notify::new()));
        let inner = Arc::new(Inner {
            entries: Mutex::new(BTreeMap::new()),
            payload_budget: Arc::new(Semaphore::new(PAYLOAD_BYTES)),
            entry_budget: Arc::new(Semaphore::new(ENTRIES)),
            spool,
            expiry: expiry.clone(),
        });
        if let Some(expiry) = expiry {
            tokio::spawn(reap(Arc::downgrade(&inner), expiry));
        }
        Self { inner }
    }

    pub(super) fn begin_direct(&self, edges: impl Iterator<Item = Edge>) -> Option<Stage> {
        // Flat action rows store the result alone. Closure already made
        // these edges distinct. Stop at the first edge over budget.
        let direct: Vec<_> = edges.take(HIT_ENTRIES + 1).collect();
        self.begin(&direct)
    }

    pub(super) fn begin(&self, edges: &[Edge]) -> Option<Stage> {
        self.begin_with(edges, Instant::now)
    }

    fn begin_with(&self, edges: &[Edge], clock: impl FnOnce() -> Instant) -> Option<Stage> {
        let mut distinct = [([0; 32], 0); HIT_ENTRIES];
        let mut count = 0;
        let mut total = 0u64;
        let mut has_file = false;
        for &edge in edges {
            if let Some(prior) = distinct[..count].iter().find(|prior| prior.0 == edge.0) {
                if *prior != edge {
                    return None;
                }
                continue;
            }
            *distinct.get_mut(count)? = edge;
            count += 1;
            if edge.1 > HIT_BYTES {
                if has_file || edge.1 > LARGE_OBJECT_LIMIT as u64 || self.inner.spool.is_none() {
                    return None;
                }
                has_file = true;
            } else {
                total = total.checked_add(edge.1).filter(|&sum| sum <= HIT_BYTES)?;
            }
        }

        let mut entries = self.inner.entries.lock().ok()?;
        let now = clock();
        entries.retain(|_, entry| entry.expires > now);
        let mut pieces = Vec::with_capacity(count);
        for &edge in &distinct[..count] {
            let state = if let Some(entry) = entries.get(&edge) {
                Staged::Ready(entry.payload.clone())
            } else {
                let entry = self.inner.entry_budget.clone().try_acquire_owned().ok()?;
                if edge.1 > HIT_BYTES {
                    let spool = self.inner.spool.as_ref()?;
                    Staged::File(spool.reserve_handoff(edge.1, entry).ok()?)
                } else {
                    let payload = self
                        .inner
                        .payload_budget
                        .clone()
                        .try_acquire_many_owned(edge.1 as u32)
                        .ok()?;
                    Staged::Buffer(Reservation {
                        _payload: payload,
                        _entry: entry,
                    })
                }
            };
            pieces.push(Piece { edge, state });
        }
        // A partial reservation drops on failure. Its permits release
        // without taking the entries lock, even for the last Bytes clone.
        Some(Stage {
            inner: self.inner.clone(),
            pieces,
            failed: false,
        })
    }

    pub(super) fn lookup(&self, edge: Edge) -> Option<Bytes> {
        self.lookup_with(edge, Instant::now)
    }

    pub(super) fn spool(&self, edge: Edge) -> Option<Arc<SpoolFile>> {
        let entries = self.inner.entries.lock().ok()?;
        let entry = entries.get(&edge)?;
        match &entry.payload {
            Payload::File(file) if entry.expires > Instant::now() => Some(file.clone()),
            _ => None,
        }
    }

    fn lookup_with(&self, edge: Edge, clock: impl FnOnce() -> Instant) -> Option<Bytes> {
        let entries = self.inner.entries.lock().ok()?;
        let entry = entries.get(&edge)?;
        match &entry.payload {
            Payload::Buffered(bytes) if entry.expires > clock() => Some(bytes.clone()),
            _ => None,
        }
    }
}

// One task per enabled large edge. A weak reference lets shutdown drop all
// resident spools. Inner wakes the worker once more on drop so it can exit.
async fn reap(inner: Weak<Inner>, expiry: Arc<Notify>) {
    loop {
        let wake = expiry.notified();
        let next = {
            let Some(inner) = inner.upgrade() else {
                return;
            };
            let Ok(mut entries) = inner.entries.lock() else {
                return;
            };
            let now = Instant::now();
            entries.retain(|_, entry| entry.expires > now);
            entries.values().map(|entry| entry.expires).min()
        };
        if let Some(next) = next {
            tokio::select! {
                () = wake => {}
                () = sleep_until(next) => {}
            }
        } else {
            wake.await;
        }
    }
}

impl Stage {
    pub(super) fn captures_file(&self) -> bool {
        self.pieces
            .iter()
            .any(|piece| matches!(piece.state, Staged::File(_)))
    }

    pub(super) fn needs(&self, edge: Edge) -> bool {
        self.pieces
            .iter()
            .any(|piece| piece.edge == edge && matches!(piece.state, Staged::Buffer(_)))
    }

    fn piece(&mut self, edge: Edge) -> Option<&mut Staged> {
        self.pieces
            .iter_mut()
            .find(|piece| piece.edge == edge)
            .map(|piece| &mut piece.state)
    }

    pub(super) fn take_spool(&mut self, edge: Edge) -> Option<SpoolReservation> {
        let piece = self.piece(edge)?;
        if !matches!(piece, Staged::File(_)) {
            return None;
        }
        let Staged::File(reservation) = std::mem::replace(piece, Staged::Failed) else {
            unreachable!()
        };
        Some(reservation)
    }

    pub(super) fn accept_file(&mut self, edge: Edge, file: Arc<SpoolFile>) {
        if let Some(piece) = self.piece(edge)
            && matches!(piece, Staged::Failed)
            && file.len() == edge.1
        {
            *piece = Staged::Ready(Payload::File(file));
        } else {
            self.failed = true;
        }
    }

    pub(super) fn accept(&mut self, edge: Edge, bytes: Vec<u8>) -> bool {
        if !self.failed
            && bytes.len() as u64 == edge.1
            && bytes.capacity() == bytes.len()
            && let Some(piece) = self.piece(edge)
            && matches!(piece, Staged::Buffer(_))
            && let Staged::Buffer(reservation) = std::mem::replace(piece, Staged::Failed)
        {
            *piece = Staged::Ready(Payload::Buffered(Bytes::from_owner(BufferedAllocation {
                bytes,
                _reservation: reservation,
            })));
            return true;
        }
        self.failed = true;
        false
    }

    pub(super) fn publish(self) -> bool {
        self.publish_with(Instant::now)
    }

    fn publish_with(self, clock: impl FnOnce() -> Instant) -> bool {
        if self.failed
            || self
                .pieces
                .iter()
                .any(|piece| !matches!(piece.state, Staged::Ready(_)))
        {
            return false;
        }
        let Ok(mut entries) = self.inner.entries.lock() else {
            return false;
        };
        let now = clock();
        let expires = now + LIFETIME;
        entries.retain(|_, entry| entry.expires > now);
        for Piece { edge, state } in self.pieces {
            let Staged::Ready(payload) = state else {
                unreachable!("checked stage before publishing");
            };
            // Another proof may have published while this stage was in
            // flight. Renew its exact bytes and release the duplicate.
            if let Some(entry) = entries.get_mut(&edge) {
                entry.expires = expires;
            } else {
                entries.insert(edge, Published { payload, expires });
            }
        }
        drop(entries);
        if let Some(expiry) = &self.inner.expiry {
            expiry.notify_one();
        }
        true
    }
}

#[cfg(test)]
mod tests;
