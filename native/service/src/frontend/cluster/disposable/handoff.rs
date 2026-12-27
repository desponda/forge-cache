//! Short-lived delivery of an already verified disposable action closure.
//! Only successful action proof may publish. A cached entry is never proof
//! of current owner health or of another action's dependencies.
use crate::action_record::Edge;
use prost::bytes::Bytes;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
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
}

struct Published {
    bytes: Bytes,
    expires: Instant,
}

struct Reservation {
    _payload: OwnedSemaphorePermit,
    _entry: OwnedSemaphorePermit,
}

struct Payload {
    // Release the allocation before making its budget available.
    bytes: Vec<u8>,
    _reservation: Reservation,
}

impl AsRef<[u8]> for Payload {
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
    bytes: Bytes,
    // Present until a verified buffer becomes the owner of this charge.
    pending: Option<Reservation>,
}

impl Handoff {
    pub(super) fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                entries: Mutex::new(BTreeMap::new()),
                payload_budget: Arc::new(Semaphore::new(PAYLOAD_BYTES)),
                entry_budget: Arc::new(Semaphore::new(ENTRIES)),
            }),
        }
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
        for &edge in edges {
            if let Some(prior) = distinct[..count].iter().find(|prior| prior.0 == edge.0) {
                if *prior != edge {
                    return None;
                }
                continue;
            }
            *distinct.get_mut(count)? = edge;
            count += 1;
            total = total.checked_add(edge.1).filter(|&sum| sum <= HIT_BYTES)?;
        }

        let mut entries = self.inner.entries.lock().ok()?;
        let now = clock();
        entries.retain(|_, entry| entry.expires > now);
        let mut pieces = Vec::with_capacity(count);
        for &edge in &distinct[..count] {
            let (bytes, pending) = match entries.get(&edge) {
                Some(entry) => (entry.bytes.clone(), None),
                None => {
                    let entry = self.inner.entry_budget.clone().try_acquire_owned().ok()?;
                    let payload = self
                        .inner
                        .payload_budget
                        .clone()
                        .try_acquire_many_owned(edge.1 as u32)
                        .ok()?;
                    (
                        Bytes::new(),
                        Some(Reservation {
                            _payload: payload,
                            _entry: entry,
                        }),
                    )
                }
            };
            pieces.push(Piece {
                edge,
                bytes,
                pending,
            });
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

    fn lookup_with(&self, edge: Edge, clock: impl FnOnce() -> Instant) -> Option<Bytes> {
        let entries = self.inner.entries.lock().ok()?;
        let entry = entries.get(&edge)?;
        (entry.expires > clock()).then(|| entry.bytes.clone())
    }
}

impl Stage {
    pub(super) fn needs(&self, edge: Edge) -> bool {
        self.pieces
            .iter()
            .any(|piece| piece.edge == edge && piece.pending.is_some())
    }

    pub(super) fn accept(&mut self, edge: Edge, bytes: Vec<u8>) -> bool {
        if !self.failed
            && bytes.len() as u64 == edge.1
            && bytes.capacity() == bytes.len()
            && let Some(piece) = self.pieces.iter_mut().find(|piece| piece.edge == edge)
            && let Some(reservation) = piece.pending.take()
        {
            piece.bytes = Bytes::from_owner(Payload {
                bytes,
                _reservation: reservation,
            });
            return true;
        }
        self.failed = true;
        false
    }

    pub(super) fn publish(self) -> bool {
        self.publish_with(Instant::now)
    }

    fn publish_with(self, clock: impl FnOnce() -> Instant) -> bool {
        if self.failed || self.pieces.iter().any(|piece| piece.pending.is_some()) {
            return false;
        }
        let Ok(mut entries) = self.inner.entries.lock() else {
            return false;
        };
        let now = clock();
        let expires = now + LIFETIME;
        entries.retain(|_, entry| entry.expires > now);
        for Piece { edge, bytes, .. } in self.pieces {
            // Another proof may have published while this stage was in
            // flight. Renew its exact bytes and release the duplicate.
            if let Some(entry) = entries.get_mut(&edge) {
                entry.expires = expires;
            } else {
                entries.insert(edge, Published { bytes, expires });
            }
        }
        true
    }
}

#[cfg(test)]
mod tests;
