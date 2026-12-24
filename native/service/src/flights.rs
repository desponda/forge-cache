//! In-flight ByteStream reads for one store and trust domain.
use prost::bytes::Bytes;
use std::sync::{Arc, Mutex, OnceLock};
use tonic::Status;

type Digest = ([u8; 32], u64);
type Flight = Arc<OnceLock<Result<Bytes, Status>>>;

#[derive(Default)]
pub struct Flights(Mutex<State>);

#[derive(Default)]
struct State {
    // At most four transfer permits. Never hold the mutex across storage I/O.
    active: Vec<(Digest, Flight)>,
    origins: u64,
    joined: u64,
}

impl Flights {
    pub fn counts(&self) -> (u64, u64) {
        let state = self.0.lock().unwrap();
        (state.origins, state.joined)
    }

    /// Count a range load without publishing it in the whole-object table.
    pub fn record_origin(&self) {
        let mut state = self.0.lock().unwrap();
        state.origins = state.origins.wrapping_add(1);
    }

    // Each participant holds the store read lock through unregister. A writer
    // cannot publish a missing blob while a new reader can still join its miss.
    pub fn read(
        &self,
        key: [u8; 32],
        size: u64,
        load: impl FnOnce() -> Result<Bytes, Status>,
    ) -> Result<Bytes, Status> {
        let flight = {
            let mut state = self.0.lock().unwrap();
            if let Some((_, flight)) = state.active.iter().find(|(d, _)| *d == (key, size)) {
                let flight = flight.clone();
                state.joined = state.joined.wrapping_add(1);
                flight
            } else {
                let flight = Flight::default();
                state.active.push(((key, size), flight.clone()));
                state.origins = state.origins.wrapping_add(1);
                flight
            }
        };
        flight
            .get_or_init(|| {
                let _registration = Registration(&self.0, &flight);
                load()
            })
            .clone()
    }
}

// Unregister even on panic. OnceLock may retry an unwound initializer, by
// which time another load for this digest could already be registered.
struct Registration<'a>(&'a Mutex<State>, &'a Flight);

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap()
            .active
            .retain(|(_, f)| !Arc::ptr_eq(f, self.1));
    }
}

#[cfg(test)]
mod tests;
