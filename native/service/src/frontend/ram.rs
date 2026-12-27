use super::ram_metrics::{Counts, Snapshot};
use crate::bytestream::{FRAME, ReadRange};
use crate::wire::google::bytestream::ReadResponse;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    ffi::OsStr,
    io,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
};
use tokio::{
    sync::Mutex as AsyncMutex,
    time::{Instant, timeout_at},
};
use tonic::{Status, Streaming, codegen::BoxStream};

mod inventory;

const MAX_CAPACITY: u64 = 256 << 20;
const MAX_OBJECT: u64 = 4 << 20;
const SLOTS: usize = 4096;
const PROBATION_SLOTS: usize = 4096;
const MAX_FLIGHTS: usize = 4;

type Key = ([u8; 32], u64);
// Only completed bytes are independent of placement. An in-flight
// miss belongs to the ordered source pins selected by that read.
type SourcePins = [Option<hyper::header::HeaderValue>; 8];
type FlightKey = (Key, SourcePins);
type FillResult = Result<Bytes, Status>;
type FillFuture = Pin<Box<dyn Future<Output = FillResult> + Send>>;

enum Flight {
    Pending(FillFuture),
    Finished(FillResult),
}

type SharedFlight = AsyncMutex<Flight>;

pub(super) enum Admission {
    FirstHit,
    SecondHit,
}

impl Admission {
    pub(super) fn parse(setting: Option<&OsStr>) -> io::Result<Self> {
        match setting.map(OsStr::to_str) {
            None | Some(Some("first-hit")) => Ok(Self::FirstHit),
            Some(Some("second-hit")) => Ok(Self::SecondHit),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "FORGE_FRONTEND_RAM_ADMISSION must be first-hit or second-hit",
            )),
        }
    }
}

fn parse_capacity(setting: Option<&OsStr>) -> io::Result<u64> {
    let Some(setting) = setting else {
        return Ok(0);
    };
    setting
        .to_str()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "FORGE_FRONTEND_RAM_BYTES must be an unsigned integer",
            )
        })
}

fn validate_capacity(capacity: u64) -> io::Result<()> {
    if capacity > MAX_CAPACITY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "FORGE_FRONTEND_RAM_BYTES must be between 0 and 268435456",
        ));
    }
    Ok(())
}

fn parse_coalescing(setting: Option<&OsStr>) -> io::Result<bool> {
    match setting.map(OsStr::to_str) {
        None | Some(Some("0")) => Ok(false),
        Some(Some("1")) => Ok(true),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "FORGE_FRONTEND_RAM_COALESCE must be 0 or 1",
        )),
    }
}

#[cfg(target_os = "linux")]
pub(super) fn validate_setting(name: &str, value: &OsStr) -> io::Result<()> {
    match name {
        "FORGE_FRONTEND_RAM_BYTES" => validate_capacity(parse_capacity(Some(value))?),
        "FORGE_FRONTEND_RAM_ADMISSION" => Admission::parse(Some(value)).map(|_| ()),
        "FORGE_FRONTEND_RAM_COALESCE" => parse_coalescing(Some(value)).map(|_| ()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unknown frontend RAM setting",
        )),
    }
}

struct Probation {
    slots: Vec<Option<Key>>,
    index: HashMap<Key, usize>,
    next: usize,
}

impl Probation {
    fn new() -> Self {
        Self {
            slots: vec![None; PROBATION_SLOTS],
            index: HashMap::with_capacity(PROBATION_SLOTS),
            next: 0,
        }
    }

    fn admit(&mut self, key: Key) -> bool {
        if let Some(slot) = self.index.remove(&key) {
            // Clear the old slot so wraparound cannot discard a newer
            // observation of this key after resident eviction.
            self.slots[slot] = None;
            return true;
        }
        let slot = self.next;
        if let Some(old) = self.slots[slot].replace(key) {
            self.index.remove(&old);
        }
        self.index.insert(key, slot);
        self.next = (slot + 1) % self.slots.len();
        false
    }
}

struct Entry {
    key: Key,
    bytes: Bytes,
    referenced: bool,
}

struct Clock {
    slots: Vec<Option<Entry>>,
    index: HashMap<Key, usize>,
    vacant: Vec<usize>,
    occupied: VecDeque<usize>,
    used: usize,
    capacity: usize,
    counts: Option<Counts>,
    probation: Option<Probation>,
    flights: Vec<(FlightKey, Weak<SharedFlight>)>,
}

pub(super) struct Cache(Mutex<Clock>, bool);

pub(super) struct ResidentPage {
    pub rows: Vec<Key>,
    pub more: bool,
    pub resident_keys: usize,
    pub resident_bytes: usize,
    pub capacity: usize,
}

struct FillAttempt<'a>(Option<&'a Cache>);

impl Drop for FillAttempt<'_> {
    fn drop(&mut self) {
        // An eligible read that drops before recording its verified result
        // includes cancellation while dispatching or reading from the owner.
        if let Some(cache) = self.0
            && let Ok(mut clock) = cache.0.lock()
            && let Some(counts) = &mut clock.counts
        {
            counts.failures = counts.failures.saturating_add(1);
        }
    }
}

impl Cache {
    pub(super) fn from_env(
        observed: bool,
    ) -> Result<Option<Arc<Self>>, Box<dyn std::error::Error>> {
        let admission =
            Admission::parse(std::env::var_os("FORGE_FRONTEND_RAM_ADMISSION").as_deref())?;
        Ok(Self::configured(
            parse_capacity(std::env::var_os("FORGE_FRONTEND_RAM_BYTES").as_deref())?,
            admission,
            observed,
        )?)
    }

    pub(super) fn configured(
        capacity: u64,
        admission: Admission,
        observed: bool,
    ) -> io::Result<Option<Arc<Self>>> {
        let coalesces =
            parse_coalescing(std::env::var_os("FORGE_FRONTEND_RAM_COALESCE").as_deref())?;
        Self::with_policy(capacity, admission, observed, coalesces)
    }

    pub(super) fn with_policy(
        capacity: u64,
        admission: Admission,
        observed: bool,
        coalesces: bool,
    ) -> io::Result<Option<Arc<Self>>> {
        validate_capacity(capacity)?;
        if capacity == 0 {
            return Ok(None);
        }
        let mut clock = Clock::new(capacity as usize, SLOTS);
        clock.counts = observed.then(Counts::default);
        if matches!(admission, Admission::SecondHit) {
            clock.probation = Some(Probation::new());
        }
        Ok(Some(Arc::new(Self(Mutex::new(clock), coalesces))))
    }

    pub(super) fn get(&self, range: &ReadRange) -> Option<Bytes> {
        self.lookup((range.key, range.size))
    }

    pub(super) fn lookup(&self, key: Key) -> Option<Bytes> {
        let mut clock = self.0.lock().unwrap();
        let result = clock.get(key);
        if let Some(counts) = &mut clock.counts {
            let counter = if result.is_some() {
                &mut counts.hits
            } else {
                &mut counts.misses
            };
            *counter = counter.saturating_add(1);
        }
        result
    }

    pub(super) fn snapshot(&self) -> Option<Snapshot> {
        let clock = self.0.try_lock().ok()?;
        Some(Snapshot {
            resident_bytes: clock.used,
            resident_keys: clock.index.len(),
            counts: clock.counts.unwrap_or_default(),
        })
    }

    pub(super) fn can_fill(&self, range: &ReadRange) -> bool {
        range.start == 0
            && range.end == range.size
            && range.size <= MAX_OBJECT
            && range.size <= self.0.lock().unwrap().capacity as u64
    }

    // A decoded BatchReadBlobs item may be a short slice of a large response.
    // Keep only the verified item's own bytes, copied outside the clock lock.
    // A first observation under second-hit admission needs no allocation.
    pub(super) fn admit_batch(&self, key: Key, data: &Bytes) {
        if key.1 > MAX_OBJECT || data.len() as u64 != key.1 {
            return;
        }
        {
            let mut clock = self.0.lock().unwrap();
            if data.len() > clock.capacity {
                return;
            }
            clock.verified();
            if clock.get(key).is_some() || !clock.promote(key) {
                return;
            }
        }
        let owned = Bytes::copy_from_slice(data);
        let mut clock = self.0.lock().unwrap();
        // A concurrent stream or batch may have published the same object.
        if !clock.index.contains_key(&key) {
            clock.retain(key, owned);
        }
    }

    pub(super) fn fail_batch(&self, key: Key) {
        let mut clock = self.0.lock().unwrap();
        if key.1 <= MAX_OBJECT
            && key.1 <= clock.capacity as u64
            && let Some(counts) = &mut clock.counts
        {
            counts.failures = counts.failures.saturating_add(1);
        }
    }

    pub(super) fn coalesces(&self) -> bool {
        self.1
    }

    pub(super) async fn coalesce<F>(
        &self,
        range: &ReadRange,
        deadline: Instant,
        load: impl FnOnce(ReadRange) -> F,
    ) -> FillResult
    where
        F: Future<Output = FillResult> + Send + 'static,
    {
        self.coalesce_from(range, deadline, SourcePins::default(), load)
            .await
    }

    pub(super) async fn coalesce_from<F>(
        &self,
        range: &ReadRange,
        deadline: Instant,
        sources: SourcePins,
        load: impl FnOnce(ReadRange) -> F,
    ) -> FillResult
    where
        F: Future<Output = FillResult> + Send + 'static,
    {
        let key = (range.key, range.size);
        let route = (key, sources);
        let flight = {
            let mut clock = self.0.lock().unwrap();
            // A fill may have completed since the initial cache lookup.
            if let Some(bytes) = clock.get(key) {
                return Ok(bytes);
            }
            clock
                .flights
                .retain(|(_, flight)| flight.strong_count() != 0);
            if let Some(flight) = clock
                .flights
                .iter()
                .find(|(existing, _)| *existing == route)
                .and_then(|(_, flight)| flight.upgrade())
            {
                if let Some(counts) = &mut clock.counts {
                    counts.coalesced_joins = counts.coalesced_joins.saturating_add(1);
                }
                flight
            } else {
                clock.flights.retain(|(existing, _)| *existing != route);
                if clock.flights.len() >= MAX_FLIGHTS {
                    return Err(Status::resource_exhausted(
                        "frontend fill capacity exhausted",
                    ));
                }
                let future = load(ReadRange {
                    key: range.key,
                    size: range.size,
                    start: range.start,
                    end: range.end,
                });
                let flight = Arc::new(AsyncMutex::new(Flight::Pending(Box::pin(future))));
                clock.flights.push((route.clone(), Arc::downgrade(&flight)));
                flight
            }
        };
        timeout_at(deadline, async {
            // A participating handler polls the future under the async mutex.
            // If it is cancelled, another participant can resume the same
            // future. The weak registry owns neither payload nor transfer work.
            let mut state = flight.lock().await;
            if let Flight::Pending(fill) = &mut *state {
                let result = fill.as_mut().await;
                // Only participants already registered may observe this result.
                self.0
                    .lock()
                    .unwrap()
                    .flights
                    .retain(|(existing, _)| *existing != route);
                *state = Flight::Finished(result);
            }
            let Flight::Finished(result) = &*state else {
                unreachable!()
            };
            result.clone()
        })
        .await
        .map_err(|_| Status::deadline_exceeded("read timed out"))?
    }

    pub(super) async fn fill(
        &self,
        input: impl Future<Output = Result<Streaming<ReadResponse>, Status>>,
        range: &ReadRange,
        deadline: Instant,
    ) -> Result<Bytes, Status> {
        self.fill_verified(range, deadline, Self::receive(input, range, deadline))
            .await
    }

    // The cluster already checks the whole object and final RPC status. The
    // single-upstream adapter does that work in receive() below. A cancelled
    // or failed transfer never admits bytes or advances probation.
    pub(super) async fn fill_verified(
        &self,
        range: &ReadRange,
        deadline: Instant,
        verified: impl Future<Output = Result<Vec<u8>, Status>>,
    ) -> FillResult {
        let mut attempt = FillAttempt(Some(self));
        let bytes = timeout_at(deadline, verified)
            .await
            .map_err(|_| Status::deadline_exceeded("read timed out"))??;
        if bytes.len() as u64 != range.size || !self.can_fill(range) {
            return Err(Status::data_loss("incomplete verified fill"));
        }
        let bytes = Bytes::from(bytes.into_boxed_slice());
        let mut clock = self.0.lock().unwrap();
        if Instant::now() >= deadline {
            return Err(Status::deadline_exceeded("read timed out"));
        }
        clock.verified();
        attempt.0 = None;
        Ok(clock.insert((range.key, range.size), bytes))
    }

    async fn receive(
        input: impl Future<Output = Result<Streaming<ReadResponse>, Status>>,
        range: &ReadRange,
        deadline: Instant,
    ) -> Result<Vec<u8>, Status> {
        let mut input = input.await?;
        let size = range.size as usize;
        let mut bytes = Vec::with_capacity(size);
        let mut hash = Sha256::new();
        while let Some(frame) = timeout_at(deadline, input.message())
            .await
            .map_err(|_| Status::deadline_exceeded("read timed out"))??
        {
            if frame.data.is_empty()
                || frame.data.len() > FRAME
                || frame.data.len() > size - bytes.len()
            {
                return Err(Status::data_loss("invalid owner frame"));
            }
            hash.update(&frame.data);
            bytes.extend_from_slice(&frame.data);
            if Instant::now() >= deadline {
                return Err(Status::deadline_exceeded("read timed out"));
            }
        }
        super::completion::finish(&mut input).await?;
        if bytes.len() != size || <[u8; 32]>::from(hash.finalize()) != range.key {
            return Err(Status::data_loss("owner blob failed verification"));
        }
        Ok(bytes)
    }
}

impl Clock {
    fn new(capacity: usize, slots: usize) -> Self {
        Self {
            slots: std::iter::repeat_with(|| None).take(slots).collect(),
            index: HashMap::with_capacity(slots),
            vacant: (0..slots).rev().collect(),
            occupied: VecDeque::with_capacity(slots),
            used: 0,
            capacity,
            counts: None,
            probation: None,
            flights: Vec::new(),
        }
    }

    fn get(&mut self, key: Key) -> Option<Bytes> {
        let entry = self.slots[*self.index.get(&key)?].as_mut().unwrap();
        entry.referenced = true;
        Some(entry.bytes.clone())
    }

    fn verified(&mut self) {
        // Count verified observations, including probation markers.
        if let Some(counts) = &mut self.counts {
            counts.verified_fills = counts.verified_fills.saturating_add(1);
        }
    }

    fn promote(&mut self, key: Key) -> bool {
        self.probation.as_mut().is_none_or(|p| p.admit(key))
    }

    fn insert(&mut self, key: Key, bytes: Bytes) -> Bytes {
        // Keep any existing immutable resident when a verified fill completes.
        if let Some(data) = self.get(key) {
            return data;
        }
        if self.promote(key) {
            self.retain(key, bytes.clone());
        }
        bytes
    }

    fn retain(&mut self, key: Key, bytes: Bytes) {
        // A concurrent miss can record a probation marker while a batch
        // copies bytes. It must not outlive the new resident's eviction.
        if let Some(p) = &mut self.probation
            && let Some(slot) = p.index.remove(&key)
        {
            p.slots[slot] = None;
        }
        while self.used + bytes.len() > self.capacity || self.vacant.is_empty() {
            self.evict();
        }
        let slot = self.vacant.pop().unwrap();
        self.used += bytes.len();
        self.slots[slot] = Some(Entry {
            key,
            bytes,
            referenced: false,
        });
        self.index.insert(key, slot);
        self.occupied.push_back(slot);
    }

    fn evict(&mut self) {
        loop {
            // Scan only residents. Byte pressure can leave all but one
            // slot vacant even when every insertion requires eviction.
            let slot = self
                .occupied
                .pop_front()
                .expect("eviction needs a resident");
            let entry = self.slots[slot].as_mut().expect("resident slot");
            if std::mem::take(&mut entry.referenced) {
                self.occupied.push_back(slot);
                continue;
            }
            self.used -= entry.bytes.len();
            self.index.remove(&entry.key);
            self.slots[slot] = None;
            self.vacant.push(slot);
            if let Some(counts) = &mut self.counts {
                counts.evictions = counts.evictions.saturating_add(1);
            }
            return;
        }
    }
}

pub(super) fn frames(bytes: Bytes, range: &ReadRange) -> BoxStream<ReadResponse> {
    let mut bytes = bytes.slice(range.start as usize..range.end as usize);
    Box::pin(tokio_stream::iter(std::iter::from_fn(move || {
        (!bytes.is_empty()).then(|| {
            Ok(ReadResponse {
                data: bytes.split_to(bytes.len().min(FRAME)),
            })
        })
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::{poll_fn, ready},
        task::Poll,
        time::Duration,
    };
    use tokio::sync::oneshot;

    fn range(id: u32, size: usize) -> ReadRange {
        let (key, size) = key(id, size);
        ReadRange {
            key,
            size,
            start: 0,
            end: size,
        }
    }

    async fn park(future: Pin<&mut impl Future>) {
        let mut future = future;
        poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }

    #[tokio::test]
    async fn coalesced_waiter_resumes_the_same_owner_future_after_driver_cancellation() {
        let cache = Cache::configured(1024, Admission::SecondHit, true)
            .unwrap()
            .unwrap();
        let range = range(1, 3);
        let deadline = Instant::now() + Duration::from_secs(5);
        let (release, gate) = oneshot::channel();
        let mut driver =
            Box::pin(cache.coalesce(&range, deadline, |_| async { gate.await.unwrap() }));
        park(driver.as_mut()).await;
        let mut waiter = Box::pin(cache.coalesce(&range, deadline, |_| async {
            panic!("waiter started another owner fill");
        }));
        park(waiter.as_mut()).await;
        drop(driver);
        assert!(release.send(Ok(Bytes::from_static(b"abc"))).is_ok());
        assert_eq!(waiter.await.unwrap(), b"abc"[..]);
        assert!(cache.0.lock().unwrap().flights.is_empty());
    }

    #[tokio::test]
    async fn coalescing_distinguishes_active_and_prepared_owner_pairs() {
        let cache = Cache::configured(1024, Admission::SecondHit, true)
            .unwrap()
            .unwrap();
        let range = range(1, 3);
        let deadline = Instant::now() + Duration::from_secs(5);
        let pin = hyper::header::HeaderValue::from_static;
        let path = |pins: &[&'static str]| std::array::from_fn(|i| pins.get(i).map(|p| pin(p)));
        let base = path(&["old"]);
        let prepared = path(&["old", "new"]);
        let active = path(&["new", "old"]);
        let (release, gate) = oneshot::channel();
        let mut first = Box::pin(
            cache.coalesce_from(&range, deadline, base, |_| async { gate.await.unwrap() }),
        );
        park(first.as_mut()).await;
        let (finish, pending) = oneshot::channel();
        let mut second = Box::pin(cache.coalesce_from(
            &range,
            deadline,
            prepared.clone(),
            |_| async { pending.await.unwrap() },
        ));
        park(second.as_mut()).await;
        assert_eq!(cache.0.lock().unwrap().flights.len(), 2);
        release.send(Err(Status::not_found("old owner"))).unwrap();
        assert_eq!(first.await.unwrap_err().code(), tonic::Code::NotFound);
        // Completing the first view must not detach the second one.
        let mut joined = Box::pin(cache.coalesce_from(&range, deadline, prepared, |_| async {
            panic!("duplicate prepared read")
        }));
        park(joined.as_mut()).await;
        let fresh = cache.coalesce_from(&range, deadline, active, |_| {
            ready(Ok(Bytes::from_static(b"new")))
        });
        assert_eq!(fresh.await.unwrap(), b"new"[..]);
        finish
            .send(Err(Status::unavailable("held source")))
            .unwrap();
        assert_eq!(second.await.unwrap_err().code(), tonic::Code::Unavailable);
        assert_eq!(joined.await.unwrap_err().code(), tonic::Code::Unavailable);
        assert!(cache.0.lock().unwrap().flights.is_empty());
    }

    #[tokio::test]
    async fn coalescing_keys_include_the_last_historical_pin() {
        let cache = Cache::configured(1024, Admission::FirstHit, true)
            .unwrap()
            .unwrap();
        let range = ReadRange {
            key: Sha256::digest(b"abc").into(),
            ..range(1, 3)
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        let path = |oldest| {
            let pins = ["primary", "intermediate", oldest];
            std::array::from_fn(|i| {
                pins.get(i)
                    .map(|pin| hyper::header::HeaderValue::from_static(pin))
            })
        };
        let (release, gate) = oneshot::channel();
        let stale = cache.clone();
        let mut pending =
            Box::pin(
                cache.coalesce_from(&range, deadline, path("old"), |range| async move {
                    stale
                        .fill_verified(&range, deadline, async { gate.await.unwrap() })
                        .await
                }),
            );
        park(pending.as_mut()).await;
        let replacement = cache.clone();
        assert_eq!(
            cache
                .coalesce_from(&range, deadline, path("replacement"), |range| async move {
                    replacement
                        .fill_verified(&range, deadline, ready(Ok(b"abc".to_vec())))
                        .await
                })
                .await
                .unwrap(),
            b"abc"[..]
        );
        release
            .send(Err(Status::data_loss("old proof failed")))
            .unwrap();
        assert_eq!(pending.await.unwrap_err().code(), tonic::Code::DataLoss);
        assert_eq!(cache.lookup((range.key, range.size)).unwrap(), b"abc"[..]);
        assert!(cache.0.lock().unwrap().flights.is_empty());
    }

    #[tokio::test]
    async fn coalesced_error_reaches_existing_waiters_and_does_not_stick() {
        let cache = Cache::configured(1024, Admission::FirstHit, true)
            .unwrap()
            .unwrap();
        let range = range(1, 3);
        let deadline = Instant::now() + Duration::from_secs(5);
        let (release, gate) = oneshot::channel();
        let mut first =
            Box::pin(cache.coalesce(&range, deadline, |_| async { gate.await.unwrap() }));
        park(first.as_mut()).await;
        let mut joined = Box::pin(cache.coalesce(&range, deadline, |_| async {
            panic!("joined read dispatched");
        }));
        park(joined.as_mut()).await;
        assert!(release.send(Err(Status::data_loss("fixture"))).is_ok());
        assert_eq!(first.await.unwrap_err().code(), tonic::Code::DataLoss);
        let retry = cache.coalesce(&range, deadline, |_| ready(Ok(Bytes::from_static(b"abc"))));
        assert_eq!(retry.await.unwrap(), b"abc"[..]);
        assert_eq!(joined.await.unwrap_err().code(), tonic::Code::DataLoss);
    }

    #[tokio::test]
    async fn coalesced_flight_keys_are_bounded_and_last_cancel_drops_the_source() {
        let cache = Cache::configured(1024, Admission::FirstHit, true)
            .unwrap()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let ranges: Vec<_> = (0..=MAX_FLIGHTS as u32).map(|id| range(id, 3)).collect();
        let mut active = Vec::new();
        let mut releases = Vec::new();
        for range in &ranges[..MAX_FLIGHTS] {
            let (release, gate) = oneshot::channel();
            let mut flight =
                Box::pin(cache.coalesce(range, deadline, |_| async { gate.await.unwrap() }));
            park(flight.as_mut()).await;
            releases.push(release);
            active.push(flight);
        }
        let excess = &ranges[MAX_FLIGHTS];
        let denied = cache
            .coalesce(excess, deadline, |_| ready(Ok(Bytes::new())))
            .await;
        assert_eq!(denied.unwrap_err().code(), tonic::Code::ResourceExhausted);
        drop(active.pop());
        assert!(releases.pop().unwrap().is_closed());
        assert_eq!(
            cache
                .coalesce(excess, deadline, |_| ready(Ok(Bytes::from_static(b"abc"))))
                .await
                .unwrap(),
            b"abc"[..]
        );
    }

    fn add(clock: &mut Clock, id: u32, bytes: &'static [u8]) -> Bytes {
        clock.insert(key(id, bytes.len()), Bytes::from_static(bytes))
    }

    fn key(id: u32, size: usize) -> Key {
        let mut hash = [0; 32];
        hash[..4].copy_from_slice(&id.to_le_bytes());
        (hash, size as u64)
    }

    #[test]
    fn second_chance_preserves_a_hit_and_clears_its_reference() {
        let mut clock = Clock::new(3, 3);
        for id in 0..3 {
            add(&mut clock, id, b"x");
        }
        assert!(clock.get(key(0, 1)).is_some());
        add(&mut clock, 3, b"d");
        assert!(!clock.index.contains_key(&key(1, 1)));
        assert!(clock.index.contains_key(&key(0, 1)));
        add(&mut clock, 4, b"e");
        add(&mut clock, 5, b"f");
        assert!(!clock.index.contains_key(&key(0, 1)));
    }

    #[test]
    fn empty_entries_count_toward_the_key_ceiling() {
        let mut clock = Clock::new(1, SLOTS);
        for id in 0..=SLOTS as u32 {
            add(&mut clock, id, b"");
        }
        assert_eq!(clock.used, 0);
        assert_eq!(clock.index.len(), SLOTS);
        assert!(clock.get(key(0, 0)).is_none());
        assert!(clock.get(key(SLOTS as u32, 0)).is_some());
    }

    #[test]
    fn byte_pressure_can_evict_multiple_entries_while_readers_hold_them() {
        let mut clock = Clock::new(4, 4);
        clock.counts = Some(Counts::default());
        let pinned = add(&mut clock, 0, b"ab");
        add(&mut clock, 1, b"cd");
        let bytes = add(&mut clock, 2, b"efg");
        assert_eq!(clock.used, 3);
        assert_eq!(clock.index.len(), 1);
        assert_eq!(pinned, b"ab"[..]);
        assert!(clock.get(key(2, 2)).is_none());
        let duplicate = clock.insert(key(2, 3), Bytes::copy_from_slice(b"efg"));
        assert_eq!(duplicate.as_ptr(), bytes.as_ptr());
        assert_eq!(clock.counts.unwrap().evictions, 2);
    }

    #[test]
    fn metrics_snapshot_skips_a_busy_clock() {
        let cache = Cache::configured(1, Admission::FirstHit, true)
            .unwrap()
            .unwrap();
        let busy = cache.0.lock().unwrap();
        let mut output = String::new();
        assert_eq!(
            super::super::ram_metrics::render(Some(&cache), &mut output),
            Err(hyper::StatusCode::SERVICE_UNAVAILABLE)
        );
        assert!(output.is_empty());
        drop(busy);
        assert_eq!(cache.snapshot().unwrap().resident_keys, 0);
    }

    #[tokio::test]
    async fn stalled_hits_release_distinct_evicted_allocations_at_deadline() {
        use crate::bytestream::timed;
        use std::time::Duration;
        use tokio::sync::Semaphore;
        use tokio_stream::StreamExt;

        let size = FRAME + 1;
        let mut clock = Clock::new(size, 1);
        let permits = Arc::new(Semaphore::new(4));
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut readers = Vec::new();
        let mut owners = Vec::new();
        for id in 0..4 {
            let key = key(id, size);
            let backing: Arc<[u8]> = vec![id as u8; size].into();
            owners.push(Arc::downgrade(&backing));
            clock.insert(key, Bytes::from_owner(backing));
            let range = ReadRange {
                key: key.0,
                size: key.1,
                start: 0,
                end: key.1,
            };
            let mut reader = timed(
                frames(clock.get(key).unwrap(), &range),
                permits.clone().try_acquire_owned().unwrap(),
                deadline,
            );
            let prefix = reader.next().await.unwrap().unwrap().data;
            assert_eq!(prefix.len(), FRAME);
            assert!(prefix.iter().all(|&byte| byte == id as u8));
            readers.push(reader);
        }
        add(&mut clock, 4, b"replacement");
        assert!(owners.iter().all(|owner| owner.upgrade().is_some()));
        assert_eq!(permits.available_permits(), 0);

        let _recovered = tokio::time::timeout(Duration::from_secs(4), permits.acquire_many(4))
            .await
            .expect("stalled readers retained transfer permits")
            .unwrap();
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
        for mut reader in readers {
            assert_eq!(
                reader.next().await.unwrap().unwrap_err().code(),
                tonic::Code::DeadlineExceeded
            );
        }
    }

    #[test]
    fn sparse_turnover_keeps_only_residents_on_the_clock() {
        let mut clock = Clock::new(1, SLOTS);
        for id in 0..10000 {
            add(&mut clock, id, b"x");
            assert!(clock.get(key(id, 1)).is_some());
            assert_eq!(clock.occupied.len(), 1);
            assert_eq!(clock.vacant.len(), SLOTS - 1);
        }
    }

    #[test]
    fn only_complete_objects_within_both_byte_limits_can_fill() {
        assert!(
            Cache::configured(0, Admission::SecondHit, true)
                .unwrap()
                .is_none()
        );
        assert!(Cache::configured(MAX_CAPACITY + 1, Admission::FirstHit, false).is_err());
        let cache = Cache::configured(MAX_CAPACITY, Admission::FirstHit, false)
            .unwrap()
            .unwrap();
        let mut range = ReadRange {
            key: [0; 32],
            size: MAX_OBJECT + 1,
            start: 0,
            end: MAX_OBJECT + 1,
        };
        assert!(!cache.can_fill(&range));
        range.size -= 1;
        range.end -= 1;
        assert!(cache.can_fill(&range));
        assert!(
            !Cache::configured(1, Admission::FirstHit, false)
                .unwrap()
                .unwrap()
                .can_fill(&range)
        );
        range.start = 1;
        assert!(!cache.can_fill(&range));
        range.start = 0;
        range.end -= 1;
        assert!(!cache.can_fill(&range));
    }

    #[test]
    fn probation_bounds_recent_observations_and_matches_digest_and_size() {
        let mut probation = Probation::new();
        for id in 0..=PROBATION_SLOTS as u32 {
            assert!(!probation.admit(key(id, 1)));
        }
        assert_eq!(probation.index.len(), PROBATION_SLOTS);
        assert!(!probation.admit(key(0, 1)));
        assert!(!probation.admit(key(2, 2)));
        // The insertion at the old slot for key 2 removed the size-1
        // observation. The size-2 observation is independently eligible.
        assert!(probation.admit(key(2, 2)));
        assert!(!probation.admit(key(2, 1)));
    }

    #[test]
    fn promoted_slot_cannot_expire_a_new_observation_of_the_same_key() {
        let mut probation = Probation::new();
        let candidate = key(0, 1);
        assert!(!probation.admit(candidate));
        assert!(probation.admit(candidate));
        assert!(!probation.admit(candidate));
        for id in 1..PROBATION_SLOTS as u32 {
            assert!(!probation.admit(key(id, 1)));
        }
        // The last observation wrapped into the original slot (zero).
        assert!(probation.admit(candidate));
    }

    #[test]
    fn second_hit_uses_the_resident_clock_and_requires_requalification_after_eviction() {
        let cache = Cache::configured(1, Admission::SecondHit, false)
            .unwrap()
            .unwrap();
        let clock = &mut *cache.0.lock().unwrap();
        assert_eq!(add(clock, 0, b"a"), b"a"[..]);
        assert!(clock.get(key(0, 1)).is_none());
        add(clock, 0, b"a");
        assert!(clock.get(key(0, 1)).is_some());
        add(clock, 1, b"b");
        assert!(clock.get(key(1, 1)).is_none());
        assert!(clock.get(key(0, 1)).is_some());
        add(clock, 1, b"b");
        assert!(clock.get(key(0, 1)).is_none());
        assert!(clock.get(key(1, 1)).is_some());
        add(clock, 0, b"a");
        assert!(clock.get(key(0, 1)).is_none());
        assert!(clock.get(key(1, 1)).is_some());
        add(clock, 0, b"a");
        assert!(clock.get(key(0, 1)).is_some());
        assert!(clock.get(key(1, 1)).is_none());
    }
}
