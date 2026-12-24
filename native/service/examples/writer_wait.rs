//! Linux writer wait v1. Fresh private store per trial, one JSON line per trial.
//! Readers run continuously. Never force a read between two writer acquisitions.
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

use forge_service::store::Store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env,
    ops::{Deref, DerefMut},
    sync::{RwLock, mpsc},
    thread,
    time::{Duration, Instant},
};

const SIZE: u64 = 256 << 10;
const CYCLES: usize = 128;
const CAP: Duration = Duration::from_secs(30);
const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 4],
    [1, 4, 0],
    [4, 0, 1],
    [4, 1, 0],
    [1, 0, 4],
    [0, 4, 1],
];

struct Blob {
    key: [u8; 32],
    data: Vec<u8>,
}

impl Blob {
    fn get(&self, db: &Store) -> Vec<u8> {
        db.get(self.key, SIZE).unwrap().expect("unexpected miss")
    }
}

struct Fixture {
    survivor: Blob,
    tails: [Blob; 2],
}

impl Fixture {
    fn new() -> Self {
        let [survivor, old, new] = [1, 2, 3].map(|byte| {
            let data = vec![byte; SIZE as usize];
            Blob {
                key: Sha256::digest(&data).into(),
                data,
            }
        });
        // Independently generated digest of the three binary SHA-256 keys.
        let keys = [survivor.key, old.key, new.key];
        assert_eq!(
            format!("{:x}", Sha256::digest(keys.as_flattened())),
            "d8bde3fe7c1ea79ebeace895c1d03b43f4aa3e9d32b03d009bcb52d4075c7a62"
        );
        Self {
            survivor,
            tails: [old, new],
        }
    }

    fn observe(&self, state: &impl TrialLock) -> usize {
        let guard = state.shared();
        let generation = guard.generation;
        let active = &self.tails[generation % 2];
        let retired = &self.tails[1 - generation % 2];
        let current = active.get(&guard.db);
        let stale = guard.db.get(retired.key, SIZE).unwrap();
        let stable = self.survivor.get(&guard.db);
        drop(guard);
        // Compare owned bytes outside the lock, even if another cycle has begun.
        assert!(stale.is_none());
        assert!(current == active.data);
        assert!(stable == self.survivor.data);
        generation
    }
}

// Publish the expected generation under the same guard as the replacement.
struct State {
    db: Store,
    generation: usize,
}

// Both implementations use blocking calls on dedicated OS threads. Static
// dispatch keeps the same critical section and timestamp boundaries.
trait TrialLock: Sync + From<State> {
    const NAME: &'static str;
    fn shared(&self) -> impl Deref<Target = State> + '_;
    fn exclusive(&self) -> impl DerefMut<Target = State> + '_;
}

impl TrialLock for RwLock<State> {
    const NAME: &'static str = "std";

    fn shared(&self) -> impl Deref<Target = State> + '_ {
        self.read().unwrap()
    }

    fn exclusive(&self) -> impl DerefMut<Target = State> + '_ {
        self.write().unwrap()
    }
}

impl TrialLock for tokio::sync::RwLock<State> {
    const NAME: &'static str = "tokio";

    fn shared(&self) -> impl Deref<Target = State> + '_ {
        self.blocking_read()
    }

    fn exclusive(&self) -> impl DerefMut<Target = State> + '_ {
        self.blocking_write()
    }
}

#[derive(Default)]
struct Reads {
    old: u64,
    new: u64,
    generations: u128,
}

fn reader(
    state: &impl TrialLock,
    fixture: &Fixture,
    ready: mpsc::SyncSender<()>,
    deadline: Instant,
) -> Reads {
    assert_eq!(fixture.observe(state), 0);
    ready.send(()).unwrap();
    drop(ready);
    let mut counts = Reads::default();
    while Instant::now() < deadline {
        match fixture.observe(state) {
            // Exclude all pre-first-write and post-last-write observations.
            0 => continue,
            CYCLES => break,
            generation => {
                counts.generations |= 1u128 << generation;
                if generation.is_multiple_of(2) {
                    counts.old += 1;
                } else {
                    counts.new += 1;
                }
            }
        }
    }
    counts
}

fn distribution(samples: &[u64]) -> Value {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let q = |pct: usize| sorted[(samples.len() * pct).div_ceil(100) - 1];
    json!({"samples":samples,"p50":q(50),"p95":q(95),"p99":q(99),"max":q(100)})
}

fn trial<L: TrialLock>(
    fixture: &Fixture,
    round: usize,
    readers: usize,
    pause: Duration,
    paired: bool,
) {
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, 2 * SIZE, 2, 2).unwrap();
    let mut db = open();
    for blob in [&fixture.survivor, &fixture.tails[0]] {
        db.put(blob.key, &blob.data).unwrap();
    }
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    let state = L::from(State { db, generation: 0 });
    assert_eq!(fixture.observe(&state), 0);
    let mut wait = Vec::with_capacity(CYCLES);
    let mut hold = Vec::with_capacity(CYCLES);
    let (elapsed, timeout, counts) = thread::scope(|scope| {
        let deadline = Instant::now() + CAP;
        let (tx, rx) = mpsc::sync_channel(readers);
        let mut workers = Vec::with_capacity(readers);
        for _ in 0..readers {
            let ready = tx.clone();
            let shared = &state;
            workers.push(scope.spawn(move || reader(shared, fixture, ready, deadline)));
        }
        drop(tx);
        // No reader waits on another. A panic closes its sender rather than
        // leaving the writer permanently blocked at a startup barrier.
        for _ in 0..readers {
            rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("reader failed or timed out during warmup");
        }
        let started = Instant::now();
        for cycle in 1..=CYCLES {
            let old = &fixture.tails[(cycle - 1) % 2];
            let new = &fixture.tails[cycle % 2];
            let requested = Instant::now();
            let mut guard = state.exclusive();
            let acquired = Instant::now();
            let freed = guard.db.evict_tail(old.key, SIZE).unwrap();
            assert_eq!(freed, Some(SIZE));
            guard.db.put(new.key, &new.data).unwrap();
            guard.generation = cycle;
            // Stop before unlock. Scheduling successors and recording samples
            // are outside the hold measurement.
            let held = acquired.elapsed();
            drop(guard);
            wait.push(acquired.duration_since(requested).as_nanos() as u64);
            hold.push(held.as_nanos() as u64);
            if cycle < CYCLES && !pause.is_zero() {
                thread::sleep(pause);
            }
        }
        let finished = Instant::now();
        let counts: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        (
            finished.duration_since(started),
            finished >= deadline,
            counts,
        )
    });
    drop(state);
    let reopened = RwLock::new(State {
        db: open(),
        generation: CYCLES,
    });
    assert_eq!(fixture.observe(&reopened), CYCLES);
    let audit = reopened.into_inner().unwrap().db.audit(None).unwrap();
    assert_eq!((audit.parts, audit.end, audit.actions), (2, 2 * SIZE, 0));
    let insufficient = readers > 0
        && (counts.iter().all(|r| r.old == 0)
            || counts.iter().all(|r| r.new == 0)
            || counts.iter().any(|r| r.generations == 0));
    let reads: Vec<_> = counts.iter().map(|r| json!({
        "old":r.old, "new":r.new, "survivor":r.old + r.new, "generations":r.generations.count_ones()
    })).collect();
    let mut row = json!({
        "version":if paired { 2 } else { 1 }, "pause_us":pause.as_micros() as u64, "round":round, "readers":readers, "cycles":CYCLES, "bytes":SIZE,
        "timeout":timeout, "insufficient":insufficient, "elapsed_ns":elapsed.as_nanos() as u64,
        "wait_ns":distribution(&wait), "hold_ns":distribution(&hold),
        "reads":reads, "verified_reopen":true
    });
    if paired {
        row["lock"] = json!(L::NAME);
    }
    println!("{row}");
}

fn main() {
    let rounds: usize = env::args().nth(1).map_or(1, |s| s.parse().unwrap());
    assert!((1..=ORDERS.len()).contains(&rounds));
    let pause = match env::args().nth(2).as_deref() {
        None | Some("continuous") => Duration::ZERO,
        Some("paced") => Duration::from_millis(1),
        _ => panic!("expected continuous or paced"),
    };
    let paired = match env::args().nth(3).as_deref() {
        None => false,
        Some("paired") => true,
        _ => panic!("expected optional paired"),
    };
    let fixture = Fixture::new();
    for (index, order) in ORDERS[..rounds].iter().enumerate() {
        for &readers in order {
            let standard = || trial::<RwLock<State>>(&fixture, index + 1, readers, pause, paired);
            let queued =
                || trial::<tokio::sync::RwLock<State>>(&fixture, index + 1, readers, pause, true);
            if !paired {
                standard();
            } else if index.is_multiple_of(2) {
                standard();
                queued();
            } else {
                queued();
                standard();
            }
        }
    }
}
