//! A fallback singleton's receipt must not wait for the next singleton.
//!
//! In tests, call before_singleton immediately before Store::put_input and
//! before_follower_wait immediately before the queue's condvar wait.
use super::{Backend, BatchInput, Job, Kind, Queue, Reply};
use crate::{Store, cas_dir::Dir};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    fs,
    sync::{Arc, Mutex, RwLock, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

const WAIT: Duration = Duration::from_secs(5);
const CAPACITY: u64 = 4096;
const FIRST: &[u8] = b"first independent admission";
const SECOND: &[u8] = b"second independent admission";

struct Gate {
    key: [u8; 32],
    entered: mpsc::Sender<()>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

struct Hooks {
    gate: Arc<Gate>,
    parked: Option<mpsc::Sender<()>>,
}

thread_local! {
    static HOOKS: RefCell<Option<Hooks>> = const { RefCell::new(None) };
}

pub(super) fn before_singleton(input: &BatchInput) {
    let gate = HOOKS.with_borrow(|installed| {
        installed
            .as_ref()
            .filter(|hooks| hooks.gate.key == input.as_pair().0)
            .map(|hooks| hooks.gate.clone())
    });
    if let Some(gate) = gate {
        let release = gate
            .release
            .lock()
            .unwrap()
            .take()
            .expect("second admission ran twice");
        gate.entered.send(()).unwrap();
        release
            .recv_timeout(WAIT * 2)
            .expect("release second singleton");
    }
}

pub(super) fn before_follower_wait() {
    HOOKS.with_borrow_mut(|installed| {
        if let Some(parked) = installed.as_mut().and_then(|hooks| hooks.parked.take()) {
            parked.send(()).unwrap();
        }
    });
}

struct Waiter {
    result: mpsc::Receiver<Reply>,
    task: JoinHandle<()>,
}

fn start_waiter(
    queue: Arc<Queue>,
    store: Arc<RwLock<Backend>>,
    dir: Arc<Dir>,
    mut answer: oneshot::Receiver<Reply>,
    hooks: Hooks,
) -> Waiter {
    let (send, result) = mpsc::channel();
    let task = thread::spawn(move || {
        let _dir = dir;
        HOOKS.set(Some(hooks));
        let _ = send.send(queue.wait(&store, &mut answer));
    });
    Waiter { result, task }
}

fn enqueue(queue: &Queue, data: &[u8]) -> (oneshot::Receiver<()>, oneshot::Receiver<Reply>) {
    let mut input = BatchInput::new(Sha256::digest(data).into(), data.to_vec());
    input.prevalidate();
    let (cancel, alive) = oneshot::channel();
    let (notify, answer) = oneshot::channel();
    queue.pending.lock().unwrap().jobs.push_back(Job {
        kind: Kind::Stream,
        enqueued: None,
        items: vec![input],
        cancel,
        notify,
    });
    (alive, answer)
}

fn check_receipt(reply: Reply) {
    assert!(matches!(
        reply.expect("singleton admission").as_slice(),
        [Ok(())]
    ));
}

fn check_fallback(first_dispatches: bool) {
    let dir = Arc::new(Dir::new());
    let mut owner = Store::open(&dir.0, CAPACITY, 4, 4).unwrap();
    // Tracked ownership forces independent admissions even though both
    // inputs are fresh, valid and fit every quota.
    owner.enable_ownership().unwrap();
    let store = Arc::new(RwLock::new(Backend::from(owner)));
    let queue = Arc::new(Queue::default());
    let (_first_alive, first) = enqueue(&queue, FIRST);
    let (_second_alive, second) = enqueue(&queue, SECOND);
    let (entered, at_second) = mpsc::channel();
    let (release, release_second) = mpsc::channel();
    let gate = Arc::new(Gate {
        key: Sha256::digest(SECOND).into(),
        entered,
        release: Mutex::new(Some(release_second)),
    });
    let (dispatcher, follower) = if first_dispatches {
        (first, second)
    } else {
        (second, first)
    };

    // Keep the elected caller out of storage until the other caller has
    // observed the election and reached the condvar wait with its lock held.
    let hold = store.read().unwrap();
    let dispatcher = start_waiter(
        queue.clone(),
        store.clone(),
        dir.clone(),
        dispatcher,
        Hooks {
            gate: gate.clone(),
            parked: None,
        },
    );
    let deadline = Instant::now() + WAIT;
    while !queue.pending.lock().unwrap().draining {
        assert!(Instant::now() < deadline, "dispatcher was not elected");
        thread::yield_now();
    }
    let (parked, at_wait) = mpsc::channel();
    let follower = start_waiter(
        queue.clone(),
        store.clone(),
        dir.clone(),
        follower,
        Hooks {
            gate,
            parked: Some(parked),
        },
    );
    at_wait
        .recv_timeout(WAIT)
        .expect("follower did not observe the election");
    drop(hold);

    let (first, second) = if first_dispatches {
        (dispatcher, follower)
    } else {
        (follower, dispatcher)
    };
    at_second
        .recv_timeout(WAIT)
        .expect("second singleton did not enter storage");
    let before_second = fs::read(dir.0.join("payload.v1.seg"));
    let early = first.result.recv_timeout(WAIT);
    let second_pending = matches!(second.result.try_recv(), Err(mpsc::TryRecvError::Empty));
    release.send(()).unwrap();

    let (returned_under_gate, first_reply) = match early {
        Ok(reply) => (true, reply),
        Err(_) => (
            false,
            first
                .result
                .recv_timeout(WAIT)
                .expect("first receipt after release"),
        ),
    };
    let second_reply = second
        .result
        .recv_timeout(WAIT)
        .expect("second receipt after release");
    first.task.join().unwrap();
    second.task.join().unwrap();
    assert_eq!(queue.stream_groups(), 0);
    assert!(queue.pending.lock().unwrap().jobs.is_empty());
    drop(store);

    let reopened = Store::open_existing(&dir.0, CAPACITY, 4, 4).unwrap();
    for data in [FIRST, SECOND] {
        assert_eq!(
            reopened
                .get(Sha256::digest(data).into(), data.len() as u64)
                .unwrap()
                .as_deref(),
            Some(data)
        );
    }
    assert_eq!(before_second.unwrap(), FIRST);
    assert!(second_pending, "second receipt escaped its storage gate");
    check_receipt(first_reply);
    check_receipt(second_reply);
    assert!(
        returned_under_gate,
        "first receipt waited for the second singleton"
    );
}

#[test]
fn fallback_first_dispatcher_returns_before_second_admission_finishes() {
    check_fallback(true);
}

#[test]
fn fallback_first_follower_returns_before_second_admission_finishes() {
    check_fallback(false);
}

#[test]
fn fallback_suffix_keeps_independent_turns_after_cancellation_and_new_arrival() {
    let dir = Dir::new();
    let mut owner = Store::open(&dir.0, CAPACITY, 8, 8).unwrap();
    owner.put(Sha256::digest(FIRST).into(), FIRST).unwrap();
    let store = RwLock::new(Backend::from(owner));
    let queue = Queue::default();
    let abandoned = b"cancelled while the suffix is in the FIFO";
    let last = b"last caller in the original fallback";
    let newcomer = b"submitted after fallback selection";
    let (_first_alive, mut first_reply) = enqueue(&queue, FIRST);
    let (cancel, mut cancel_reply) = enqueue(&queue, abandoned);
    let (_second_alive, mut second_reply) = enqueue(&queue, SECOND);
    let (_last_alive, mut last_reply) = enqueue(&queue, last);

    // The resident first item prevents grouping this prefix. Once it has
    // replied, the still-fresh suffix would pass a second group check.
    let prefix = queue.pending.lock().unwrap().jobs.drain(..).collect();
    queue.dispatch(&mut store.write().unwrap(), prefix);
    check_receipt(first_reply.try_recv().expect("first fallback receipt"));
    assert_eq!(queue.stream_groups(), 0);
    drop(cancel);
    let (_newcomer_alive, mut newcomer_reply) = enqueue(&queue, newcomer);

    check_receipt(queue.wait(&store, &mut second_reply));
    assert_eq!(
        cancel_reply.try_recv().unwrap().unwrap_err().code(),
        tonic::Code::Cancelled
    );
    for reply in [&mut last_reply, &mut newcomer_reply] {
        assert!(matches!(
            reply.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    assert_eq!(queue.stream_groups(), 0);
    check_receipt(queue.wait(&store, &mut last_reply));
    assert!(matches!(
        newcomer_reply.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    check_receipt(queue.wait(&store, &mut newcomer_reply));
    drop(store);

    let reopened = Store::open_existing(&dir.0, CAPACITY, 8, 8).unwrap();
    for data in [FIRST, SECOND, last, newcomer] {
        assert_eq!(
            reopened
                .get(Sha256::digest(data).into(), data.len() as u64)
                .unwrap()
                .as_deref(),
            Some(data)
        );
    }
    assert!(
        reopened
            .get(Sha256::digest(abandoned).into(), abandoned.len() as u64)
            .unwrap()
            .is_none()
    );
}
