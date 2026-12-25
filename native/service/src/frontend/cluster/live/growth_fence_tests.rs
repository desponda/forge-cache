use super::{Cluster, Receipt, rotation};
use crate::{
    Backend, Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Authority, Placement},
        spool_lease::SpoolLease,
    },
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::{
    future::Future,
    io::ErrorKind,
    pin::pin,
    sync::Arc,
    task::{Context, Waker},
    time::Duration,
};
use tokio::time::timeout;

type Ticket = ([u8; 32], u64);
const OLD: Receipt = (1, [11; 32]);
const NEXT: Receipt = (2, [12; 32]);
const OLD_TICKET: Ticket = ([21; 32], LARGE_OBJECT_LIMIT as u64);
const CURRENT_TICKET: Ticket = ([22; 32], LARGE_OBJECT_LIMIT as u64 - 1);
const DEADLINE: Duration = Duration::from_secs(5);

struct Fixture {
    old: Cluster,
    cache: Cache,
    _dir: Dir,
}

impl Fixture {
    fn new() -> Self {
        let dir = Dir::new();
        let scratch = dir.0.join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let spool = SpoolLease::open(&scratch, 2, 2 * LARGE_OBJECT_LIMIT as u64).unwrap();
        let mut store = Store::open_large_authority(&dir.0, 1024, 4, 8, false).unwrap();
        store.accept_placement(OLD.0, OLD.1).unwrap();
        let cache = Cache::new(store);
        let old = Cluster {
            staging: None,
            shards: Arc::default(),
            actions: Authority::Local(cache.clone()),
            debt: None,
            ledger_generation: Some(OLD.0),
            tolerate_one: true,
            early_fallback: false,
            local_verify: false,
            spool: Some(spool),
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        Self {
            old,
            cache,
            _dir: dir,
        }
    }

    fn with_store<T>(&self, f: impl FnOnce(&mut Store) -> T) -> T {
        let mut lock = self.cache.store.write().unwrap();
        let Backend::Standard(store) = &mut *lock else {
            panic!("the large authority uses the standard action index");
        };
        f(store)
    }

    fn ledger(&self) -> (Option<Receipt>, Vec<Ticket>) {
        self.with_store(|store| {
            (
                store.placement_receipt().unwrap(),
                store.pending_repairs(None).unwrap(),
            )
        })
    }
}

#[tokio::test]
async fn submitted_old_writer_cannot_queue_after_committed_cutover() {
    let f = Fixture::new();
    let mut stale = pin!(f.old.record(vec![OLD_TICKET]));
    f.with_store(|store| {
        let permits = f.cache.slots.available_permits();
        // Start the real Cache::run job while publication owns the store
        // lock. It can take a worker slot but cannot read the receipt yet.
        let mut cx = Context::from_waker(Waker::noop());
        assert!(stale.as_mut().poll(&mut cx).is_pending());
        assert_eq!(f.cache.slots.available_permits(), permits - 1);

        let freeze = store.freeze_empty_repairs().unwrap();
        store.prepare_placement(OLD, NEXT).unwrap();
        store.resume_placement(NEXT.0, NEXT.1).unwrap();
        drop(freeze);
        // Seed a current obligation before letting the queued task acquire
        // the lock. A stale insertion must leave this exact row alone.
        store.queue_repairs(&[CURRENT_TICKET]).unwrap();
    });
    timeout(DEADLINE, stale).await.unwrap().unwrap_err();
    assert_eq!(f.ledger(), (Some(NEXT), vec![CURRENT_TICKET]));

    let active = Cluster {
        ledger_generation: Some(NEXT.0),
        placement: Arc::new(Placement::initial(1).unwrap().append(2).unwrap()),
        rotation: Arc::new(rotation::Rotation::new(2)),
        ..f.old.clone()
    };
    timeout(DEADLINE, active.record(vec![OLD_TICKET]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.ledger(), (Some(NEXT), vec![OLD_TICKET, CURRENT_TICKET]));
}

#[tokio::test]
async fn first_ticket_excludes_freeze_and_freeze_excludes_current_writers() {
    let f = Fixture::new();
    timeout(DEADLINE, f.old.record(vec![OLD_TICKET]))
        .await
        .unwrap()
        .unwrap();
    f.with_store(|store| {
        assert_eq!(
            store.freeze_empty_repairs().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
    });
    assert_eq!(f.ledger(), (Some(OLD), vec![OLD_TICKET]));

    let freeze = f.with_store(|store| {
        store.complete_repair(OLD_TICKET.0, OLD_TICKET.1).unwrap();
        store.freeze_empty_repairs().unwrap()
    });
    timeout(DEADLINE, f.old.record(vec![CURRENT_TICKET]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(f.ledger(), (Some(OLD), vec![]));

    // Rollback reopens admission for the original exact generation.
    drop(freeze);
    timeout(DEADLINE, f.old.record(vec![CURRENT_TICKET]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.ledger(), (Some(OLD), vec![CURRENT_TICKET]));
}
