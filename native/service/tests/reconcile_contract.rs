#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

//! Exercise the live reconciliation CLI against an independent three-owner CAS ledger.

#[path = "reconcile_contract/cas.rs"]
mod cas;
#[path = "reconcile_contract/cli.rs"]
mod cli;
// Only the direct-child path is used here. The shared supervisor also supports
// a process-group watchdog for its standalone CLI fixture.
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use cas::{Blob, Cas};
use cli::{Page, reconcile, refused};
use std::{
    fs::{self, File},
    io::Read,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use support::{Service, TestRoot};
use tonic::Code::{self, DataLoss, NotFound, Ok as Hit};

const READY: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(3);
const RUN: Duration = Duration::from_secs(120);
const PAGE: usize = 128;
const ROWS: usize = 132;
const GROUP: usize = 3;
const GENERATION: u64 = 1;
const SEGMENT_LIMIT: u64 = 1 << 20;

struct Fixture {
    root: Arc<TestRoot>,
    deadline: Instant,
}

struct Node {
    dir: PathBuf,
    service: Service,
    cas: Cas,
}

impl Node {
    fn port(&self) -> u16 {
        self.service.ready.address.port()
    }

    fn crash(self) -> PathBuf {
        let Self {
            dir,
            mut service,
            cas,
        } = self;
        drop(cas);
        let exit = service.crash(EXIT).expect("kill and reap fixture service");
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        dir
    }
}

impl Fixture {
    async fn start(&self, dir: PathBuf, mut command: Command, port: u16) -> Node {
        command.env("TOKIO_WORKER_THREADS", "2");
        let service = self
            .root
            .start_until(command, READY, self.deadline)
            .unwrap_or_else(|error| panic!("start {}: {error}", dir.display()));
        if port != 0 {
            assert_eq!(service.ready.address.port(), port);
        }
        assert_eq!(service.ready.inventory, None);
        let cas = Cas::connect(service.ready.address).await;
        Node { dir, service, cas }
    }

    async fn owner(&self, dir: PathBuf, port: u16, reopen: bool) -> Node {
        let mut command = self.root.owner(&dir, port);
        command.env("FORGE_PREFILL_SOURCE", "1");
        if reopen {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        self.start(dir, command, port).await
    }

    async fn router(&self, name: &str, ports: [u16; GROUP]) -> Node {
        let dir = self.root.store(name).unwrap();
        let command = self.root.router(&dir, 0, &[ports]);
        self.start(dir, command, 0).await
    }
}

fn original_copy(row: usize, slot: usize) -> Code {
    if row % GROUP == slot { Hit } else { NotFound }
}

fn logical_bytes(rows: &[&Blob]) -> usize {
    rows.iter().map(|row| row.data.len()).sum()
}

async fn sweep(fixture: &Fixture, router: &Node, cursor: &str) -> Page {
    Page::expect(reconcile(fixture, &router.dir, cursor, PAGE, GENERATION).await)
}

struct Resume {
    first: Page,
    tail: Page,
}

async fn pagination(
    fixture: &Fixture,
    router: &Node,
    owners: &[Node; GROUP],
    items: &[&Blob],
) -> Resume {
    for (slot, owner) in owners.iter().enumerate() {
        let seeded: Vec<_> = items.iter().copied().skip(slot).step_by(GROUP).collect();
        owner.cas.put(&seeded).await;
    }
    for (slot, owner) in owners.iter().enumerate() {
        let original: Vec<_> = (0..ROWS).map(|row| original_copy(row, slot)).collect();
        assert_eq!(owner.cas.copies(items).await, original);
    }

    let (mut first, routed) = tokio::join!(
        sweep(fixture, router, "start"),
        router.cas.copies(&items[..1])
    );
    assert_eq!(routed, [Hit]);
    // Sort independent digest keys while treating the reported cursor as opaque.
    let mut order: Vec<_> = (0..ROWS).collect();
    order.sort_unstable_by_key(|&row| &items[row].digest.hash);
    assert!(
        order
            .windows(2)
            .all(|w| items[w[0]].digest != items[w[1]].digest)
    );
    let tail_rows: Vec<_> = order[PAGE..].iter().map(|&row| items[row]).collect();
    let tail = Page::complete(ROWS - PAGE, 0, logical_bytes(&tail_rows));
    let mut fully_replicated = [false; ROWS];
    for &row in &order[..PAGE] {
        fully_replicated[row] = true;
    }
    assert_eq!(
        (first.scanned, first.verified, first.repaired, first.bytes),
        (
            PAGE,
            PAGE,
            PAGE * (GROUP - 1),
            logical_bytes(items) - tail.bytes
        )
    );
    assert!(!matches!(first.next.as_str(), "start" | "done"));
    let (a, b, c) = tokio::join!(
        owners[0].cas.copies(items),
        owners[1].cas.copies(items),
        owners[2].cas.copies(items)
    );
    for (slot, copies) in [a, b, c].into_iter().enumerate() {
        let expected: Vec<_> = fully_replicated
            .iter()
            .enumerate()
            .map(|(row, complete)| {
                if *complete {
                    Hit
                } else {
                    original_copy(row, slot)
                }
            })
            .collect();
        assert_eq!(copies, expected, "first page copies on owner {slot}");
    }

    for (cursor, limit, generation, reason) in [
        (
            first.next.clone(),
            PAGE,
            GENERATION + 1,
            "reconciliation generation changed",
        ),
        (
            format!("{}!", first.next),
            PAGE,
            GENERATION,
            "invalid SHA-256 digest",
        ),
        (
            first.next.clone(),
            0,
            GENERATION,
            "expected 1..128 inventory rows",
        ),
        (
            first.next.clone(),
            PAGE + 1,
            GENERATION,
            "expected 1..128 inventory rows",
        ),
    ] {
        refused(
            reconcile(fixture, &router.dir, &cursor, limit, generation).await,
            reason,
        );
    }

    assert_eq!(
        sweep(fixture, router, &first.next).await,
        Page::complete(tail.scanned, tail.scanned * (GROUP - 1), tail.bytes)
    );
    for owner in owners {
        assert_eq!(owner.cas.copies(items).await, [Hit; ROWS]);
    }

    assert_eq!(sweep(fixture, router, &first.next).await, tail);
    first.repaired = 0;
    assert_eq!(sweep(fixture, router, "start").await, first);
    assert_eq!(sweep(fixture, router, &first.next).await, tail);
    Resume { first, tail }
}

async fn refuse_wrong_identity(
    fixture: &Fixture,
    router: &Node,
    owners: [Node; GROUP],
    probe: &Blob,
    resume: &Resume,
) -> [Node; GROUP] {
    let [a, b, c] = owners;
    let reordered = fixture
        .router("reordered", [c.port(), b.port(), a.port()])
        .await;
    assert_eq!(reordered.cas.copies(&[probe]).await, [Hit]);
    refused(
        reconcile(
            fixture,
            &reordered.dir,
            &resume.first.next,
            PAGE,
            GENERATION,
        )
        .await,
        "invalid reconciliation cursor for this group or membership",
    );
    reordered.crash();

    let port = c.port();
    let original = c.crash();
    let substitute = fixture
        .owner(fixture.root.store("substitute").unwrap(), port, false)
        .await;
    let outside = Blob::new(b"data outside pinned membership".to_vec());
    substitute.cas.put(&[&outside]).await;
    refused(
        reconcile(fixture, &router.dir, &resume.first.next, PAGE, GENERATION).await,
        "wrong storage member",
    );
    assert_eq!(router.cas.copies(&[probe]).await, [Hit]);
    for survivor in [&a, &b] {
        assert_eq!(survivor.cas.copies(&[&outside]).await, [NotFound]);
    }
    assert_eq!(substitute.cas.copies(&[probe]).await, [NotFound]);
    substitute.crash();

    let c = fixture.owner(original, port, true).await;
    assert_eq!(
        sweep(fixture, router, &resume.first.next).await,
        resume.tail
    );
    [a, b, c]
}

fn segment(path: &Path) -> Vec<u8> {
    let mut data = Vec::new();
    File::open(path)
        .unwrap()
        .take(SEGMENT_LIMIT + 1)
        .read_to_end(&mut data)
        .unwrap();
    assert!(
        data.len() as u64 <= SEGMENT_LIMIT,
        "oversized synthetic segment"
    );
    data
}

async fn refuse_corrupt_replica(
    fixture: &Fixture,
    router: &Node,
    owners: [Node; GROUP],
    items: &[&Blob],
) {
    let [a, b, c] = owners;
    let blob = Blob::new(b"unique reconciliation bit flip fixture".to_vec());
    a.cas.put(&[&blob]).await;
    c.cas.put(&[&blob]).await;
    let port = c.port();
    let original = c.crash();
    let path = original.join("payload.v1.seg");
    let mut corrupt = segment(&path);
    let mut matches = corrupt
        .windows(blob.data.len())
        .enumerate()
        .filter_map(|(i, slice)| (slice == blob.data).then_some(i));
    let offset = matches.next().expect("corruption target in owner segment");
    assert_eq!(
        matches.next(),
        None,
        "fixture payload must occur exactly once"
    );
    corrupt[offset] ^= 1;
    fs::write(&path, &corrupt).unwrap();
    let c = fixture.owner(original, port, true).await;
    assert_eq!(c.cas.copies(&[&blob]).await, [DataLoss]);
    assert_eq!(b.cas.copies(&[&blob]).await, [NotFound]);

    // An earlier page is healthy when the corrupt key sorts into the tail.
    let rank = items
        .iter()
        .filter(|item| item.digest.hash < blob.digest.hash)
        .count();
    let cursor = if rank < PAGE {
        "start".to_owned()
    } else {
        let page = sweep(fixture, router, "start").await;
        assert_eq!(
            (page.scanned, page.verified, page.repaired),
            (PAGE, PAGE, 0)
        );
        assert!(!matches!(page.next.as_str(), "start" | "done"));
        page.next
    };
    refused(
        reconcile(fixture, &router.dir, &cursor, PAGE, GENERATION).await,
        "DataLoss",
    );
    assert_eq!(a.cas.copies(&[&blob]).await, [Hit]);
    assert_eq!(b.cas.copies(&[&blob]).await, [NotFound]);
    assert_eq!(c.cas.copies(&[&blob]).await, [DataLoss]);
    assert_eq!(segment(&path), corrupt);
    assert_eq!(router.cas.copies(&[&blob]).await, [Hit]);
}

#[tokio::test(flavor = "current_thread")]
async fn live_reconciliation_pages_replay_and_refuse_untrusted_copies() {
    let fixture = Fixture {
        root: Arc::new(TestRoot::new().unwrap()),
        deadline: Instant::now() + RUN,
    };
    tokio::time::timeout(RUN, async {
        let mut owners = Vec::with_capacity(GROUP);
        for slot in 0..GROUP {
            let dir = fixture.root.store(&format!("owner{slot}")).unwrap();
            owners.push(fixture.owner(dir, 0, false).await);
        }
        let owners: [Node; GROUP] = owners.try_into().ok().expect("three owners");
        let router = fixture
            .router("actions", owners.each_ref().map(Node::port))
            .await;
        let items: Vec<_> = (0..ROWS)
            .map(|row| Blob::new(format!("reconciliation-ledger-{row}").into_bytes()))
            .collect();
        let items: Vec<_> = items.iter().collect();
        let resume = pagination(&fixture, &router, &owners, &items).await;
        let owners = refuse_wrong_identity(&fixture, &router, owners, items[0], &resume).await;
        refuse_corrupt_replica(&fixture, &router, owners, &items).await;
    })
    .await
    .expect("reconciliation fixture deadline");
}
