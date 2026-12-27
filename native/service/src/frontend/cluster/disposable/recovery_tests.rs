//! Strict startup from independently constructed on-disk replacement cuts.
use super::Authority;
use crate::{Store, api::ActionResult, cas_dir::Dir};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{fmt::Write as _, fs};

type Pin = [u8; 32];
type Receipt = (u64, [u8; 32]);
const ORIGINAL: Pin = [0x11; 32];
const OTHER: Pin = [0x22; 32];
const REPLACEMENT: Pin = [0x33; 32];
const ALTERNATE: Pin = [0x44; 32];
// Descending port order also exercises that row order defines the slot.
const PORTS: [u16; 2] = [19202, 19201];
const ACTION: &[u8] = b"independent action key";
const ORIGINAL_LOG: &[u8] = b"before replacement";
const REFILLED_LOG: &[u8] = b"refilled after restart";

fn hex(pin: &Pin) -> String {
    pin.iter().map(|b| format!("{b:02x}")).collect()
}

fn seal(mut body: String) -> Vec<u8> {
    let sum = Sha256::digest(body.as_bytes());
    writeln!(body, "sha256 {sum:x}").unwrap();
    body.into_bytes()
}

fn roster_v1() -> Vec<u8> {
    seal(format!(
        "forge-disposable-sha256-v1\n{} {}\n{} {}\n",
        PORTS[0],
        hex(&ORIGINAL),
        PORTS[1],
        hex(&OTHER),
    ))
}

fn roster_v2(generation: u64, first: Pin, retired: &[(usize, Pin)]) -> Vec<u8> {
    let mut body = format!(
        "forge-disposable-sha256-v2 {generation}\n{} {}\n{} {}\n",
        PORTS[0],
        hex(&first),
        PORTS[1],
        hex(&OTHER),
    );
    for (slot, pin) in retired {
        writeln!(body, "retired {slot} {}", hex(pin)).unwrap();
    }
    seal(body)
}

fn receipt(generation: u64, bytes: &[u8]) -> Receipt {
    (generation, Sha256::digest(bytes).into())
}

fn action(log: &[u8]) -> Vec<u8> {
    ActionResult {
        stdout_raw: log.to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

fn put_action(store: &mut Store, log: &[u8]) {
    store
        .put_action(
            Sha256::digest(ACTION).into(),
            ACTION.len() as u64,
            &action(log),
        )
        .unwrap();
}

struct Fixture {
    dir: Dir,
}

impl Fixture {
    fn seed(bytes: &[u8], generation: u64) -> Self {
        let fixture = Self { dir: Dir::new() };
        fixture.publish(bytes);
        let mut store = Store::open(&fixture.dir.0, 1 << 20, 16, 16).unwrap();
        let current = receipt(generation, bytes);
        store.accept_placement(current.0, current.1).unwrap();
        put_action(&mut store, ORIGINAL_LOG);
        fixture
    }

    fn name(&self) -> &str {
        self.dir.0.to_str().unwrap()
    }

    fn publish(&self, bytes: &[u8]) {
        // Materialize the selected rename outcome without relying on a
        // process kill, production roster serialization or lock timing.
        let staged = self.dir.0.join("fixture.next");
        fs::write(&staged, bytes).unwrap();
        fs::rename(staged, self.dir.0.join("placement.v1")).unwrap();
    }

    fn open_index(&self) -> Store {
        Store::open_existing(&self.dir.0, 1 << 20, 16, 16).unwrap()
    }

    fn assert_file(&self, bytes: &[u8]) {
        assert_eq!(fs::read(self.dir.0.join("placement.v1")).unwrap(), bytes);
    }

    fn assert_index(store: &Store, expected: Receipt, log: &[u8]) {
        assert_eq!(store.placement_receipt().unwrap(), Some(expected));
        assert_eq!(
            store
                .get_action(Sha256::digest(ACTION).into(), ACTION.len() as u64)
                .unwrap(),
            Some(action(log))
        );
    }

    fn reopen(&self, expected: Receipt, log: &[u8]) -> Store {
        let (roster, store, _guard) =
            Authority::open(self.name()).expect("strict authority reopen");
        assert_eq!(roster.generation(), expected.0);
        Self::assert_index(&store, expected, log);
        store
    }

    fn refuse(&self, published: &[u8], committed: Receipt, log: &[u8]) {
        assert!(Authority::open(self.name()).is_err());
        self.assert_file(published);
        Self::assert_index(&self.open_index(), committed, log);
    }
}

#[test]
fn shared_authority_files_refuse_before_recovering_a_prepared_rename() {
    let old = roster_v1();
    let next = roster_v2(2, REPLACEMENT, &[(0, ORIGINAL)]);
    let (current, successor) = (receipt(1, &old), receipt(2, &next));
    for name in ["index.v1.redb", "payload.v1.seg", "placement.v1"] {
        let fixture = Fixture::seed(&old, 1);
        fixture
            .open_index()
            .prepare_placement(current, successor)
            .unwrap();
        fixture.publish(&next);
        // An offline copy made with hard links can have a different roster
        // after its first replacement while sharing the live index.
        let copy = Dir::new();
        let link = copy.0.join(name);
        fs::hard_link(fixture.dir.0.join(name), &link).unwrap();
        fixture.refuse(&next, current, ORIGINAL_LOG);
        fs::remove_file(link).unwrap();
        fixture.reopen(successor, ORIGINAL_LOG);
    }
}

#[test]
fn restart_before_rename_retires_prepare_before_refill() {
    let old = roster_v1();
    let next = roster_v2(2, REPLACEMENT, &[(0, ORIGINAL)]);
    let (current, successor) = (receipt(1, &old), receipt(2, &next));
    let fixture = Fixture::seed(&old, 1);
    fixture
        .open_index()
        .prepare_placement(current, successor)
        .unwrap();

    let mut store = fixture.reopen(current, ORIGINAL_LOG);
    fixture.assert_file(&old);
    put_action(&mut store, REFILLED_LOG);
    drop(store);

    // Replaying the exact prepared file after old-only serving cannot
    // redeem the prepare, even though both digests are unchanged.
    fixture.publish(&next);
    fixture.refuse(&next, current, REFILLED_LOG);
    fixture.publish(&old);
    fixture.reopen(current, REFILLED_LOG);
}

#[test]
fn only_the_exact_prepared_rename_recovers_and_finalization_is_sticky() {
    let old = roster_v1();
    let next = roster_v2(2, REPLACEMENT, &[(0, ORIGINAL)]);
    let wrong = roster_v2(2, ALTERNATE, &[(0, ORIGINAL)]);
    let (current, successor) = (receipt(1, &old), receipt(2, &next));
    let fixture = Fixture::seed(&old, 1);

    fixture.publish(&next);
    fixture.refuse(&next, current, ORIGINAL_LOG);
    fixture.publish(&old);
    fixture
        .open_index()
        .prepare_placement(current, successor)
        .unwrap();

    // A different, independently sealed successor must leave the exact
    // outstanding prepare available for the correct rename.
    fixture.publish(&wrong);
    fixture.refuse(&wrong, current, ORIGINAL_LOG);
    fixture.publish(&next);
    fixture.reopen(successor, ORIGINAL_LOG);
    fixture.assert_file(&next);
    let mut store = fixture.reopen(successor, ORIGINAL_LOG);
    put_action(&mut store, REFILLED_LOG);
    assert!(store.prepare_placement(current, successor).is_err());
    drop(store);

    for stale in [&old, &wrong] {
        fixture.publish(stale);
        fixture.refuse(stale, successor, REFILLED_LOG);
    }
    fixture.publish(&next);
    fixture.reopen(successor, REFILLED_LOG);
    fixture.assert_file(&next);
}

#[test]
fn invalid_roster_is_refused_even_with_its_exact_prepare() {
    let old = roster_v2(2, REPLACEMENT, &[(0, ORIGINAL)]);
    let valid = roster_v2(3, ALTERNATE, &[(0, ORIGINAL), (0, REPLACEMENT)]);
    let current = receipt(2, &old);
    let mut damaged_seal = valid.clone();
    let seal_digit = damaged_seal.len() - 2;
    damaged_seal[seal_digit] = if damaged_seal[seal_digit] == b'0' {
        b'1'
    } else {
        b'0'
    };
    for (label, invalid) in [
        (
            "reuse original pin",
            roster_v2(3, ORIGINAL, &[(0, ORIGINAL), (0, REPLACEMENT)]),
        ),
        (
            "retire a current pin",
            roster_v2(3, ALTERNATE, &[(0, ORIGINAL), (0, OTHER)]),
        ),
        (
            "duplicate retired pin",
            roster_v2(3, ALTERNATE, &[(0, ORIGINAL), (1, ORIGINAL)]),
        ),
        (
            "unknown slot",
            roster_v2(3, ALTERNATE, &[(0, ORIGINAL), (2, REPLACEMENT)]),
        ),
        (
            "generation does not count retirements",
            roster_v2(3, ALTERNATE, &[(0, ORIGINAL)]),
        ),
        ("roster checksum mismatch", damaged_seal),
    ] {
        let fixture = Fixture::seed(&old, 2);
        fixture
            .open_index()
            .prepare_placement(current, receipt(3, &invalid))
            .unwrap();
        fixture.publish(&invalid);
        assert!(Authority::open(fixture.name()).is_err(), "{label}");
        fixture.assert_file(&invalid);
        Fixture::assert_index(&fixture.open_index(), current, ORIGINAL_LOG);

        fixture.publish(&old);
        fixture.reopen(current, ORIGINAL_LOG);
        let successor = receipt(3, &valid);
        fixture
            .open_index()
            .prepare_placement(current, successor)
            .unwrap();
        fixture.publish(&valid);
        fixture.reopen(successor, ORIGINAL_LOG);
    }
}

#[test]
fn strict_reopen_enforces_the_retirement_history_limit() {
    let mut history: Vec<_> = (1..=256u16)
        .map(|n| {
            let mut pin = [0; 32];
            pin[..2].copy_from_slice(&n.to_be_bytes());
            (0, pin)
        })
        .collect();
    let old = roster_v2(256, history[255].1, &history[..255]);
    let full = roster_v2(257, REPLACEMENT, &history);
    let (current, successor) = (receipt(256, &old), receipt(257, &full));
    let fixture = Fixture::seed(&old, 256);
    fixture
        .open_index()
        .prepare_placement(current, successor)
        .unwrap();
    fixture.publish(&full);
    fixture.reopen(successor, ORIGINAL_LOG);

    history.push((0, REPLACEMENT));
    let overflow = roster_v2(258, ALTERNATE, &history);
    fixture
        .open_index()
        .prepare_placement(successor, receipt(258, &overflow))
        .unwrap();
    fixture.publish(&overflow);
    fixture.refuse(&overflow, successor, ORIGINAL_LOG);
    fixture.publish(&full);
    fixture.reopen(successor, ORIGINAL_LOG);
}
