//! Persistent volume fixture. Use a private, empty directory on the test mount.
//!
//! cargo build --locked --offline --manifest-path native/service/Cargo.toml --example disk-reopen
//! disk-reopen seed ROOT [base|churn|final]
//! disk-reopen verify ROOT [base|churn|final]
//!
//! Both commands default to final. Seed stops at the requested durable receipt.
//! Capture its JSON on another volume, reboot or remount, then run verify with
//! the same checkpoint. Compare the member IDs and check that the Linux boot
//! IDs differ for a reboot trial. A reset between acknowledgements may leave
//! a partial workload and is outside this oracle.

use forge_service::store::{Store, inventory::Kind};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs::{self, DirBuilder, File},
    io::{self, Read, Write},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Instant,
};

type Key = [u8; 32];

const PROFILE: &str = "disk-reopen-v1";
const OWNER: &str = "owner";
const MAX_BYTES: u64 = 32 << 20;
const MAX_OBJECTS: u64 = 80;
const MAX_PARTS: u64 = 2048;
const BATCH_ITEMS: usize = 3;
const SHARED: usize = 256 << 10;
const SIZES: [usize; 7] = [4096, 8191, 16_385, 65_537, 131_071, 262_145, 7 * 32768 + 1];
const CANDIDATE: u8 = 48;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Checkpoint {
    Base,
    Churn,
    Final,
}

const CHECKPOINTS: [Checkpoint; 3] = [Checkpoint::Base, Checkpoint::Churn, Checkpoint::Final];

impl Checkpoint {
    fn name(self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Churn => "churn",
            Self::Final => "final",
        }
    }

    fn number(self) -> usize {
        match self {
            Self::Base => 1,
            Self::Churn => 2,
            Self::Final => 3,
        }
    }

    fn receipt(self) -> String {
        format!("ack-{}", self.name())
    }

    fn live(self) -> std::ops::Range<u8> {
        match self {
            Self::Base => 0..32,
            Self::Churn => 4..40,
            Self::Final => 8..48,
        }
    }

    fn actions(self) -> &'static [(u8, &'static [u8])] {
        match self {
            Self::Base => &[(0, &[8, 15, 8]), (1, &[0, 9]), (2, &[4, 20])],
            Self::Churn => &[(0, &[8, 15, 8]), (2, &[35, 10]), (3, &[4, 36])],
            Self::Final => &[
                (0, &[8, 15, 8]),
                (1, &[40, 8]),
                (2, &[35, 10]),
                (4, &[46, 47]),
            ],
        }
    }
}

fn check(condition: bool, detail: impl std::fmt::Display) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            detail.to_string(),
        ))
    }
}

fn key(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

fn object(id: u8) -> Vec<u8> {
    // Some objects have the same aligned chunk twice before a distinct tail.
    // The others vary around transfer and CDC size boundaries.
    let shared = if id % 8 == 0 { 2 * SHARED } else { 0 };
    let mut data = vec![7; shared + SIZES[usize::from(id) % SIZES.len()]];
    let mut state = 0x6a09_e667_f3bc_c909u64 ^ u64::from(id);
    for chunk in data[shared..].chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    data
}

fn action_key(id: u8) -> Key {
    key(&[b'A', id])
}

fn action_body(outputs: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(outputs.len() * 40);
    for &id in outputs {
        let data = object(id);
        body.extend(key(&data));
        body.extend((data.len() as u64).to_le_bytes());
    }
    body
}

fn dependencies(body: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let (entries, remainder) = body.as_chunks::<40>();
    check(
        remainder.is_empty() && (1..=3).contains(&entries.len()),
        "invalid fixture action",
    )?;
    Ok(entries
        .iter()
        .map(|entry| {
            let key = entry[..32].try_into().unwrap();
            let size = u64::from_le_bytes(entry[32..].try_into().unwrap());
            (key, size)
        })
        .collect())
}

fn put_objects(store: &mut Store, ids: std::ops::Range<u8>) -> io::Result<()> {
    let mut next = ids;
    loop {
        let payloads: Vec<_> = next.by_ref().take(BATCH_ITEMS).map(object).collect();
        if payloads.is_empty() {
            return Ok(());
        }
        let items: Vec<_> = payloads
            .iter()
            .map(|data| (key(data), data.as_slice()))
            .collect();
        let results = store.put_batch(&items)?;
        check(
            results.len() == items.len(),
            "incorrect batch acknowledgement count",
        )?;
        for result in results {
            result?;
        }
    }
}

fn put_action(store: &mut Store, id: u8, outputs: &[u8]) -> io::Result<()> {
    store.put_action(action_key(id), 2, &action_body(outputs))
}

fn evict(store: &mut Store, from: u8, expect_invalidation: u8) -> io::Result<()> {
    for id in from..from + 4 {
        let result = store.evict(key(&object(id)), dependencies)?;
        check(
            result.is_some_and(|(actions, _)| actions == u64::from(id == expect_invalidation)),
            format_args!("eviction or action acknowledgement mismatch for object {id}"),
        )?;
    }
    Ok(())
}

fn mutate(store: &mut Store, checkpoint: Checkpoint) -> io::Result<()> {
    // This sequence is deliberately separate from the verifier's set model.
    match checkpoint {
        Checkpoint::Base => {
            put_objects(store, 0..32)?;
            put_action(store, 0, &[8, 15, 8])?;
            put_action(store, 1, &[0, 9])?;
            put_action(store, 2, &[4, 20])?;
        }
        Checkpoint::Churn => {
            evict(store, 0, 0)?;
            put_objects(store, 32..40)?;
            put_action(store, 2, &[35, 10])?;
            put_action(store, 3, &[4, 36])?;
        }
        Checkpoint::Final => {
            evict(store, 4, 4)?;
            put_objects(store, 40..48)?;
            put_action(store, 1, &[40, 8])?;
            put_action(store, 4, &[46, 47])?;
        }
    }
    let candidate = object(CANDIDATE);
    let result = store.put(key(&candidate), b"wrong bytes for rejected digest");
    check(
        result.is_err_and(|error| error.kind() == io::ErrorKind::InvalidInput),
        "invalid object had the wrong acknowledgement",
    )
}

struct Verified {
    objects: u64,
    actions: u64,
    logical_bytes: u64,
    segment_bytes: u64,
}

fn verify_store(store: &Store, dir: &Path, checkpoint: Checkpoint) -> io::Result<Verified> {
    let expected_cas: BTreeMap<_, _> = checkpoint.live().map(|id| (key(&object(id)), id)).collect();
    let expected_actions: BTreeMap<_, _> = checkpoint
        .actions()
        .iter()
        .map(|&(id, outputs)| (action_key(id), action_body(outputs)))
        .collect();
    check(
        expected_cas.len() == checkpoint.live().len(),
        "fixture digest collision",
    )?;
    let mut seen_cas = BTreeSet::new();
    let mut seen_actions = BTreeSet::new();
    let mut logical_bytes = 0;
    let mut snapshot = store.inventory()?;
    loop {
        let page = snapshot.page(8)?;
        for entry in page.entries {
            match entry.kind {
                Kind::Cas => {
                    let id = *expected_cas
                        .get(&entry.digest)
                        .ok_or_else(|| io::Error::other("unexpected CAS row"))?;
                    let expected = object(id);
                    check(seen_cas.insert(entry.digest), "duplicate CAS row")?;
                    check(
                        entry.size == expected.len() as u64 && entry.bytes == entry.size,
                        "incorrect CAS row size",
                    )?;
                    check(
                        store.get(entry.digest, entry.size)?.as_deref()
                            == Some(expected.as_slice()),
                        format_args!("wrong reopened bytes for object {id}"),
                    )?;
                    logical_bytes += entry.size;
                }
                Kind::Action => {
                    let expected = expected_actions
                        .get(&entry.digest)
                        .ok_or_else(|| io::Error::other("unexpected action row"))?;
                    check(seen_actions.insert(entry.digest), "duplicate action row")?;
                    check(
                        entry.size == 2 && entry.bytes == expected.len() as u64,
                        "incorrect action row size",
                    )?;
                    check(
                        store.get_action(entry.digest, 2)?.as_deref() == Some(expected.as_slice()),
                        "incorrect exact action result",
                    )?;
                    for (key, size) in dependencies(expected)? {
                        check(
                            expected_cas.contains_key(&key) && store.verify(key, size)?,
                            "action references a missing or invalid object",
                        )?;
                    }
                }
            }
        }
        if !page.more {
            break;
        }
    }
    check(
        seen_cas.len() == expected_cas.len(),
        "acknowledged CAS row is missing",
    )?;
    check(
        seen_actions.len() == expected_actions.len(),
        "acknowledged action row is missing",
    )?;
    for id in (0..=CANDIDATE).filter(|id| !checkpoint.live().contains(id)) {
        let bytes = object(id);
        check(
            !store.contains(key(&bytes), bytes.len() as u64)?,
            format_args!("object {id} must be absent"),
        )?;
    }
    let audit = store.audit(None)?;
    let segment_bytes = fs::metadata(dir.join("payload.v1.seg"))?.len();
    check(
        audit.end == segment_bytes,
        "segment contains an unpublished suffix",
    )?;
    check(
        audit.actions == expected_actions.len() as u64,
        "action audit count differs",
    )?;
    Ok(Verified {
        objects: seen_cas.len() as u64,
        actions: seen_actions.len() as u64,
        logical_bytes,
        segment_bytes,
    })
}

fn open(path: &Path) -> io::Result<Store> {
    Store::open(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)
}

fn receipt_bytes(checkpoint: Checkpoint, member: Key) -> Vec<u8> {
    let mut result = format!("{PROFILE} {}\n", checkpoint.name()).into_bytes();
    result.extend(member);
    result
}

fn seed(root: &Path, until: Checkpoint) -> io::Result<(Key, Verified)> {
    check(
        root.symlink_metadata()?.is_dir(),
        "seed requires a dedicated directory",
    )?;
    if let Some(entry) = fs::read_dir(root)?.next() {
        entry?;
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "seed requires an empty directory",
        ));
    }
    let root = root.canonicalize()?;
    let directory = File::open(&root)?;
    File::open(
        root.parent()
            .ok_or_else(|| io::Error::other("expected a parent directory"))?,
    )?
    .sync_all()?;
    let dir = root.join(OWNER);
    DirBuilder::new().mode(0o700).create(&dir)?;
    directory.sync_all()?;
    let mut store = open(&dir)?;
    let member = store.ensure_member_id()?;
    for checkpoint in CHECKPOINTS {
        mutate(&mut store, checkpoint)?;
        let validated = verify_store(&store, &dir, checkpoint)?;
        // Publish the receipt only after all store acknowledgements and the
        // independent validation have completed. Files and directories survive
        // together when the filesystem honors their successful syncs.
        let mut file = File::create_new(root.join(checkpoint.receipt()))?;
        file.write_all(&receipt_bytes(checkpoint, member))?;
        file.sync_all()?;
        directory.sync_all()?;
        if checkpoint == until {
            return Ok((member, validated));
        }
    }
    unreachable!("every selected checkpoint is in the fixture")
}

fn directory_entries(path: &Path) -> io::Result<BTreeSet<OsString>> {
    // The largest allowed directory holds the owner and three receipts.
    // A fifth name is enough to reject it without collecting the rest.
    fs::read_dir(path)?
        .take(CHECKPOINTS.len() + 2)
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect()
}

fn verify(root: &Path, until: Checkpoint) -> io::Result<(Key, Verified)> {
    check(
        root.symlink_metadata()?.is_dir(),
        "verify requires the original directory",
    )?;
    let expected: BTreeSet<_> = CHECKPOINTS[..until.number()]
        .iter()
        .map(|phase| OsString::from(phase.receipt()))
        .chain([OsString::from(OWNER)])
        .collect();
    check(
        directory_entries(root)? == expected,
        "unexpected checkpoint files",
    )?;
    let dir = root.join(OWNER);
    check(
        dir.symlink_metadata()?.is_dir(),
        "missing original owner directory",
    )?;
    let names = ["index.v1.redb", "payload.v1.seg"];
    check(
        directory_entries(&dir)? == names.map(OsString::from).into(),
        "unexpected owner files",
    )?;
    for name in names {
        check(
            dir.join(name).symlink_metadata()?.is_file(),
            "missing or invalid owner file",
        )?;
    }
    let store = open(&dir)?;
    let member = store
        .member_id()?
        .ok_or_else(|| io::Error::other("missing original member identity"))?;
    for &phase in &CHECKPOINTS[..until.number()] {
        let path = root.join(phase.receipt());
        check(path.symlink_metadata()?.is_file(), "invalid receipt file")?;
        let mut received = Vec::new();
        File::open(path)?.take(128).read_to_end(&mut received)?;
        check(
            received == receipt_bytes(phase, member),
            "checkpoint or owner identity mismatch",
        )?;
    }
    Ok((member, verify_store(&store, &dir, until)?))
}

fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: disk-reopen seed|verify ROOT [base|churn|final]",
        )
    };
    let mode = args.next().ok_or_else(invalid)?;
    let root = PathBuf::from(args.next().ok_or_else(invalid)?);
    let checkpoint = match args.next().as_deref() {
        None => Checkpoint::Final,
        Some(name) => CHECKPOINTS
            .into_iter()
            .find(|phase| name == phase.name())
            .ok_or_else(invalid)?,
    };
    if args.next().is_some() {
        return Err(invalid());
    }
    let start = Instant::now();
    let (member, report) = match mode.to_str() {
        Some("seed") => seed(&root, checkpoint)?,
        Some("verify") => verify(&root, checkpoint)?,
        _ => return Err(invalid()),
    };
    let member = sha2::digest::Output::<Sha256>::from(member);
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .ok()
        .map(|value| value.trim().to_owned());
    let mut stdout = io::stdout().lock();
    writeln!(
        stdout,
        "{}",
        json!({
            "profile": PROFILE,
            "mode": mode.to_str(),
            "checkpoint": checkpoint.name(),
            "member": format!("{member:x}"),
        "boot_id": boot_id,
            "objects": report.objects,
            "actions": report.actions,
            "logical_bytes": report.logical_bytes,
            "segment_bytes": report.segment_bytes,
            "elapsed_ms": start.elapsed().as_millis(),
        })
    )?;
    stdout.flush()
}

#[cfg(test)]
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_acknowledged_checkpoint_reopens() {
        for phase in CHECKPOINTS {
            let root = cas_dir::Dir::new();
            let (seeded, _) = seed(&root.0, phase).unwrap();
            let (reopened, report) = verify(&root.0, phase).unwrap();
            assert_eq!(seeded, reopened);
            assert_eq!(report.objects, phase.live().len() as u64);
            assert_eq!(report.actions, phase.actions().len() as u64);
            assert!(
                seed(&root.0, phase)
                    .is_err_and(|error| error.kind() == io::ErrorKind::AlreadyExists)
            );
        }
    }

    #[test]
    fn wrong_checkpoint_and_unexpected_durable_rows_are_refused() {
        let root = cas_dir::Dir::new();
        assert!(verify(&root.0, Checkpoint::Base).is_err());
        assert!(directory_entries(&root.0).unwrap().is_empty());
        seed(&root.0, Checkpoint::Base).unwrap();
        assert!(verify(&root.0, Checkpoint::Final).is_err());
        let dir = root.0.join(OWNER);
        let mut store = open(&dir).unwrap();
        let extra = b"outside the fixed ledger";
        store.put(key(extra), extra).unwrap();
        drop(store);
        assert!(verify(&root.0, Checkpoint::Base).is_err());
        assert!(
            open(&dir)
                .unwrap()
                .contains(key(extra), extra.len() as u64)
                .unwrap()
        );
    }
}
