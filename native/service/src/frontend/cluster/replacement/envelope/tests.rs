use super::*;
use crate::{cas_dir::Dir, frontend::cluster::bind_layout};
use std::cell::Cell;

const BASE: [Ports; 1] = [[9101, 9102, 9103]];
const CANDIDATE: [u8; 32] = [9; 32];

fn predecessor() -> Members {
    Members {
        large: false,
        generation: 7,
        ids: vec![[1; 32], [2; 32], [3; 32]],
        added: vec![],
    }
}

fn intent(members: &Members) -> ReplacementIntent {
    ReplacementIntent {
        id: 2,
        plan: members.replacement_plan(&BASE, 0, 1, CANDIDATE).unwrap(),
    }
}

fn layout(dir: &Dir) -> PlacementLease {
    bind_layout(&dir.0, &BASE).unwrap();
    let lease = PlacementLease::acquire(&dir.0).unwrap();
    predecessor().publish(&dir.0, &BASE).unwrap();
    lease
}

#[test]
fn envelope_round_trip_preserves_the_exact_predecessor_and_blocks_plain_readers() {
    let old = predecessor();
    let intent = intent(&old);
    let bytes = encode(&old, &BASE, intent).unwrap();
    let plain = old.encode(&BASE).unwrap();
    assert_eq!(
        &bytes[MAGIC.len() + FIELDS..bytes.len() - 32],
        plain.as_slice()
    );
    assert!(Members::decode(&bytes, &BASE).is_err());
    let frame = decode(&bytes, &BASE).unwrap();
    assert_eq!(frame.members, old);
    assert_eq!(frame.intent, Some(intent));
    assert_eq!(
        frame.members.fingerprint(&BASE).unwrap(),
        intent.plan.current.1
    );
    assert!(decode(&bytes, &[[9103, 9102, 9101]]).is_err());
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end], &BASE).is_err(), "prefix length {end}");
    }
    let mut trailing = bytes;
    trailing.push(0);
    assert!(decode(&trailing, &BASE).is_err());
}

#[test]
fn envelope_rejects_inconsistent_fields_even_with_a_fresh_checksum() {
    let old = predecessor();
    let intent = intent(&old);
    let bytes = encode(&old, &BASE, intent).unwrap();
    // The idle edge checks the predecessor while the authority also binds the
    // operation, successor receipt and replacement slot to that same image.
    for offset in [0, 8, 16, 48, 80, 81, 82] {
        let mut body = bytes[..bytes.len() - 32].to_vec();
        let field = MAGIC.len() + offset;
        match offset {
            0 => body[field..field + 8].fill(0), // Operation ID.
            80 | 81 => body[field] = 3,          // Group or slot out of range.
            _ => body[field] ^= 1,
        }
        body.extend_from_slice(&seal(&body));
        assert!(decode(&body, &BASE).is_err(), "field at {offset}");
    }

    let mut wrong = intent;
    wrong.plan.members[1] = [42; 32];
    assert!(encode(&old, &BASE, wrong).is_err());
    wrong = intent;
    wrong.plan.port += 1;
    assert!(encode(&old, &BASE, wrong).is_err());
}

#[test]
fn envelope_file_and_directory_sync_failures_have_explicit_recovery_states() {
    let old = predecessor();
    let intent = intent(&old);
    for cut in [1, 2] {
        for after_sync in [false, true] {
            let dir = Dir::new();
            let lease = layout(&dir);
            let calls = Cell::new(0);
            let result = lease.publish_with(&BASE, intent, |file| {
                calls.set(calls.get() + 1);
                if calls.get() != cut || after_sync {
                    file.sync_all()?;
                }
                if calls.get() == cut {
                    Err(io::Error::other("injected sync failure"))
                } else {
                    Ok(())
                }
            });
            assert!(result.is_err());
            assert_eq!(calls.get(), cut);
            drop(lease);

            let lease = PlacementLease::acquire(&dir.0).unwrap();
            let recovered = lease.load(&BASE).unwrap();
            assert_eq!(recovered.members, old);
            assert_eq!(recovered.intent, (cut == 2).then_some(intent));
            assert_eq!(Members::snapshot(&dir.0, &BASE).is_err(), cut == 2);
            if cut == 2 {
                let inode = fs::metadata(dir.0.join("members.v1")).unwrap().ino();
                let calls = Cell::new(0);
                lease
                    .publish_with(&BASE, intent, |file| {
                        calls.set(calls.get() + 1);
                        file.sync_all()
                    })
                    .unwrap();
                assert_eq!(calls.get(), 2);
                assert_eq!(fs::metadata(dir.0.join("members.v1")).unwrap().ino(), inode);
            } else {
                lease.publish(&BASE, intent).unwrap();
            }
            assert_eq!(lease.load(&BASE).unwrap().intent, Some(intent));
        }
    }
}

#[test]
fn envelope_refuses_replacement_or_fallback_on_a_damaged_committed_file() {
    let old = predecessor();
    let intent = intent(&old);
    let dir = Dir::new();
    let lease = layout(&dir);
    lease.publish(&BASE, intent).unwrap();
    let file = dir.0.join("members.v1");
    let exact = fs::read(&file).unwrap();
    assert!(
        lease
            .publish(&BASE, ReplacementIntent { id: 3, ..intent })
            .is_err()
    );
    assert_eq!(fs::read(&file).unwrap(), exact);

    fs::write(dir.0.join("members.pending"), &exact).unwrap();
    for n in [0, MAGIC.len() - 1, exact.len() - 1, MAX_BYTES + 1] {
        let mut broken = exact.clone();
        broken.resize(n, 0);
        fs::write(&file, &broken).unwrap();
        assert!(lease.load(&BASE).is_err());
        assert!(lease.publish(&BASE, intent).is_err());
        assert!(Members::snapshot(&dir.0, &BASE).is_err());
        assert_eq!(fs::read(&file).unwrap(), broken);
        assert_eq!(fs::read(dir.0.join("members.pending")).unwrap(), exact);
    }
}

#[test]
fn envelope_lease_rejects_a_different_base_inode_with_identical_bytes() {
    let dir = Dir::new();
    let lease = layout(&dir);
    let base = dir.0.join("placement.v1");
    let other = dir.0.join("recreated-placement");
    fs::copy(&base, &other).unwrap();
    fs::rename(other, base).unwrap();
    assert!(lease.load(&BASE).is_err());
    assert!(lease.publish(&BASE, intent(&predecessor())).is_err());
    assert_eq!(Members::snapshot(&dir.0, &BASE).unwrap(), predecessor());
}

#[test]
fn restoring_predecessor_reopens_safely_after_either_sync_fails() {
    use super::super::authority::reopen_authority;

    let old = predecessor();
    let intent = ReplacementIntent {
        id: 1,
        ..intent(&old)
    };
    for cut in [1, 2] {
        let dir = Dir::new();
        let lease = layout(&dir);
        let mut store = crate::Store::open(&dir.0, 4096, 16, 16).unwrap();
        old.accept(&BASE, &mut store).unwrap();
        lease.publish(&BASE, intent).unwrap();
        store.begin_replacement(intent).unwrap();
        store
            .abandon_replacement(intent, intent.plan.current)
            .unwrap();
        assert!(
            lease
                .restore_predecessor(&BASE, &mut store, intent)
                .is_err()
        );
        let restoring = store
            .resolve_abandoned_replacement(intent, intent.plan.current)
            .unwrap();
        let calls = Cell::new(0);
        let result = lease.restore_with(&BASE, &mut store, intent, |file| {
            calls.set(calls.get() + 1);
            if calls.get() == cut {
                Err(io::Error::other(
                    "injected predecessor restore sync failure",
                ))
            } else {
                file.sync_all()
            }
        });
        assert!(result.is_err());
        assert_eq!(calls.get(), cut);
        assert_eq!(store.replacement_state().unwrap().active, Some(restoring));
        drop((store, lease));

        let lease = PlacementLease::acquire(&dir.0).unwrap();
        let snapshot = lease.load(&BASE).unwrap();
        let mut store = crate::Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
        assert_eq!(snapshot.intent(), (cut == 1).then_some(intent));
        let masked = reopen_authority(&mut store, &snapshot, &BASE, true, true).unwrap();
        if cut == 1 {
            assert_eq!(masked, Some(restoring));
            lease
                .restore_predecessor(&BASE, &mut store, intent)
                .unwrap();
            let canonical = lease.load(&BASE).unwrap();
            assert!(
                reopen_authority(&mut store, &canonical, &BASE, true, true)
                    .unwrap()
                    .is_none()
            );
        } else {
            assert!(masked.is_none());
        }
        assert_eq!(
            store.replacement_state().unwrap().last.unwrap().phase,
            ReplacementPhase::Aborted
        );
        assert_eq!(
            fs::read(dir.0.join("members.v1")).unwrap(),
            old.encode(&BASE).unwrap()
        );
    }
}
