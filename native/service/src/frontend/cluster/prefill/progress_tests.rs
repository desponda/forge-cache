use super::{Batch, CURSOR, Stage, checkpoint, complete, resume};
use crate::{Store, cas_dir::Dir};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

const ID: [u8; 32] = [11; 32];
const PENDING: &str = "prefill.cursor.pending";
const START: (usize, Option<[u8; 32]>) = (0, None);

#[test]
fn interrupted_checkpoint_preserves_the_last_committed_record() {
    let d = Dir::new();
    let pending = d.0.join(PENDING);
    let first = [31; 32];
    let later = [47; 32];

    fs::write(&pending, [0; 18]).unwrap();
    assert_eq!(resume(&d.0, ID).unwrap(), START);
    checkpoint(&d.0, ID, Some((4, first))).unwrap();
    assert!(!pending.exists());

    // A complete, synced pending replacement still has no authority before rename.
    let scratch = Dir::new();
    checkpoint(&scratch.0, ID, Some((6, later))).unwrap();
    fs::rename(scratch.0.join(CURSOR), &pending).unwrap();
    assert_eq!(resume(&d.0, ID).unwrap(), (4, Some(first)));
    checkpoint(&d.0, ID, Some((6, later))).unwrap();
    assert_eq!(resume(&d.0, ID).unwrap(), (6, Some(later)));
    assert!(!pending.exists());

    checkpoint(&d.0, ID, None).unwrap();
    checkpoint(&d.0, ID, None).unwrap();
    assert_eq!(resume(&d.0, ID).unwrap(), START);
}

#[test]
fn stale_torn_and_oversized_records_restart_from_zero() {
    let d = Dir::new();
    let path = d.0.join(CURSOR);
    let key = [53; 32];
    checkpoint(&d.0, ID, Some((3, key))).unwrap();
    let bytes = fs::read(&path).unwrap();
    assert_eq!(bytes.len(), 65);
    assert_eq!(bytes[0], 3);
    assert_eq!(bytes[1..33], key);
    assert_eq!(resume(&d.0, [12; 32]).unwrap(), START);

    for len in 0..65 {
        fs::write(&path, &bytes[..len]).unwrap();
        assert_eq!(resume(&d.0, ID).unwrap(), START, "truncation at {len}");
    }
    for index in [0, 1, 32, 33, 64] {
        let mut damaged = bytes.clone();
        damaged[index] ^= 1;
        fs::write(&path, damaged).unwrap();
        assert_eq!(resume(&d.0, ID).unwrap(), START, "flipped byte {index}");
    }
    let mut oversized = bytes;
    oversized.resize(4096, 0);
    for len in [66, oversized.len()] {
        fs::write(&path, &oversized[..len]).unwrap();
        assert_eq!(resume(&d.0, ID).unwrap(), START, "oversized length {len}");
    }
    checkpoint(&d.0, ID, Some((3, key))).unwrap();
    assert_eq!(resume(&d.0, ID).unwrap(), (3, Some(key)));
}

#[test]
fn progress_round_trips_member_slots_and_rejects_encoding_overflow() {
    let d = Dir::new();
    // The on-disk index fits every slot in an eight-triple layout. Admission
    // below separately checks that a full layout cannot start another prefill.
    for index in 0..24 {
        let key = [index as u8; 32];
        checkpoint(&d.0, ID, Some((index, key))).unwrap();
        assert_eq!(resume(&d.0, ID).unwrap(), (index, Some(key)));
    }
    for index in [256, usize::MAX] {
        assert!(checkpoint(&d.0, ID, Some((index, [91; 32]))).is_err());
        assert_eq!(resume(&d.0, ID).unwrap(), (23, Some([23; 32])));
        assert!(!d.0.join(PENDING).exists());
    }
}

#[test]
fn stage_admission_stops_at_twenty_four_total_members() {
    use super::Members;
    let triples = std::array::from_fn::<_, 9, _>(|i| {
        let first = 12000 + u16::try_from(i).unwrap() * 3;
        [first, first + 1, first + 2]
    });
    let base = &triples[..4];
    let mut members = Members {
        large: false,
        ids: (1..=21).map(|slot| [slot; 32]).collect(),
        generation: 4,
        added: triples[4..7].iter().map(|&ports| (ports, 1)).collect(),
    };
    for valid in [1, 256] {
        assert!(Stage::new(&members, base, triples[7], valid).is_ok());
    }
    for invalid in [0, 257] {
        assert!(Stage::new(&members, base, triples[7], invalid).is_err());
    }
    assert!(Stage::new(&members, base, triples[6], 1).is_err());

    members.ids.extend((22..=24).map(|slot| [slot; 32]));
    members.generation += 1;
    members.added.push((triples[7], 1));
    assert_eq!(members.ports(base).unwrap().len() * 3, 24);
    assert!(Stage::new(&members, base, triples[8], 1).is_err());
}

#[tokio::test]
async fn out_of_range_object_budgets_fail_before_opening_a_stage() {
    let d = Dir::new();
    let dir = d.0.to_str().unwrap();
    for budget in [0, 65_537, u64::MAX] {
        let err = super::prefill(dir, 1, "12000,12001,12002", budget, [dir; 3])
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "expected 1..65536 objects per prefill");
    }
    assert!(fs::read_dir(dir).unwrap().next().is_none());
}

#[test]
fn cursor_and_pending_symlinks_leave_their_referent_untouched() {
    use std::os::unix::fs::symlink;
    let d = Dir::new();
    let scratch = Dir::new();
    checkpoint(&scratch.0, ID, Some((5, [51; 32]))).unwrap();
    let referent = scratch.0.join(CURSOR);
    let original = fs::read(&referent).unwrap();
    let cursor = d.0.join(CURSOR);
    let pending = d.0.join(PENDING);

    symlink(&referent, &cursor).unwrap();
    assert_eq!(
        resume(&d.0, ID).unwrap_err().to_string(),
        "invalid cursor file"
    );
    symlink(&referent, &pending).unwrap();
    checkpoint(&d.0, ID, Some((1, [7; 32]))).unwrap();
    assert!(cursor.symlink_metadata().unwrap().is_file());
    assert_eq!(resume(&d.0, ID).unwrap(), (1, Some([7; 32])));
    assert_eq!(fs::read(&referent).unwrap(), original);

    fs::remove_file(&cursor).unwrap();
    fs::create_dir(&cursor).unwrap();
    assert_eq!(
        resume(&d.0, ID).unwrap_err().to_string(),
        "invalid cursor file"
    );
}

fn replay_suffix(
    dir: &Path,
    id: [u8; 32],
    rows: &[([u8; 32], &[u8])],
    targets: &mut [Store],
) -> Vec<[u8; 32]> {
    let (member, after) = resume(dir, id).unwrap();
    assert_eq!(member, if after.is_some() { 20 } else { 0 });
    let mut copied = Vec::new();
    let mut batch = Batch::default();
    // A fixture for a single ordered inventory, with the prior members empty.
    for &(key, data) in rows {
        if after.is_some_and(|after| key <= after)
            || complete(targets, key, data.len() as u64).unwrap()
        {
            continue;
        }
        batch.push(targets, key, data.to_vec()).unwrap();
        copied.push(key);
    }
    batch.flush(targets).unwrap();
    checkpoint(dir, id, None).unwrap();
    copied
}

#[test]
fn replay_after_partial_replica_write_and_checkpoint_loss_is_idempotent() {
    let root = Dir::new();
    let dirs = ["one", "two", "three"].map(|name| {
        let path = root.0.join(name);
        fs::create_dir(&path).unwrap();
        path
    });
    let open = || {
        dirs.each_ref()
            .map(|path| Store::open(path, 1 << 20, 16, 16).unwrap())
    };
    let dir = &dirs[0];
    let mut rows = [b"alpha".as_slice(), b"bravo", b"charlie", b"delta"]
        .map(|data| (Sha256::digest(data).into(), data));
    rows.sort_by_key(|row| row.0);
    let [(late, late_data), (first, a), (second, b), (third, _)] = rows;
    {
        let mut targets = open();
        for target in &mut targets {
            target.put(first, a).unwrap();
        }
        checkpoint(dir, ID, Some((20, first))).unwrap();
        targets[0].put(second, b).unwrap();
        // Interruption occurs before the other targets receive this object.
    }
    {
        let mut targets = open();
        assert_eq!(
            targets[0].get(second, b.len() as u64).unwrap().as_deref(),
            Some(b)
        );
        assert!(!complete(&targets, second, b.len() as u64).unwrap());
        assert_eq!(replay_suffix(dir, ID, &rows, &mut targets), [second, third]);
        // A key inserted behind the saved cursor needs a fresh scan.
        for target in &targets {
            assert!(!target.contains(late, late_data.len() as u64).unwrap());
        }
    }
    assert_eq!(resume(dir, ID).unwrap(), START);
    fs::write(dir.join(CURSOR), b"interrupted record").unwrap();
    let mut targets = open();
    assert_eq!(replay_suffix(dir, ID, &rows, &mut targets), [late]);
    assert!(replay_suffix(dir, ID, &rows, &mut targets).is_empty());
    for target in targets {
        for (key, data) in rows {
            assert_eq!(
                target.get(key, data.len() as u64).unwrap().as_deref(),
                Some(data)
            );
        }
    }
}
