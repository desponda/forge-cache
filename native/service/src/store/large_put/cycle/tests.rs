use super::*;
use crate::store::{LARGE_INDEX_FILE, LargeRetirement, cas_dir::Dir};
use std::{
    fs,
    io::{Cursor, Write},
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const SIZE: usize = OBJECT_LIMIT + CHUNK;
const PARTS: u64 = 256;

fn create(dir: &Dir, cap: usize) -> LargeCycle {
    LargeCycle::create(&dir.0, cap as u64, 8, PARTS).unwrap()
}

fn open(dir: &Dir, id: Key, cap: usize) -> LargeCycle {
    LargeCycle::open(&dir.0, id, cap as u64, 8, PARTS).unwrap()
}

fn upload(owner: &mut LargeCycle, data: &[u8]) -> io::Result<()> {
    LargeCycle::prepare_large(digest(data), data.len() as u64, Cursor::new(data))?(owner)
}

fn read(mut stream: CycleRead, mut expected: &[u8]) {
    while let Some(chunk) = stream.next_chunk().unwrap() {
        assert!(!chunk.is_empty());
        expected = expected.strip_prefix(&chunk[..]).unwrap();
    }
    assert!(expected.is_empty());
}

fn full_read(owner: &LargeCycle, data: &[u8]) -> CycleRead {
    owner
        .large_read_while(digest(data), data.len() as u64, 0..data.len(), || true)
        .unwrap()
        .unwrap()
}

#[test]
fn fresh_only_and_pin_before_any_cut() {
    let dir = Dir::new();
    let file = dir.0.join(STORE_SEGMENT_FILE);
    fs::write(&file, b"foreign").unwrap();
    assert!(LargeCycle::create(&dir.0, 8192, 8, PARTS).is_err());
    assert_eq!(fs::read(&file).unwrap(), b"foreign");
    fs::remove_file(&file).unwrap();
    let old = Store::open_large(&dir.0, 8192, 8, PARTS, false).unwrap();
    drop(old);
    assert!(LargeCycle::create(&dir.0, 8192, 8, PARTS).is_err());
    assert!(LargeCycle::open(&dir.0, [1; 32], 8192, 8, PARTS).is_err());

    let dir = Dir::new();
    let id = create(&dir, 8192).member_id();
    let file = dir.0.join(STORE_SEGMENT_FILE);
    fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(b"orphan")
        .unwrap();
    assert!(LargeCycle::create(&dir.0, 8192, 8, PARTS).is_err());
    for (pin, cap, count, parts) in [
        ([0; 32], 8192, 8, PARTS),
        ([2; 32], 8192, 8, PARTS),
        (id, 8193, 8, PARTS),
        (id, 8192, 7, PARTS),
        (id, 8192, 8, PARTS + 1),
    ] {
        assert!(LargeCycle::open(&dir.0, pin, cap, count, parts).is_err());
    }
    let extra = dir.0.join("placement.v1");
    fs::write(&extra, []).unwrap();
    assert!(LargeCycle::open(&dir.0, id, 8192, 8, PARTS).is_err());
    fs::remove_file(extra).unwrap();
    assert!(Store::open(&dir.0, 8192, 8, PARTS).is_err());
    assert!(Store::open_large(&dir.0, 8192, 8, PARTS, false).is_err());
    fs::rename(dir.0.join(INDEX), dir.0.join(LARGE_INDEX_FILE)).unwrap();
    assert!(Store::open_large(&dir.0, 8192, 8, PARTS, true).is_err());
    assert!(LargeRetirement::inspect(&dir.0, id, 8192, 8, PARTS, &[([4; 32], 1)]).is_err());
    assert_eq!(fs::read(&file).unwrap(), b"orphan");
    fs::rename(dir.0.join(LARGE_INDEX_FILE), dir.0.join(INDEX)).unwrap();
    assert_eq!(open(&dir, id, 8192).member_id(), id);
    assert_eq!(fs::metadata(file).unwrap().len(), 0);
}

#[test]
fn held_range_and_full_survive_unrelated_reuse_and_refusal() {
    let dir = Dir::new();
    let mut owner = create(&dir, CHUNK + BLOCK);
    let data = vec![7; SIZE];
    let side = [1; BLOCK];
    let other = [2; BLOCK];
    owner.put(digest(&side), &side).unwrap();
    upload(&mut owner, &data).unwrap();
    let full = full_read(&owner, &data);
    let range = CHUNK - 2..CHUNK + 7;
    let partial = owner
        .large_read_while(digest(&data), SIZE as u64, range.clone(), || true)
        .unwrap()
        .unwrap();
    owner.put(digest(&other), &other).unwrap();
    assert!(owner.get(digest(&side), BLOCK as u64).unwrap().is_none());
    let next = vec![9; SIZE];
    assert!(upload(&mut owner, &next).is_err());
    read(full, &data);
    assert!(upload(&mut owner, &next).is_err());
    read(partial, &data[range]);
    upload(&mut owner, &next).unwrap();
    let id = owner.member_id();
    drop(owner);
    let owner = open(&dir, id, CHUNK + BLOCK);
    assert_eq!(
        owner.get(digest(&other), BLOCK as u64).unwrap().unwrap(),
        other
    );
    read(full_read(&owner, &next), &next);
}

// Distinct full-sized CDC chunks, so the physical cap is exact and the
// second packed replay happens after a real four-MiB segment write.
fn unique(seed: u8) -> Vec<u8> {
    let mut data = vec![seed; SIZE];
    for (i, chunk) in data.chunks_mut(CHUNK).enumerate() {
        chunk[0] = i as u8;
    }
    assert!(forge_storage::split(&data).all(|p| p.len() == CHUNK));
    data
}

#[test]
fn interrupted_gap_and_tail_refills_recover_from_authoritative_cut() {
    use super::super::tests::ChangedScratch;
    let first = unique(7);
    let second = unique(9);
    let side = [11; BLOCK];
    let cap = SIZE + BLOCK;
    for gap in [true, false] {
        let dir = Dir::new();
        let mut owner = create(&dir, cap);
        let id = owner.member_id();
        if !gap {
            owner.put(digest(&side), &side).unwrap();
        }
        upload(&mut owner, &first).unwrap();
        if gap {
            owner.put(digest(&side), &side).unwrap();
        }
        let damaged = ChangedScratch {
            input: Cursor::new(&second),
            passes: 0,
        };
        let commit = LargeCycle::prepare_large(digest(&second), SIZE as u64, damaged).unwrap();
        assert_eq!(
            commit(&mut owner).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert!(owner.get(digest(&side), BLOCK as u64).is_err());
        drop(owner);
        let path = dir.0.join(STORE_SEGMENT_FILE);
        let file = fs::File::open(&path).unwrap();
        let mut sample = [0; 64];
        std::os::unix::fs::FileExt::read_exact_at(
            &file,
            &mut sample,
            if gap { 0 } else { BLOCK as u64 },
        )
        .unwrap();
        assert_eq!(sample, second[..64]);
        assert_eq!(
            file.metadata().unwrap().len() as usize,
            if gap { cap } else { BLOCK + GROUP_BYTES }
        );
        let mut owner = open(&dir, id, cap);
        assert_eq!(owner.live.parts, 1);
        assert_eq!(
            owner.get(digest(&side), BLOCK as u64).unwrap().unwrap(),
            side
        );
        for data in [&first, &second] {
            assert!(
                owner
                    .large_read_while(digest(data), SIZE as u64, 0..1, || true)
                    .unwrap()
                    .is_none()
            );
        }
        if gap {
            assert_eq!(owner.live.gap, 0..SIZE as u64);
        } else {
            assert_eq!(file.metadata().unwrap().len(), BLOCK as u64);
        }
        upload(&mut owner, &second).unwrap();
        assert_eq!(file.metadata().unwrap().len(), cap as u64);
        drop(owner);
        let owner = open(&dir, id, cap);
        read(full_read(&owner, &second), &second);
        assert_eq!(
            owner.get(digest(&side), BLOCK as u64).unwrap().unwrap(),
            side
        );
    }
}

#[test]
fn replay_enospc_after_retirement_is_not_pressure_refusal() {
    use std::sync::atomic::AtomicUsize;

    struct Replay<'a> {
        input: Cursor<&'a [u8]>,
        scanned: bool,
    }

    impl Seek for Replay<'_> {
        fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
            self.input.seek(position)
        }
    }

    impl Read for Replay<'_> {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            if self.scanned {
                return Err(Error::from_raw_os_error(
                    rustix::io::Errno::NOSPC.raw_os_error(),
                ));
            }
            let size = self.input.read(bytes)?;
            self.scanned = size == 0;
            Ok(size)
        }
    }

    let dir = Dir::new();
    let cap = CHUNK + BLOCK;
    let mut owner = create(&dir, cap);
    let id = owner.member_id();
    let side = [3; BLOCK];
    let victim = vec![9; CHUNK];
    let probe = [5; BLOCK];
    let next = vec![7; SIZE];
    let side_key = digest(&side);
    let victim_key = digest(&victim);
    let probe_key = digest(&probe);
    let next_key = digest(&next);
    owner.put(side_key, &side).unwrap();
    owner.put(victim_key, &victim).unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let notice = calls.clone();
    owner.on_commit_failure(move || {
        notice.fetch_add(1, Relaxed);
    });

    // A full store with two hot residents refuses without a persistent cut.
    assert_eq!(owner.get(side_key, BLOCK as u64).unwrap().unwrap(), side);
    assert_eq!(
        owner.get(victim_key, CHUNK as u64).unwrap().unwrap(),
        victim
    );
    let before = owner.inventory_summary().unwrap();
    let [refusal]: [io::Result<()>; 1] = owner
        .put_batch(&[(probe_key, &probe)])
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(refusal.unwrap_err().kind(), ErrorKind::StorageFull);
    assert_eq!(calls.load(Relaxed), 0);
    assert_eq!(owner.inventory_summary().unwrap(), before);
    assert!(owner.contains(victim_key, CHUNK as u64).unwrap());
    assert!(!owner.contains(probe_key, BLOCK as u64).unwrap());
    // Keep the sidecar hot, leaving only the tail victim eligible.
    assert_eq!(owner.get(side_key, BLOCK as u64).unwrap().unwrap(), side);

    let replay = Replay {
        input: Cursor::new(next.as_slice()),
        scanned: false,
    };
    let admit = LargeCycle::prepare_large(next_key, SIZE as u64, replay).unwrap();
    let error = admit(&mut owner).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Other, "{error:?}");
    assert_eq!(
        error
            .get_ref()
            .and_then(|cause| cause.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error),
        Some(rustix::io::Errno::NOSPC.raw_os_error())
    );
    assert_eq!(calls.load(Relaxed), 1);
    assert!(owner.get(side_key, BLOCK as u64).is_err());
    assert!(owner.put_batch(&[(probe_key, &probe)]).is_err());
    assert_eq!(calls.load(Relaxed), 1);
    drop(owner);

    let owner = open(&dir, id, cap);
    assert_eq!(owner.member_id(), id);
    assert_eq!(owner.get(side_key, BLOCK as u64).unwrap().unwrap(), side);
    assert!(!owner.contains(victim_key, CHUNK as u64).unwrap());
    assert!(!owner.contains(next_key, SIZE as u64).unwrap());
    assert!(!owner.contains(probe_key, BLOCK as u64).unwrap());
    let summary = owner.inventory_summary().unwrap();
    assert_eq!(
        (
            summary.objects,
            summary.cas_parts,
            summary.committed_end,
            summary.indexed_bytes
        ),
        (1, 1, BLOCK as u64, Some(BLOCK as u64))
    );
}

#[test]
fn shared_repeats_survive_refusal_and_last_private_replay() {
    use crate::store::failed_sync::inject;
    let dir = Dir::new();
    let cap = CHUNK * 2;
    let mut owner = create(&dir, cap);
    let id = owner.member_id();
    let shared = vec![7; CHUNK];
    let mut first = vec![9; SIZE];
    first[..CHUNK].copy_from_slice(&shared);
    owner.put(digest(&shared), &shared).unwrap();
    upload(&mut owner, &first).unwrap();
    let io = inject(&mut owner.store, &dir.0);
    let before = io.io_counts();
    upload(&mut owner, &first).unwrap();
    let impossible = unique(7);
    assert_eq!(
        upload(&mut owner, &impossible).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(io.io_counts(), before);
    assert_eq!(
        (
            owner.live.parts,
            owner.live.end(),
            owner.live.refs.len(),
            owner.live.objects.len()
        ),
        (66, cap as u64, 2, 2)
    );
    assert_eq!(owner.live.refs[&(CHUNK as u64)].count, 2);
    assert_eq!(owner.live.refs[&(cap as u64)].count, 64);
    drop(owner);
    let mut owner = open(&dir, id, cap);
    read(full_read(&owner, &first), &first);
    let next = vec![8; SIZE];
    assert_eq!(
        owner.get(digest(&shared), CHUNK as u64).unwrap().unwrap(),
        shared
    );
    assert_eq!(
        upload(&mut owner, &next).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    upload(&mut owner, &next).unwrap();
    drop(owner);
    let owner = open(&dir, id, cap);
    assert_eq!(owner.live.refs[&(CHUNK as u64)].count, 1);
    assert_eq!(owner.live.refs[&(cap as u64)].count, 65);
    read(full_read(&owner, &next), &next);
}

#[test]
fn failed_retirement_commit_fences_writer_before_payload_changes() {
    use crate::store::failed_sync::{Timing, inject};
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let mut owner = create(&dir, BLOCK);
        let id = owner.member_id();
        let first = [7; BLOCK];
        let next = [9; BLOCK];
        owner.put(digest(&first), &first).unwrap();
        let fault = inject(&mut owner.store, &dir.0);
        let stopped = Arc::new(AtomicBool::new(false));
        let notice = stopped.clone();
        owner.on_commit_failure(move || notice.store(true, Relaxed));
        fault.arm(1, timing);
        assert!(owner.put(digest(&next), &next).is_err());
        assert!(fault.fired());
        assert!(stopped.load(Relaxed));
        assert_eq!(fs::read(dir.0.join(STORE_SEGMENT_FILE)).unwrap(), first);
        assert!(owner.get(digest(&first), BLOCK as u64).is_err());
        assert!(owner.put(digest(&next), &next).is_err());
        drop(owner);
        let owner = open(&dir, id, BLOCK);
        assert!(owner.get(digest(&next), BLOCK as u64).unwrap().is_none());
        if let Some(prior) = owner.get(digest(&first), BLOCK as u64).unwrap() {
            assert_eq!(prior, first);
        }
    }
}

#[test]
fn incoming_last_reference_is_restaged_and_warm_manifest_survives() {
    let dir = Dir::new();
    let cap = (2 * CHUNK + BLOCK) as u64;
    let mut owner = LargeCycle::create(&dir.0, cap, 2, PARTS).unwrap();
    let id = owner.member_id();
    let first = vec![7; SIZE];
    let mut second = first.clone();
    second[..CHUNK].fill(9);
    let side = [1; BLOCK];
    upload(&mut owner, &first).unwrap();
    owner.put(digest(&side), &side).unwrap();
    owner.get(digest(&side), BLOCK as u64).unwrap().unwrap();
    // The hot sidecar separates the two spans. Chunk 9 must occupy
    // the hole and chunk 7 must be restaged at the tail.
    upload(&mut owner, &second).unwrap();
    drop(owner);
    let owner = LargeCycle::open(&dir.0, id, cap, 2, PARTS).unwrap();
    let summary = owner.inventory_summary().unwrap();
    assert_eq!(
        (
            summary.objects,
            summary.cas_parts,
            summary.chunks,
            summary.indexed_bytes
        ),
        (2, 66, 3, Some(cap))
    );
    assert_eq!(
        owner.get(digest(&side), BLOCK as u64).unwrap().unwrap(),
        side
    );
    read(full_read(&owner, &second), &second);
    let only = Dir::new();
    let mut owner = LargeCycle::create(&only.0, cap, 1, PARTS).unwrap();
    let id = owner.member_id();
    upload(&mut owner, &first).unwrap();
    upload(&mut owner, &second).unwrap();
    drop(owner);
    let owner = LargeCycle::open(&only.0, id, cap, 1, PARTS).unwrap();
    let summary = owner.inventory_summary().unwrap();
    assert_eq!(
        (
            summary.objects,
            summary.cas_parts,
            summary.chunks,
            summary.indexed_bytes
        ),
        (1, 65, 2, Some((2 * CHUNK) as u64))
    );
    read(full_read(&owner, &second), &second);
}

#[test]
fn bounded_cold_cut_refuses_five_then_refills_four() {
    let dir = Dir::new();
    let mut owner = create(&dir, 5 * BLOCK);
    for byte in 1..=5 {
        let data = [byte; BLOCK];
        owner.put(digest(&data), &data).unwrap();
    }
    let before = owner.inventory_summary().unwrap();
    let five = [6; 5 * BLOCK];
    assert_eq!(
        owner.put(digest(&five), &five).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(before, owner.inventory_summary().unwrap());
    for byte in 1..=5 {
        let data = [byte; BLOCK];
        assert_eq!(
            owner.get(digest(&data), BLOCK as u64).unwrap().unwrap(),
            data
        );
    }
    let fresh = Dir::new();
    let mut owner = create(&fresh, 4 * BLOCK);
    for byte in 1..=4 {
        let data = [byte; BLOCK];
        owner.put(digest(&data), &data).unwrap();
    }
    let four = [7; 4 * BLOCK];
    owner.put(digest(&four), &four).unwrap();
    assert_eq!(owner.inventory_summary().unwrap().objects, 1);
    assert_eq!(
        owner
            .get(digest(&four), four.len() as u64)
            .unwrap()
            .unwrap(),
        four
    );
}

#[test]
fn failed_publication_loses_only_selected_victim_then_reclaims_suffix() {
    use crate::store::failed_sync::inject_with_cache_size;
    let dir = Dir::new();
    let cap = BLOCK + CHUNK;
    let mut owner = create(&dir, cap);
    let id = owner.member_id();
    let side = [3; BLOCK];
    let first = [4; BLOCK];
    let next = vec![9; SIZE];
    owner.put(digest(&side), &side).unwrap();
    owner.put(digest(&first), &first).unwrap();
    let trigger = inject_with_cache_size(&mut owner.store, &dir.0, 0);
    owner.get(digest(&side), BLOCK as u64).unwrap().unwrap();
    let payload = dir.0.join(STORE_SEGMENT_FILE);
    trigger.arm_post_payload_write(&payload, cap as u64);
    assert!(upload(&mut owner, &next).is_err());
    assert!(trigger.write_failed());
    assert!(owner.inventory_summary().is_err());
    drop(owner);
    assert_eq!(fs::metadata(&payload).unwrap().len(), cap as u64);
    let mut owner = open(&dir, id, cap);
    assert_eq!(fs::read(&payload).unwrap(), side);
    assert!(owner.get(digest(&first), BLOCK as u64).unwrap().is_none());
    assert!(
        owner
            .large_read_while(digest(&next), SIZE as u64, 0..1, || true)
            .unwrap()
            .is_none()
    );
    upload(&mut owner, &next).unwrap();
    read(full_read(&owner, &next), &next);
}

#[test]
fn corrupt_live_payload_blocks_recovery_before_orphan_trim() {
    use std::os::unix::fs::FileExt;
    let dir = Dir::new();
    let mut owner = create(&dir, 2 * BLOCK);
    let side = [4; BLOCK];
    owner.put(digest(&side), &side).unwrap();
    let id = owner.member_id();
    let path = dir.0.join(STORE_SEGMENT_FILE);
    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(b"x", 1).unwrap();
    assert_eq!(
        owner.put(digest(&side), &side).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    drop(owner);
    file.write_all_at(b"orphan", BLOCK as u64).unwrap();
    assert!(LargeCycle::open(&dir.0, id, (2 * BLOCK) as u64, 8, PARTS).is_err());
    assert_eq!(file.metadata().unwrap().len(), (BLOCK + 6) as u64);
}

#[test]
fn repeated_turns_preserve_the_hot_sidecar_without_payload_growth() {
    let dir = Dir::new();
    let mut owner = create(&dir, BLOCK * 4);
    let id = owner.member_id();
    let hot = [0; BLOCK];
    owner.put(digest(&hot), &hot).unwrap();
    for n in 1..=48 {
        assert_eq!(owner.get(digest(&hot), BLOCK as u64).unwrap().unwrap(), hot);
        let incoming = [n; BLOCK];
        owner.put(digest(&incoming), &incoming).unwrap();
        let report = owner.inventory_summary().unwrap();
        assert_eq!(report.indexed_bytes, Some(report.objects * BLOCK as u64));
        assert!(report.committed_end <= (4 * BLOCK) as u64);
        if n % 8 == 0 {
            drop(owner);
            owner = open(&dir, id, BLOCK * 4);
            assert_eq!(report, owner.inventory_summary().unwrap());
            assert_eq!(
                owner.get(digest(&incoming), BLOCK as u64).unwrap().unwrap(),
                incoming
            );
        }
    }
}

// Generate a seekable 128 MiB stream without keeping a second payload copy.
#[test]
fn max_stream_reuses_one_extent_and_a_reader_outlives_the_owner() {
    check_stream(false);
}

#[test]
fn max_stream_has_512_distinct_extents_after_gap_and_tail_refill() {
    check_stream(true);
}

fn check_stream(numbered: bool) {
    use sha2::{Digest, Sha256};
    struct Pattern {
        pos: usize,
        numbered: bool,
    }
    impl Read for Pattern {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let offset = self.pos % CHUNK;
            let n = buf
                .len()
                .min(LARGE_OBJECT_LIMIT - self.pos)
                .min(CHUNK - offset);
            buf[..n].fill(7);
            if self.numbered && offset < 2 {
                let serial = ((self.pos / CHUNK) as u16).to_le_bytes();
                let count = (2 - offset).min(n);
                buf[..count].copy_from_slice(&serial[offset..offset + count]);
            }
            self.pos += n;
            Ok(n)
        }
    }
    impl Seek for Pattern {
        fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
            match from {
                SeekFrom::Start(n) if n <= LARGE_OBJECT_LIMIT as u64 => {
                    self.pos = n as usize;
                    Ok(n)
                }
                _ => Err(ErrorKind::InvalidInput.into()),
            }
        }
    }

    let dir = Dir::new();
    let len = LARGE_OBJECT_LIMIT as u64;
    let parts = (LARGE_OBJECT_LIMIT / CHUNK) as u64;
    let unique = if numbered { parts } else { 1 };
    let cap = unique * CHUNK as u64 + BLOCK as u64;
    let mut owner = LargeCycle::create(&dir.0, cap, 2, parts + 1).unwrap();
    let id = owner.member_id();
    let prior = vec![9; CHUNK];
    let side = [1; BLOCK];
    owner.put(digest(&prior), &prior).unwrap();
    owner.put(digest(&side), &side).unwrap();
    owner.get(digest(&side), BLOCK as u64).unwrap().unwrap();
    let mut hash = Sha256::new();
    let mut block = vec![7; CHUNK];
    for index in 0..parts {
        if numbered {
            block[..2].copy_from_slice(&(index as u16).to_le_bytes());
        }
        hash.update(&block);
    }
    let key = Key::from(hash.finalize());
    assert!(LargeCycle::prepare_large(key, len + 1, Pattern { pos: 0, numbered }).is_err());
    LargeCycle::prepare_large(key, len, Pattern { pos: 0, numbered }).unwrap()(&mut owner).unwrap();
    let summary = owner.inventory_summary().unwrap();
    assert_eq!(
        (
            summary.objects,
            summary.chunks,
            summary.cas_parts,
            summary.indexed_bytes
        ),
        (2, unique + 1, parts + 1, Some(cap))
    );
    assert!(owner.get(key, len).is_err());
    let mut held = owner
        .large_read_while(key, len, 0..LARGE_OBJECT_LIMIT, || true)
        .unwrap()
        .unwrap();
    drop(owner);
    assert!(LargeCycle::open(&dir.0, id, cap, 2, parts + 1).is_err());
    for index in 0..parts {
        if numbered {
            block[..2].copy_from_slice(&(index as u16).to_le_bytes());
        }
        assert_eq!(held.next_chunk().unwrap().unwrap(), block);
    }
    assert!(held.next_chunk().unwrap().is_none());
    drop(held);
    let owner = LargeCycle::open(&dir.0, id, cap, 2, parts + 1).unwrap();
    assert_eq!(owner.inventory_summary().unwrap(), summary);
    assert_eq!(
        owner.get(digest(&side), BLOCK as u64).unwrap().unwrap(),
        side
    );
}

#[test]
fn presence_batches_share_one_object_table_and_preserve_exact_checks() {
    use std::cell::Cell;

    let dir = Dir::new();
    let mut owner = create(&dir, 8192);
    let key = digest(b"present");
    let empty = digest(b"");
    owner.put(key, b"present").unwrap();

    for count in [1, 16, 64] {
        let opens = Cell::new(0);
        let mut presence = owner.presence_with(|| {
            opens.set(opens.get() + 1);
            owner.store.presence_index()
        });
        for (key, size, expected) in [(empty, 0, true), (key, 0, false), (key, u64::MAX, false)] {
            assert_eq!(presence(key, size).unwrap(), expected);
        }
        assert_eq!(opens.get(), 0);
        for row in 0..count {
            let (key, size, expected) = match row % 3 {
                0 => (key, 7, true),
                1 => (key, 8, false),
                _ => (digest(b"missing"), 7, false),
            };
            assert_eq!(owner.contains(key, size).unwrap(), expected);
            assert_eq!(presence(key, size).unwrap(), expected);
        }
        assert_eq!(opens.get(), 1, "indexed rows: {count}");
    }

    let new = digest(b"new");
    {
        let mut presence = owner.presence();
        assert!(!presence(new, 3).unwrap());
    }
    owner.put(new, b"new").unwrap();
    assert!(owner.presence()(new, 3).unwrap());

    owner.store.fence_index();
    let mut presence = owner.presence_with(|| panic!("an uncertain index must refuse before open"));
    for (key, size) in [(empty, 0), (key, u64::MAX), (key, 7)] {
        assert!(presence(key, size).is_err());
    }
}
