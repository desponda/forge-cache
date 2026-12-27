use super::*;
use crate::store::cas_dir::Dir;

#[test]
fn prepared_batch_keeps_invalid_positions_and_still_reads_duplicate_bytes() {
    use std::os::unix::fs::FileExt;

    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 1 << 20, 8, 64).unwrap();
    let resident = vec![23; 128 * 1024];
    let key = digest(&resident);
    store.put(key, &resident).unwrap();
    let fresh = vec![77; resident.len()];
    let fresh_key = digest(&fresh);
    let mut inputs = [
        BatchInput::new(key, vec![24; resident.len()]),
        BatchInput::new(key, resident.clone()),
        BatchInput::new(fresh_key, fresh.clone()),
    ];
    for input in &mut inputs {
        input.prevalidate();
    }
    let before = store.input_work.snapshot();
    let outcomes = store
        .put_batch_inputs(&[&inputs[0], &inputs[1], &inputs[2]])
        .unwrap();
    assert_eq!(outcomes.len(), 3);
    assert_eq!(
        outcomes[0].as_ref().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(outcomes[1].is_ok() && outcomes[2].is_ok());
    assert_eq!(store.input_work.snapshot()[2], before[2]);
    assert_eq!(
        store.get(fresh_key, fresh.len() as u64).unwrap(),
        Some(fresh)
    );

    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap()
        .write_all_at(&[24], 0)
        .unwrap();
    let outcomes = store.put_batch_inputs(&[&inputs[0]]).unwrap();
    assert_eq!(
        outcomes[0].as_ref().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        store.put_batch_inputs(&[&inputs[1]]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn prepared_batch_refuses_redb_previous_io_before_returning_item_results() {
    use redb::{StorageError, TransactionError};

    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 1 << 20, 8, 64).unwrap();
    let bytes = vec![19; 128 * 1024];
    let key = digest(&bytes);
    store.put(key, &bytes).unwrap();
    let mut good = BatchInput::new(key, bytes);
    let mut bad = BatchInput::new(key, vec![20; 128 * 1024]);
    good.prevalidate();
    bad.prevalidate();

    let fault = failed_sync::inject(&mut store, &dir.0);
    fault.arm(1, failed_sync::Timing::Before);
    let mut tx = store.db.begin_write().unwrap();
    tx.set_durability(Durability::Immediate);
    tx.open_table(USAGE).unwrap().insert(2, (1, 1)).unwrap();
    assert!(tx.commit().is_err() && fault.fired());
    assert!(matches!(
        store.db.begin_write(),
        Err(TransactionError::Storage(StorageError::PreviousIo))
    ));
    assert!(!store.uncertain);
    let error = store.put_batch_inputs(&[&bad, &good]).unwrap_err();
    assert!(index_io_error(&error));
    assert!(store.uncertain);
}

#[test]
fn repeated_and_shared_chunks_with_unpublished_tail() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 3, 5).unwrap();
    assert_eq!(s.audit(None).unwrap().end, 0);
    let a = vec![7; 262144];
    let b = vec![8; 262144];
    let ab = [a.as_slice(), a.as_slice(), b.as_slice()].concat();
    s.put(digest(&ab), &ab).unwrap();
    s.put(digest(&a), &a).unwrap();
    s.put_action([3; 32], 2, b"x").unwrap();
    s.payload.append(b"tail").unwrap();
    drop(s);
    let s = Store::open(&dir.0, 1 << 20, 3, 5).unwrap();
    let mut visited = Vec::new();
    let r = s
        .audit_with_actions(Some(digest(&ab)), |key, size, data| {
            visited.push((key, size, data.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(visited, vec![([3; 32], 2, b"x".to_vec())]);
    assert!(s.verified.iter().all(|m| m.lock().unwrap().is_none()));
    assert_eq!(
        (r.parts, r.end, r.action_bytes, r.actions),
        (4, 524288, 1, 1)
    );
    let v = r.victim.unwrap();
    assert_eq!((v.parts, v.remaining_end), (3, 262144));
    assert_eq!(v.exclusive, vec![digest(&b)]);
    assert!(
        s.audit(Some(digest(&a)))
            .unwrap()
            .victim
            .unwrap()
            .exclusive
            .is_empty()
    );
    assert!(s.audit(Some([0; 32])).unwrap().victim.is_none());
    assert_eq!(s.payload.len(), 524292);
    assert_eq!(s.get(digest(&ab), ab.len() as u64).unwrap().unwrap(), ab);
}

#[test]
fn reject_inconsistent_snapshots() {
    for fault in 0..13 {
        let dir = Dir::new();
        let mut s = Store::open(&dir.0, 1024, 4, 8).unwrap();
        let k = digest(b"abc");
        let h = digest(b"bc");
        s.put(k, b"abc").unwrap();
        s.put(h, b"bc").unwrap();
        s.put_action(k, 3, b"x").unwrap();
        let tx = s.db.begin_write().unwrap();
        {
            let mut chunks = tx.open_table(CHUNKS).unwrap();
            let mut usage = tx.open_table(USAGE).unwrap();
            let mut objects = tx.open_table(OBJECTS).unwrap();
            match fault {
                0 => {
                    usage.insert(0, (3, 5)).unwrap();
                }
                1 => {
                    usage.insert(0, (2, 4)).unwrap();
                }
                2 => {
                    usage.insert(1, (1, 0)).unwrap();
                }
                3 => {
                    usage.insert(2, (0, 0)).unwrap();
                }
                4 => {
                    chunks.remove(&k).unwrap();
                }
                5 => {
                    objects.remove(&k).unwrap();
                    usage.insert(0, (1, 5)).unwrap();
                }
                6 => {
                    chunks.insert(&h, (1, 2)).unwrap();
                    usage.insert(0, (2, 3)).unwrap();
                }
                7 => {
                    chunks.insert(&h, (u64::MAX, 2)).unwrap();
                }
                8 => {
                    objects.insert(&k, (2, h.as_slice())).unwrap();
                }
                9 => {
                    objects.insert(&h, (3, k.as_slice())).unwrap();
                }
                10 => {
                    objects.insert(&h, (2, &h[..31])).unwrap();
                }
                11 => {
                    chunks.insert(&h, (0, 2)).unwrap();
                }
                _ => {
                    tx.open_table(ACTIONS)
                        .unwrap()
                        .insert((&k, 3), (&h, b"x".as_slice()))
                        .unwrap();
                }
            }
        }
        tx.commit().unwrap();
        assert_eq!(
            s.audit(Some(k)).unwrap_err().kind(),
            ErrorKind::InvalidData,
            "fault {fault}"
        );
    }
}

#[test]
fn matching_digests_do_not_excuse_noncanonical_cdc_or_an_orphan() {
    for orphan in [false, true] {
        let dir = Dir::new();
        let mut s = Store::open(&dir.0, 1 << 20, 4, 8).unwrap();
        let a = vec![7; if orphan { 256 << 10 } else { 16 << 10 }];
        let b = vec![8; 16 << 10];
        let keys = [digest(&a), digest(&b)];
        for (key, data) in keys.iter().zip([&a, &b]) {
            s.put(*key, data).unwrap();
        }
        let tx = s.db.begin_write().unwrap();
        {
            let mut table = tx.open_table(OBJECTS).unwrap();
            for key in &keys {
                table.remove(key).unwrap();
            }
            let second = if orphan { &a } else { &b };
            let data = [a.as_slice(), second.as_slice()].concat();
            let manifest = [keys[0], digest(second)];
            table
                .insert(&digest(&data), (data.len() as u32, manifest.as_flattened()))
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(s.audit(None).unwrap_err().kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn selective_eviction_preserves_shared_chunks_and_hot_action_after_restart() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 4, 6).unwrap();
    let hot = vec![7; 262144];
    let cold = [hot.as_slice(), hot.as_slice(), &vec![8; 262144]].concat();
    let h = digest(&hot);
    let c = digest(&cold);
    s.put(h, &hot).unwrap();
    s.put(c, &cold).unwrap();
    s.put_action(h, 1, b"hot").unwrap();
    s.put_action(h, 2, b"cold").unwrap();
    let decode = |bytes: &[u8]| match bytes {
        b"hot" => Ok(vec![(h, 262144)]),
        b"cold" => Ok(vec![(h, 262144), (c, 786432), (c, 786432)]),
        _ => Err(corrupt()),
    };
    let e = s.evict_metadata(c, decode).unwrap().unwrap();
    assert_eq!((e.invalidations, e.remaining_end), (1, 262144));
    assert!(s.evict_metadata(c, decode).unwrap().is_none());
    drop(s);
    let s = Store::open(&dir.0, 1 << 20, 4, 6).unwrap();
    let r = s.audit(None).unwrap();
    assert_eq!(
        (r.parts, r.end, r.actions, r.action_bytes),
        (1, 262144, 1, 3)
    );
    assert_eq!(s.payload.len(), 524288);
    assert_eq!(s.get(h, 262144).unwrap().unwrap(), hot);
    assert!(s.get(c, 786432).unwrap().is_none());
    assert_eq!(s.get_action(h, 1).unwrap().unwrap(), b"hot");
    assert!(s.get_action(h, 2).unwrap().is_none());
}

#[test]
fn dependency_error_aborts_before_any_metadata_changes() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1024, 3, 3).unwrap();
    let key = digest(b"x");
    s.put(key, b"x").unwrap();
    s.put_action(key, 1, b"a").unwrap();
    s.put_action(key, 2, b"b").unwrap();
    for failure in [
        Err(corrupt()),
        Ok(vec![(key, 2)]),
        Ok(vec![([0; 32], 1)]),
        Ok(vec![(key, 1); 4099]),
    ] {
        let mut bad = Some(failure);
        assert!(
            s.evict_metadata(key, |data| if data == b"a" {
                Ok(vec![(key, 1)])
            } else {
                bad.take().unwrap()
            })
            .is_err()
        );
        let r = s.audit(None).unwrap();
        assert_eq!((r.parts, r.actions, r.action_bytes), (1, 2, 2));
        assert_eq!(s.get(key, 1).unwrap().unwrap(), b"x");
    }
}

#[test]
fn final_owner_leaves_unpublished_bytes_charged() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 3, 1, 1).unwrap();
    let k = digest(b"abc");
    s.put(k, b"abc").unwrap();
    let e = s.evict_metadata(k, |_| unreachable!()).unwrap().unwrap();
    assert_eq!((e.invalidations, e.remaining_end), (0, 0));
    assert_eq!(s.audit(None).unwrap().parts, 0);
    assert_eq!(s.put(k, b"abc").unwrap_err().kind(), ErrorKind::StorageFull);
    assert_eq!(s.payload.len(), 3);
}

#[test]
fn audit_rejects_damage_after_cached_read_and_out_of_band_growth() {
    use std::os::unix::fs::FileExt;
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 2, 3).unwrap();
    let data = vec![7; 524288];
    let k = digest(&data);
    s.put(k, &data).unwrap();
    s.get(k, data.len() as u64).unwrap().unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    file.write_all_at(b"x", 0).unwrap();
    assert!(s.evict_metadata(k, |_| unreachable!()).is_err());
    file.write_all_at(&[7], 0).unwrap();
    s.audit(None).unwrap();
    file.set_len(262145).unwrap();
    assert!(s.audit(None).is_err());
}

#[test]
fn explicit_audit_budget_precedes_manifest_traversal() {
    let dir = Dir::new();
    let s = Store::open(&dir.0, 1024, 1, MAX_ROWS + 1).unwrap();
    let tx = s.db.begin_write().unwrap();
    tx.open_table(USAGE)
        .unwrap()
        .insert(0, (MAX_ROWS + 1, 0))
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(s.audit(None).unwrap_err().kind(), ErrorKind::StorageFull);
}

#[test]
fn cumulative_dependency_budget_aborts_even_with_repeated_refs() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 128, 66, 66).unwrap();
    let key = digest(b"x");
    s.put(key, b"x").unwrap();
    for size in 0..65 {
        s.put_action(key, size, b"x").unwrap();
    }
    let error = s
        .evict_metadata(key, |_| Ok(vec![(key, 1); 4096]))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::StorageFull);
    let r = s.audit(None).unwrap();
    assert_eq!((r.parts, r.actions, r.action_bytes), (1, 65, 65));
}

#[test]
fn unknown_owners_prevent_maintenance() {
    for multi in [true, false] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 128, 4, 4).unwrap();
        let mut db = open();
        let key = digest(b"a");
        db.put(key, b"a").unwrap();
        db.payload.append(b"tail").unwrap();
        let tx = db.db.begin_write().unwrap();
        if multi {
            tx.open_multimap_table(redb::MultimapTableDefinition::<u8, u8>::new("future"))
                .unwrap();
        } else {
            tx.open_table(TableDefinition::<u8, u8>::new("future"))
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(db.trim().unwrap_err().kind(), ErrorKind::InvalidData);
        assert_eq!(
            db.evict(key, |_| unreachable!()).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        drop(db);
        let db = open();
        assert_eq!(db.payload.len(), 5);
        assert_eq!(db.get(key, 1).unwrap().unwrap(), b"a");
    }
}

#[test]
fn relocation_is_recoverable_on_both_sides_of_publication() {
    for published in [false, true] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 1 << 20, 8, 16).unwrap();
        let mut s = open();
        let a = vec![7; 262144];
        let b = vec![8; 262144];
        let mixed = [&b[..], &b[..]].concat();
        for data in [&a, &b, &mixed] {
            s.put(digest(data), data).unwrap();
        }
        s.put_action([7; 32], 1, b"keep").unwrap();
        assert_eq!(
            s.evict(digest(&a), |_| Ok(vec![(digest(&b), 262144)]))
                .unwrap(),
            Some((0, 0))
        );
        assert!(
            s.compact_inner(|after| if published == after {
                Err(io::Error::other("cut"))
            } else {
                Ok(())
            })
            .is_err()
        );
        let mut s = open();
        assert_eq!(s.payload.len(), 524288);
        assert_eq!(
            s.audit(None).unwrap().end,
            if published { 262144 } else { 524288 }
        );
        assert_eq!(s.get(digest(&mixed), 524288).unwrap().unwrap(), mixed);
        assert_eq!(s.get_action([7; 32], 1).unwrap().unwrap(), b"keep");
        if published {
            assert_eq!(s.trim().unwrap(), 262144);
            drop(s);
        } else {
            assert_eq!(s.compact().unwrap(), (262144, 262144));
        }
        assert_eq!(open().compact().unwrap(), (0, 0));
        assert_eq!(open().get(digest(&b), 262144).unwrap().unwrap(), b);
    }
}

#[test]
fn relocation_respects_original_gaps_and_budget() {
    let m = 262144u64;
    let ranges: Vec<_> = (20..40)
        .map(|i| (i * m, (i + 1) * m, [i as u8; 32]))
        .collect();
    let (moves, end) = plan(&ranges);
    assert_eq!(moves.len(), 16);
    assert_eq!(end, 24 * m);
    assert!(moves.iter().all(|(_, dest)| *dest < 20 * m));
    let ranges = [(0, 1, [1; 32]), (8191, 8192, [2; 32])];
    assert!(plan(&ranges).0.is_empty());
    let ranges = [(4096, 8192, [1; 32]), (8192, 12288, [2; 32])];
    let (moves, end) = plan(&ranges);
    assert_eq!(moves.len(), 1);
    assert_eq!(end, 8192);
    let ranges: Vec<_> = (64u64..134)
        .map(|i| (i * 4096, (i + 1) * 4096, [i as u8; 32]))
        .collect();
    assert_eq!(plan(&ranges).0.len(), 64);
}
#[test]
fn relocation_preserves_both_layouts() {
    // Model whole free blocks independently. Keep all old blocks occupied until publication.
    const B: u64 = 4096;
    let mut seed = 73u32;
    let mut next = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        u64::from(seed >> 8)
    };
    for case in 0..512 {
        let mut ranges = Vec::new();
        let mut cursor = 0;
        for i in 0..next() % 128 {
            let start = cursor + next() % (B * 16);
            cursor = start + 1 + next() % (B * 12);
            ranges.push((start, cursor, [i as u8; 32]));
        }
        let (moves, end) = plan(&ranges);
        assert!(moves.len() <= ranges.len().min(64));
        let mut free = vec![true; cursor.div_ceil(B) as usize];
        for &(start, stop, _) in &ranges {
            free[(start / B) as usize..stop.div_ceil(B) as usize].fill(false);
        }
        let mut gaps = 0;
        let mut inside = false;
        for bit in &mut free {
            if *bit && !inside {
                gaps += 1;
            }
            inside = *bit;
            *bit &= gaps <= 64;
        }
        let mut expected = 0;
        let mut highest = 0;
        let mut bytes = 0;
        for (i, &(src, stop, key)) in ranges.iter().rev().enumerate() {
            let len = stop - src;
            let blocks = len.div_ceil(B) as usize;
            let fit = if i < 64 && bytes + len <= 4 << 20 && highest <= src {
                free[..(src / B) as usize]
                    .windows(blocks)
                    .position(|w| w.iter().all(|b| *b))
            } else {
                None
            };
            let Some(pos) = fit else {
                assert_eq!(moves.len(), i, "case {case}");
                expected = expected.max(stop);
                break;
            };
            let (loc, dest) = &moves[i];
            assert_eq!(
                (loc.offset, u64::from(loc.len), loc.digest),
                (src, len, key)
            );
            assert_eq!(*dest, pos as u64 * B);
            free[pos..pos + blocks].fill(false);
            highest = highest.max((pos + blocks) as u64 * B);
            expected = expected.max(*dest + len);
            bytes += len;
        }
        assert_eq!(end, expected);
        assert!(end + bytes <= cursor);
    }
}

#[test]
fn relocation_ignores_the_sixty_fifth_gap() {
    let mut ranges: Vec<_> = (0..64u64)
        .map(|i| (8192 * i + 4096, 8192 * (i + 1), [i as u8; 32]))
        .collect();
    let tail = 64 * 8192 + 8192;
    ranges.push((tail, tail + 8192, [64; 32]));
    assert!(plan(&ranges).0.is_empty());
}
#[test]
fn relocation_keeps_old_bytes_until_trim_and_reopens_the_published_layout() {
    for committed in [false, true] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 24576, 8, 8).unwrap();
        let mut db = open();
        let hole = vec![1; 12288];
        let kept = vec![2; 4096];
        let first = vec![3; 4095];
        let last = vec![4; 4097];
        for data in [&hole, &kept, &first, &last] {
            db.put(digest(data), data).unwrap();
        }
        db.evict(digest(&hole), |_| unreachable!()).unwrap();
        let mut reached = false;
        let cut = db.compact_inner(|after| {
            if after == committed {
                reached = true;
                return Err(io::Error::other("cut"));
            }
            Ok(())
        });
        assert!(cut.is_err() && reached);
        let file = dir.0.join("payload.v1.seg");
        let bytes = std::fs::read(&file).unwrap();
        assert_eq!(bytes.len(), 24576);
        assert_eq!(&bytes[..4097], last);
        assert_eq!(&bytes[8192..12287], first);
        assert_eq!(&bytes[12288..16384], kept);
        assert_eq!(&bytes[16384..20479], first);
        assert_eq!(&bytes[20479..], last);

        // Destroy the abandoned copy only. Neither published layout may depend on it.
        use std::os::unix::fs::FileExt;
        let stale = if committed { 16384 } else { 8192 };
        let f = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        f.write_all_at(b"x", stale).unwrap();
        f.sync_all().unwrap();
        drop(f);
        let mut db = open();
        assert_eq!(db.trim().unwrap(), if committed { 8192 } else { 0 });
        if !committed {
            assert_eq!(db.compact().unwrap(), (8192, 8192));
        } else {
            drop(db);
        }
        let db = open();
        assert_eq!(db.audit(None).unwrap().end, 16384);
        for data in [&kept, &first, &last] {
            assert_eq!(
                &db.get(digest(data), data.len() as u64).unwrap().unwrap(),
                data
            );
        }
    }
}

#[test]
fn ownership_matches_surviving_manifests() {
    // Each of five physical positions is a hole, retained only, victim only,
    // repeated by the victim, or repeated and shared. Keys run opposite to ends.
    for mut layout in 0..5u32.pow(5) {
        let mut refs = BTreeMap::new();
        let mut parts = Vec::new();
        let mut exclusive = Vec::new();
        let mut remaining_end = 0;
        for i in 1..=5 {
            let stop = u64::from(i) * 7;
            let key = [6 - i; 32];
            let (victim, retained) =
                [(0, 0), (0, 1), (1, 0), (2, 0), (2, 1)][(layout % 5) as usize];
            layout /= 5;
            if victim + retained != 0 {
                refs.insert(
                    stop,
                    Extent {
                        digest: key,
                        len: 7,
                        count: victim + retained,
                    },
                );
            }
            if retained != 0 {
                remaining_end = stop;
            } else if victim != 0 {
                exclusive.push(key);
            }
            for _ in 0..victim {
                parts.push((stop, key, 7));
            }
        }
        let half = parts.len() / 2;
        parts.rotate_left(half);
        exclusive.sort_unstable();
        let plan = victim_plan(&refs, &mut parts).unwrap();
        assert_eq!(plan.parts, parts.len() as u64);
        assert_eq!(plan.remaining_end, remaining_end);
        assert_eq!(plan.exclusive, exclusive);
    }
}

#[test]
fn reject_inconsistent_victim_references() {
    let refs = BTreeMap::from([(
        7,
        Extent {
            digest: [0; 32],
            len: 7,
            count: 2,
        },
    )]);
    assert!(victim_plan(&refs, &mut [(8, [0; 32], 7)]).is_err());
    assert!(victim_plan(&refs, &mut [(7, [0; 32], 7); 3]).is_err());
    assert!(victim_plan(&refs, &mut [(7, [0; 32], 7), (7, [1; 32], 7)]).is_err());
    assert!(victim_plan(&refs, &mut [(7, [0; 32], 6)]).is_err());
}

#[test]
fn orphan_cannot_alias_a_repeated_chunk_end() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 4, 8).unwrap();
    let data = vec![7; 2 * 262144];
    let key = digest(&data);
    s.put(key, &data).unwrap();
    assert_eq!(s.audit(None).unwrap().parts, 2);
    let tx = s.db.begin_write().unwrap();
    tx.open_table(CHUNKS)
        .unwrap()
        .insert(&digest(&[7]), (262143, 1))
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(
        s.evict(key, |_| Ok(vec![])).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(s.payload.len(), 262144);
    assert_eq!(s.get(key, data.len() as u64).unwrap().unwrap(), data);
}

#[test]
fn batch_offsets_skip_rejected_and_reused_parts_across_groups() {
    let dir = Dir::new();
    let block = vec![7; 262144];
    let shared = [block.as_slice(), b"tail"].concat();
    let overflow = [block.as_slice(), b"oversized"].concat();
    let keys: Vec<_> = (0..63u8).map(|n| [n]).collect();
    let mut items: Vec<_> = keys.iter().map(|k| (digest(k), k.as_slice())).collect();
    let key = digest(&block);
    items.extend_from_slice(&[
        (key, b"bad"),
        (digest(&overflow), &overflow),
        (key, &block),
        (key, &block),
        (digest(&shared), &shared),
    ]);
    let cap = (keys.len() + shared.len()) as u64;
    let open = || Store::open(&dir.0, cap, 65, 66).unwrap();
    let mut s = open();
    let results = s.put_batch(&items).unwrap();
    assert!(results[..63].iter().all(Result::is_ok));
    assert_eq!(
        results[63].as_ref().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        results[64].as_ref().unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert!(results[65..].iter().all(Result::is_ok));
    drop(s);
    let s = open();
    assert_eq!(s.audit(None).unwrap().end, cap);
    assert_eq!(
        s.get(digest(&shared), shared.len() as u64)
            .unwrap()
            .unwrap(),
        shared
    );
    assert!(
        !s.contains(digest(&overflow), overflow.len() as u64)
            .unwrap()
    );
}

#[test]
fn preview_distinguishes_exclusive_chunks_from_truncation() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 2 << 20, 8, 16).unwrap();
    let shared = vec![7; 262144];
    let private = vec![8; 262144];
    let data = [shared.as_slice(), &private, &private].concat();
    let key = digest(&data);
    store.put(digest(&shared), &shared).unwrap();
    store.put(digest(b"gap"), b"gap").unwrap();
    store.put(key, &data).unwrap();
    store.put_action(key, 1, b"drop").unwrap();
    store.put_action(key, 2, b"keep").unwrap();
    let decode = |bytes: &[u8]| match bytes {
        b"drop" => Ok(vec![(key, 786432); 2]),
        b"keep" => Ok(vec![(digest(&shared), 262144)]),
        _ => Err(corrupt()),
    };
    let gap = store
        .preview_eviction(digest(b"gap"), decode)
        .unwrap()
        .unwrap();
    assert_eq!((gap.exclusive_bytes, gap.reclaimable_bytes), (3, 0));
    assert_eq!(store.evict(digest(b"gap"), decode).unwrap(), Some((0, 0)));
    store.payload.append(b"tail").unwrap();
    let expected = EvictionPreview {
        parts: 3,
        exclusive_chunks: 1,
        exclusive_bytes: 262144,
        invalidations: 1,
        action_bytes: 4,
        reclaimable_bytes: 262144 + 3 + 4,
    };
    for _ in 0..2 {
        assert_eq!(store.preview_eviction(key, decode).unwrap(), Some(expected));
    }
    assert!(
        store
            .preview_eviction(digest(b""), decode)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.payload.len(), 524288 + 3 + 4);
    assert_eq!(store.get_action(key, 1).unwrap().unwrap(), b"drop");
    assert_eq!(store.get(key, data.len() as u64).unwrap().unwrap(), data);
    // A later admission pins the old suffix. Eviction must recompute the plan.
    store.put(digest(b"later"), b"later").unwrap();
    assert_eq!(store.evict(key, decode).unwrap(), Some((1, 0)));
    assert!(store.preview_eviction(key, decode).unwrap().is_none());
    assert_eq!(store.get_action(key, 2).unwrap().unwrap(), b"keep");
}

#[test]
fn preview_requires_a_complete_dependency_audit_even_on_miss() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 1024, 2, 2).unwrap();
    store.put_action([7; 32], 1, b"bad").unwrap();
    let missing = digest(b"missing");
    let err = store
        .preview_eviction(missing, |_| Ok(vec![(missing, 7)]))
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(store.get_action([7; 32], 1).unwrap().unwrap(), b"bad");
}

#[cfg(target_os = "linux")]
#[path = "tests/buffered_gap_mixed.rs"]
mod buffered_gap_mixed;
#[path = "tests/gap.rs"]
mod gap;
#[path = "tests/gap_group.rs"]
mod gap_group;
#[cfg(target_os = "linux")]
#[path = "tests/gap_reuse.rs"]
mod gap_reuse;
#[path = "tests/retained_refill.rs"]
mod retained_refill;
#[path = "tests/tracked_gap_fault.rs"]
mod tracked_gap_fault;

// A concurrently starting child inherits open segment locks until exec.
// Keep that brief window disjoint from a fault fixture's close and
// immediate reopen. Never retry a failed open or wait for a child here.
static SPAWN_FENCE: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(target_os = "linux")]
#[test]
fn inherited_segment_lock_blocks_reopen_until_the_last_descriptor_closes() {
    use std::process::{Command, Stdio};

    let dir = Dir::new();
    drop(Store::open(&dir.0, 128, 8, 16).unwrap());
    let segment = std::fs::File::open(dir.0.join("payload.v1.seg")).unwrap();
    segment.try_lock().unwrap();
    let fence = SPAWN_FENCE.lock().unwrap();
    // Make the otherwise brief inheritance interval deterministic. No
    // input is sent. The child holds the descriptor until stdin closes.
    let mut child = Command::new("/bin/cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::from(segment))
        .spawn()
        .unwrap();
    drop(fence);
    let blocked = Store::open(&dir.0, 128, 8, 16).err().map(|e| e.kind());
    assert!(child.wait().unwrap().success());
    assert_eq!(blocked, Some(std::io::ErrorKind::WouldBlock));
    Store::open(&dir.0, 128, 8, 16).expect("reopen after the child closed its descriptor");
}

#[derive(Clone, Copy)]
enum Mutation {
    Publish,
    Replace,
    Evict,
}

fn uncertain_commit(op: Mutation, nth: usize, previous_two_phase: bool) {
    use failed_sync::{Timing, inject};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Each encoded byte names one CAS output, including repeated references.
    fn decode(data: &[u8]) -> io::Result<Vec<(Key, u64)>> {
        Ok(data.iter().map(|&b| (digest(&[b]), 1)).collect())
    }

    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 128, 8, 16);
        let mut db = open().expect("create fresh commit-fault store");
        let (a, b, c, d) = (digest(b"a"), digest(b"b"), digest(b"c"), digest(b"d"));
        let action = digest(b"action");
        db.put(a, b"a").unwrap();
        db.put(b, b"b").unwrap();
        db.put_action(action, 1, b"a").unwrap();
        let fault = inject(&mut db, &dir.0);
        let signals = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&signals);
        db.on_commit_failure(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        db.put_action(action, 2, b"b").unwrap();
        assert_eq!(
            db.put(c, b"d").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(signals.load(Ordering::SeqCst), 0);
        db.enable_ownership_with_actions(decode).unwrap();
        assert_eq!(db.ownership(b).unwrap().unwrap().dependent_actions, Some(1));

        // The previous primary slot determines recovery during phase one.
        let mut tx = db.db.begin_write().unwrap();
        tx.set_durability(Durability::Immediate);
        tx.set_two_phase_commit(previous_two_phase);
        tx.commit().unwrap();
        fault.arm(nth, timing);
        match op {
            Mutation::Publish => assert!(db.put_batch(&[(c, b"c"), (d, b"d")]).is_err()),
            Mutation::Replace => assert!(db.put_action(action, 2, b"aa").is_err()),
            Mutation::Evict => assert!(db.evict(b, decode).is_err()),
        }
        assert!(fault.fired());
        assert_eq!(signals.load(Ordering::SeqCst), 1);
        assert!(db.trim().is_err(), "trim trusted an uncertain revision");
        assert!(db.get(a, 1).is_err(), "read trusted an uncertain revision");
        assert!(db.contains(b, 1).is_err());
        assert!(db.get_action(action, 2).is_err());
        assert!(db.put_action(action, 1, b"a").is_err());
        assert!(db.put(a, b"a").is_err());
        assert!(db.inventory().is_err());
        assert!(db.owners.is_none());
        assert!(db.enable_ownership_with_actions(decode).is_err());
        if !matches!(op, Mutation::Replace) {
            assert!(db.indexed_bytes.is_none());
        }
        let fence = SPAWN_FENCE.lock().unwrap();
        drop(db);
        assert_eq!(signals.load(Ordering::SeqCst), 1);

        // Never truncate on an uncertain deletion, even if the commit survived.
        let physical: &[u8] = if matches!(op, Mutation::Publish) {
            b"abcd"
        } else {
            b"ab"
        };
        assert_eq!(
            std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            physical
        );
        let mut db = open().expect("immediate reopen after commit fault");
        drop(fence);
        db.enable_ownership_with_actions(decode).unwrap();
        let audit = db.audit(None).unwrap();
        assert_eq!(db.get(a, 1).unwrap().as_deref(), Some(b"a".as_slice()));
        assert_eq!(
            db.get_action(action, 1).unwrap().as_deref(),
            Some(b"a".as_slice())
        );

        // An uncertain transaction can publish either complete revision only.
        let second = db.get_action(action, 2).unwrap();
        let result = second.as_deref();
        match op {
            Mutation::Publish => assert_eq!(result, Some(b"b".as_slice())),
            Mutation::Replace => assert!(matches!(result, Some(b"b" | b"aa"))),
            Mutation::Evict => assert!(matches!(result, Some(b"b") | None)),
        }
        let removed = result.is_none();
        let replaced = result == Some(b"aa");
        let added = db.contains(c, 1).unwrap();
        assert!(!added || matches!(op, Mutation::Publish));
        // An injected error after the real final sync loses the acknowledgement,
        // not the revision. The first phase alone has no such guarantee.
        if matches!(timing, Timing::After) {
            match op {
                Mutation::Publish => assert!(added),
                Mutation::Replace => assert!(replaced),
                Mutation::Evict if nth == 2 => assert!(removed),
                Mutation::Evict if previous_two_phase => assert!(!removed),
                Mutation::Evict => {}
            }
        }
        for (key, byte, present) in [(b, b'b', !removed), (c, b'c', added), (d, b'd', added)] {
            assert_eq!(db.get(key, 1).unwrap(), present.then(|| vec![byte]));
        }
        let dependents = |key| db.ownership(key).unwrap().unwrap().dependent_actions;
        assert_eq!(dependents(a), Some(1 + u64::from(replaced)));
        if !removed {
            assert_eq!(dependents(b), Some(u64::from(!replaced)));
        }
        let end = 2 + 2 * u64::from(added) - u64::from(removed);
        assert_eq!(
            (audit.parts, audit.end, audit.indexed_bytes),
            (end, end, end)
        );
        assert_eq!(audit.actions, 2 - u64::from(removed));
        assert_eq!(audit.action_bytes, audit.actions + u64::from(replaced));
        assert_eq!(db.trim().unwrap(), physical.len() as u64 - end);
        assert_eq!(db.trim().unwrap(), 0);
    }
}

#[test]
fn failed_batch_sync_never_partially_publishes() {
    uncertain_commit(Mutation::Publish, 1, false);
}

#[test]
fn failed_action_sync_preserves_a_complete_dependency_set() {
    uncertain_commit(Mutation::Replace, 1, false);
}

#[test]
fn failed_eviction_sync_never_truncates_or_detaches_an_action() {
    for nth in [1, 2] {
        uncertain_commit(Mutation::Evict, nth, false);
        uncertain_commit(Mutation::Evict, nth, true);
    }
}

#[test]
fn failed_tail_commit_keeps_payload_until_recovery() {
    use failed_sync::{Timing, inject};

    for nth in [1, 2] {
        for timing in [Timing::Before, Timing::After] {
            let dir = Dir::new();
            let mut db = Store::open(&dir.0, 128, 8, 16).unwrap();
            let kept = digest(b"kept");
            let tail = digest(b"tail");
            db.put(kept, b"kept").unwrap();
            db.put(tail, b"tail").unwrap();
            let fault = inject(&mut db, &dir.0);
            db.enable_ownership_with_actions(|_| unreachable!())
                .unwrap();

            fault.arm(nth, timing);
            assert!(db.evict_tail(tail, 4).is_err());
            assert!(fault.fired());
            assert!(db.owners.is_none());
            assert!(db.get(kept, 4).is_err());
            assert!(db.trim().is_err());
            drop(db);
            assert_eq!(
                std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
                b"kepttail"
            );

            let mut db = Store::open(&dir.0, 128, 8, 16).unwrap();
            db.enable_ownership_with_actions(|_| unreachable!())
                .unwrap();
            let removed = db.get(tail, 4).unwrap().is_none();
            if nth == 2 && matches!(timing, Timing::After) {
                assert!(removed);
            }
            assert_eq!(db.trim().unwrap(), if removed { 4 } else { 0 });
            assert_eq!(db.get(kept, 4).unwrap().unwrap(), b"kept");
            db.put(tail, b"tail").unwrap();
            assert_eq!(db.evict_tail(tail, 4).unwrap(), Some(4));
            assert_eq!(db.audit(None).unwrap().end, 4);
        }
    }
}

#[test]
fn failed_compaction_sync_recovers_one_complete_layout() {
    use failed_sync::{Timing, inject};

    for nth in [1, 2] {
        for timing in [Timing::Before, Timing::After] {
            let dir = Dir::new();
            let open = || Store::open(&dir.0, 20480 + 32, 8, 8).unwrap();
            let mut db = open();
            let hole = vec![1; 8192];
            let kept = vec![2; 4096];
            let first = vec![3; 4096];
            let last = vec![4; 4096];
            let refill = vec![5; 8192];
            let action = digest(b"action");
            for data in [&hole, &kept, &first, &last] {
                db.put(digest(data), data).unwrap();
            }
            db.evict(digest(&hole), |_| unreachable!()).unwrap();
            db.put_action(action, 6, &digest(&last)).unwrap();
            let fault = inject(&mut db, &dir.0);
            fault.arm(nth, timing);
            assert!(db.compact().is_err());
            assert!(fault.fired());

            // Both physical copies must survive even a lost final acknowledgement.
            let file = dir.0.join("payload.v1.seg");
            let blocks: [&[u8]; 5] = [&last, &first, &kept, &first, &last];
            assert_eq!(std::fs::read(&file).unwrap(), blocks.concat());
            let check = |db: &Store| {
                for data in [&kept, &first, &last] {
                    assert_eq!(&db.get(digest(data), 4096).unwrap().unwrap(), data);
                }
                assert_eq!(db.get_action(action, 6).unwrap().unwrap(), digest(&last));
                assert!(db.get(digest(&hole), 8192).unwrap().is_none());
            };
            let mut db = open();
            let end = db.audit(None).unwrap().end;
            let moved = end == 12288;
            if nth == 2 && matches!(timing, Timing::After) {
                assert!(moved);
            }
            {
                let tx = db.db.begin_read().unwrap();
                let chunks = tx.open_table(CHUNKS).unwrap();
                let offset = |data: &[u8]| chunks.get(&digest(data)).unwrap().unwrap().value().0;
                let layout = (offset(&first), offset(&last), end);
                assert!(matches!(layout, (12288, 16384, 20480) | (4096, 0, 12288)));
            }
            check(&db);
            assert_eq!(db.trim().unwrap(), 20480 - end);
            assert_eq!(db.trim().unwrap(), 0);
            if !moved {
                assert_eq!(db.compact().unwrap(), (8192, 8192));
                db = open();
            }
            db.put(digest(&refill), &refill).unwrap();
            assert_eq!(
                db.put(digest(b"x"), b"x").unwrap_err().kind(),
                ErrorKind::StorageFull
            );
            drop(db);
            let db = open();
            check(&db);
            assert_eq!(db.get(digest(&refill), 8192).unwrap().unwrap(), refill);
            let report = db.audit(None).unwrap();
            assert_eq!((report.end, report.parts, report.actions), (20480, 4, 1));
        }
    }
}

#[path = "tests/admission_fault.rs"]
mod admission_fault;
#[path = "tests/append_commit.rs"]
mod append_commit;

#[path = "tests/fresh_group_failure.rs"]
mod fresh_group_failure;

#[path = "tests/post_payload_index.rs"]
mod post_payload_index;

#[path = "tests/refill_work.rs"]
mod refill_work;

#[path = "tests/repeated_items.rs"]
mod repeated_items;

#[path = "tests/resident_transaction.rs"]
mod resident_transaction;

#[path = "tests/pressure.rs"]
mod pressure;

#[path = "tests/retaining_queue.rs"]
mod retaining_queue;

#[path = "tests/budget.rs"]
mod budget;

#[path = "tests/chunk_alias_compaction.rs"]
mod chunk_alias_compaction;

#[path = "tests/chunk_alias_maintenance.rs"]
mod chunk_alias_maintenance;

#[path = "tests/chunk_mapping_failure.rs"]
mod chunk_mapping_failure;

#[path = "tests/register_interruption.rs"]
mod register_interruption;

#[path = "tests/identity.rs"]
mod identity;

#[test]
fn historical_removal_keeps_unpublished_tail_across_multiple_commits() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 4096, 8, 8).unwrap();
    for bytes in [b"a", b"b", b"c"] {
        store.put(digest(bytes), bytes).unwrap();
    }
    assert!(store.remove_dedicated_cas(digest(b"c")).is_err());
    store
        .enable_ownership_with_actions(|_| Err(corrupt()))
        .unwrap();
    for bytes in [b"c", b"b"] {
        assert!(store.remove_dedicated_cas(digest(bytes)).unwrap());
        assert_eq!(store.payload.len(), 3);
    }
    drop(store);
    let mut store = Store::open(&dir.0, 4096, 8, 8).unwrap();
    assert_eq!(store.audit(None).unwrap().end, 1);
    assert_eq!(store.payload.len(), 3);
    store.put_action([3; 32], 2, b"x").unwrap();
    store.enable_ownership_with_actions(|_| Ok(vec![])).unwrap();
    assert!(store.remove_dedicated_cas(digest(b"a")).is_err());
    assert_eq!(store.get(digest(b"a"), 1).unwrap().unwrap(), b"a");
}
