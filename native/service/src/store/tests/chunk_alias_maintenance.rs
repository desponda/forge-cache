use super::*;

const BLOCK: usize = 256 << 10;
const SHORT: usize = 7 << 10;
const PADDED_SHORT: usize = 8 << 10;
const CAS_BYTES: u64 = (3 * BLOCK + SHORT) as u64;
const ACTION_BYTES: u64 = 40;
const MAX_BYTES: u64 = CAS_BYTES + 3 * ACTION_BYTES;
const MAX_OBJECTS: u64 = 9;
const MAX_PARTS: u64 = 13;

// A and B become a contiguous leading hole. C and the short EOF chunk D
// are retained by both a parent and a standalone one-part object.
const CHUNK_LENGTHS: [usize; 4] = [BLOCK, BLOCK, BLOCK, SHORT];
const MANIFESTS: [&[usize]; 6] = [&[0], &[1], &[2], &[3], &[0, 0, 1, 2], &[2, 3]];
const PARENT: usize = 4;
const KEPT_PARENT: usize = 5;
const ACTION_TARGETS: [usize; 3] = [PARENT, 1, 2];

fn decode_alias_action(bytes: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let (key, len) = bytes.split_at_checked(32).ok_or_else(corrupt)?;
    Ok(vec![(
        key.try_into().map_err(|_| corrupt())?,
        u64::from_le_bytes(len.try_into().map_err(|_| corrupt())?),
    )])
}

struct Corpus {
    objects: [Vec<u8>; 6],
    keys: [Key; 6],
    actions: [(Key, Vec<u8>); 3],
}

impl Corpus {
    fn new() -> Self {
        let chunks: [Vec<u8>; 4] = std::array::from_fn(|i| vec![7 + i as u8; CHUNK_LENGTHS[i]]);
        let objects = MANIFESTS.map(|parts| {
            let data: Vec<u8> = parts
                .iter()
                .flat_map(|&index| chunks[index].iter().copied())
                .collect();
            assert!(
                split(&data).eq(parts.iter().map(|&index| chunks[index].as_slice())),
                "fixture must have the fixed manifest at CDC v1 boundaries"
            );
            data
        });
        let keys = std::array::from_fn(|i| digest(&objects[i]));
        let actions = ACTION_TARGETS.map(|i| {
            let len = objects[i].len() as u64;
            let mut bytes = keys[i].to_vec();
            bytes.extend_from_slice(&len.to_le_bytes());
            (digest(&bytes), bytes)
        });
        Self {
            objects,
            keys,
            actions,
        }
    }

    fn put(&self, store: &mut Store, index: usize) {
        store.put(self.keys[index], &self.objects[index]).unwrap();
    }

    fn check(&self, store: &mut Store, live: [bool; 6], end: u64) {
        store
            .enable_ownership_with_actions(decode_alias_action)
            .unwrap();
        let mut owners = [0usize; 4];
        for (i, &present) in live.iter().enumerate() {
            if present {
                for &part in MANIFESTS[i] {
                    owners[part] += 1;
                }
            }
        }
        let parts = owners.iter().sum::<usize>() as u64;
        let chunks = owners.iter().filter(|&&count| count != 0).count() as u64;
        let bytes: u64 = owners
            .iter()
            .zip(CHUNK_LENGTHS)
            .filter_map(|(&count, len)| (count != 0).then_some(len as u64))
            .sum();
        let actions = ACTION_TARGETS.iter().filter(|&&i| live[i]).count() as u64;
        let objects = live.iter().filter(|&&present| present).count() as u64;
        let summary = store.inventory_summary().unwrap();
        assert_eq!(
            (summary.objects, summary.chunks, summary.cas_parts),
            (objects, chunks, parts)
        );
        assert_eq!(
            (
                summary.indexed_bytes,
                summary.committed_end,
                summary.tail_bytes
            ),
            (Some(bytes), end, 0)
        );
        assert_eq!(
            (summary.actions, summary.action_bytes),
            (actions, actions * ACTION_BYTES)
        );
        assert_eq!(summary.bytes_quota.used, end + actions * ACTION_BYTES);
        assert_eq!(summary.objects_quota.used, objects + actions);
        assert_eq!(summary.parts_quota.used, parts + actions);

        let mut expected_rows = Vec::new();
        for (i, object) in self.objects.iter().enumerate() {
            let expected = live[i].then_some(object.as_slice());
            assert_eq!(
                store
                    .get(self.keys[i], object.len() as u64)
                    .unwrap()
                    .as_deref(),
                expected
            );
            let owner = store.ownership(self.keys[i]).unwrap();
            if !live[i] {
                assert_eq!(owner, None);
                continue;
            }
            expected_rows.push((self.keys[i], object.len() as u64, MANIFESTS[i].len() as u64));
            let mut refs = [0usize; 4];
            for &part in MANIFESTS[i] {
                refs[part] += 1;
            }
            let exclusive: Vec<_> = (0..4)
                .filter(|&part| refs[part] != 0 && refs[part] == owners[part])
                .collect();
            assert_eq!(
                owner,
                Some(Ownership {
                    parts: MANIFESTS[i].len() as u64,
                    exclusive_chunks: exclusive.len() as u64,
                    exclusive_bytes: exclusive
                        .iter()
                        .map(|&part| CHUNK_LENGTHS[part] as u64)
                        .sum(),
                    dependent_actions: Some(u64::from(ACTION_TARGETS.contains(&i))),
                })
            );
        }

        expected_rows.sort_unstable();
        let page = store.cas_page_after(None).unwrap();
        assert!(!page.more);
        let rows: Vec<_> = page
            .entries
            .iter()
            .map(|row| (row.digest, row.size, row.parts))
            .collect();
        assert_eq!(rows, expected_rows);
        for (&target, (key, bytes)) in ACTION_TARGETS.iter().zip(&self.actions) {
            let expected = live[target].then_some(bytes.as_slice());
            assert_eq!(
                store.get_action(*key, ACTION_BYTES).unwrap().as_deref(),
                expected
            );
        }
    }
}

#[test]
fn ordinary_chunk_aliases_share_extents_through_eviction_and_compaction() {
    let corpus = Corpus::new();
    for victims in [[PARENT, 0, 1], [1, 0, PARENT]] {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
        corpus.put(&mut store, PARENT);
        corpus.put(&mut store, KEPT_PARENT);
        assert_eq!(store.payload.len(), CAS_BYTES);
        // The oracle materializes each chunk through the ordinary CAS path.
        for index in 0..4 {
            corpus.put(&mut store, index);
            assert_eq!(
                store.payload.len(),
                CAS_BYTES,
                "alias must share existing payload"
            );
        }
        for (key, data) in &corpus.actions {
            store.put_action(*key, ACTION_BYTES, data).unwrap();
        }
        drop(store);

        let mut store = Store::open_existing(&dir.0, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
        let mut live = [true; 6];
        corpus.check(&mut store, live, CAS_BYTES);
        for victim in victims {
            let action_count = u64::from(ACTION_TARGETS.contains(&victim));
            assert_eq!(
                store
                    .evict(corpus.keys[victim], decode_alias_action)
                    .unwrap(),
                Some((action_count, 0)),
                "eviction has no reclaimable suffix while C and D remain live"
            );
            live[victim] = false;
            corpus.check(&mut store, live, CAS_BYTES);
        }

        let packed_end = (BLOCK + PADDED_SHORT) as u64;
        let moved_bytes = (BLOCK + SHORT) as u64;
        assert_eq!(
            store.compact().unwrap(),
            (moved_bytes, CAS_BYTES - packed_end)
        );
        let mut store = Store::open_existing(&dir.0, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
        {
            let tx = store.db.begin_read().unwrap();
            let chunks = tx.open_table(CHUNKS).unwrap();
            assert_eq!(
                chunks.get(&corpus.keys[3]).unwrap().unwrap().value(),
                (0, SHORT as u32)
            );
            assert_eq!(
                chunks.get(&corpus.keys[2]).unwrap().unwrap().value(),
                (PADDED_SHORT as u64, BLOCK as u32)
            );
        }
        corpus.check(&mut store, live, packed_end);
        assert_eq!(store.compact().unwrap(), (0, 0));
    }
}

#[test]
fn ordinary_chunk_aliases_spend_object_and_part_quota_at_full_byte_quota() {
    let corpus = Corpus::new();
    let parent = &corpus.objects[PARENT];
    for (objects, parts) in [(2, 12), (6, 5)] {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, (3 * BLOCK) as u64, objects, parts).unwrap();
        store.put(corpus.keys[PARENT], parent).unwrap();
        corpus.put(&mut store, 0);
        assert_eq!(
            store
                .put(corpus.keys[1], &corpus.objects[1])
                .unwrap_err()
                .kind(),
            ErrorKind::StorageFull
        );
        drop(store);

        let mut store = Store::open_existing(&dir.0, (3 * BLOCK) as u64, objects, parts).unwrap();
        let info = store.inventory_summary().unwrap();
        assert_eq!((info.objects, info.chunks, info.cas_parts), (2, 3, 5));
        assert_eq!(info.bytes_quota.remaining, 0);
        assert_eq!(store.get(corpus.keys[1], BLOCK as u64).unwrap(), None);
        assert_eq!(
            store.evict(corpus.keys[0], decode_alias_action).unwrap(),
            Some((0, 0))
        );
        corpus.put(&mut store, 1);
        assert_eq!(
            store.get(corpus.keys[1], BLOCK as u64).unwrap().as_deref(),
            Some(corpus.objects[1].as_slice())
        );
        assert_eq!(
            store
                .get(corpus.keys[PARENT], parent.len() as u64)
                .unwrap()
                .as_deref(),
            Some(parent.as_slice())
        );
        assert_eq!(store.audit(None).unwrap().end, (3 * BLOCK) as u64);
    }
}

#[test]
fn overlapping_aliases_hold_tail_until_the_last_repeated_reference_is_removed() {
    const LAST_PARENT: usize = 6;
    const OBJECT_LIMIT: u64 = 7;
    const PART_LIMIT: u64 = 13;
    const B: usize = 1;
    const C: usize = 2;
    const GRAPH: [&[usize]; 7] = [
        MANIFESTS[0],
        MANIFESTS[B],
        MANIFESTS[C],
        MANIFESTS[3],
        MANIFESTS[PARENT],
        MANIFESTS[KEPT_PARENT],
        &[B, B, C],
    ];

    let Corpus {
        objects: [a, b, c, d, parent, kept_parent],
        ..
    } = Corpus::new();
    let last_parent = [b.as_slice(), &b, &c].concat();
    let too_many_parts = [c.as_slice(), &b].concat();
    let objects = [a, b, c, d, parent, kept_parent, last_parent];
    let keys: [Key; 7] = std::array::from_fn(|i| digest(&objects[i]));
    let refused_key = digest(&too_many_parts);
    assert!(split(&objects[LAST_PARENT]).eq([B, B, C].map(|i| objects[i].as_slice())));
    assert!(split(&too_many_parts).eq([C, B].map(|i| objects[i].as_slice())));
    fn no_actions(_: &[u8]) -> io::Result<Vec<(Key, u64)>> {
        unreachable!("fixture has no action rows")
    }

    // Recompute reachability from the declared graph. Compare live ownership
    // before any rebuild so an incremental count error cannot be repaired
    // by the oracle itself.
    let check = |store: &Store, live: [bool; 7], end| {
        let mut refs = [0; 4];
        for (present, manifest) in live.into_iter().zip(GRAPH) {
            if present {
                for &chunk in manifest {
                    refs[chunk] += 1;
                }
            }
        }
        let summary = store.inventory_summary().unwrap();
        let parts = refs.iter().sum::<u64>();
        assert_eq!(summary.cas_parts, parts);
        assert_eq!(summary.parts_quota.remaining, PART_LIMIT - parts);
        let live_objects = live.iter().filter(|&&present| present).count() as u64;
        assert_eq!(summary.objects, live_objects);
        assert_eq!(summary.objects_quota.remaining, OBJECT_LIMIT - live_objects);
        assert_eq!(
            summary.chunks,
            refs.iter().filter(|&&n| n != 0).count() as u64
        );
        let bytes: u64 = refs
            .iter()
            .zip(CHUNK_LENGTHS)
            .filter_map(|(&count, len)| (count != 0).then_some(len as u64))
            .sum();
        assert_eq!(summary.indexed_bytes, Some(bytes));
        assert_eq!(summary.committed_end, end);
        assert_eq!(summary.bytes_quota.remaining, CAS_BYTES - end);
        assert_eq!(summary.tail_bytes, 0);

        for i in 0..objects.len() {
            assert_eq!(
                store
                    .get(keys[i], objects[i].len() as u64)
                    .unwrap()
                    .as_deref(),
                live[i].then_some(objects[i].as_slice()),
            );
            let ownership = store.ownership(keys[i]).unwrap();
            if !live[i] {
                assert_eq!(ownership, None);
                continue;
            }
            let exclusive = (0..4).filter(|&chunk| {
                let own = GRAPH[i].iter().filter(|&&p| p == chunk).count() as u64;
                own != 0 && own == refs[chunk]
            });
            assert_eq!(
                ownership,
                Some(Ownership {
                    parts: GRAPH[i].len() as u64,
                    exclusive_chunks: exclusive.clone().count() as u64,
                    exclusive_bytes: exclusive.map(|chunk| CHUNK_LENGTHS[chunk] as u64).sum(),
                    dependent_actions: Some(0),
                })
            );
        }
    };

    for victims in [[0, 3, PARENT, KEPT_PARENT], [KEPT_PARENT, PARENT, 0, 3]] {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, CAS_BYTES, OBJECT_LIMIT, PART_LIMIT).unwrap();
        let reopen = || Store::open_existing(&dir.0, CAS_BYTES, OBJECT_LIMIT, PART_LIMIT).unwrap();
        let mut live = [true; 7];
        for i in [PARENT, KEPT_PARENT, LAST_PARENT, 0, B, C, 3] {
            store.put(keys[i], &objects[i]).unwrap();
        }
        assert_eq!(store.evict(keys[B], no_actions).unwrap(), Some((0, 0)));
        live[B] = false;
        store.enable_ownership_with_actions(no_actions).unwrap();
        check(&store, live, CAS_BYTES);
        // The free object slot and reused bytes suffice. Two manifest
        // references still cannot fit in one free part.
        assert_eq!(
            store.put(refused_key, &too_many_parts).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(
            store.get(refused_key, too_many_parts.len() as u64).unwrap(),
            None
        );
        store.put(keys[B], &objects[B]).unwrap();
        live[B] = true;
        check(&store, live, CAS_BYTES);

        // Before compaction, the physical end is D's end while either
        // D owner is live, or C's original end once both are gone.
        let physical_end = |live: [bool; 7]| {
            if live[3] || live[KEPT_PARENT] {
                CAS_BYTES
            } else {
                3 * BLOCK as u64
            }
        };
        for victim in victims {
            let before = physical_end(live);
            live[victim] = false;
            let end = physical_end(live);
            let expected_tail = before - end;
            let preview = store
                .preview_eviction(keys[victim], no_actions)
                .unwrap()
                .unwrap();
            assert_eq!(preview.reclaimable_bytes, expected_tail);
            assert_eq!(
                store.evict(keys[victim], no_actions).unwrap(),
                Some((0, expected_tail))
            );
            drop(store);
            store = reopen();
            store.enable_ownership_with_actions(no_actions).unwrap();
            check(&store, live, end);
        }

        let block = BLOCK as u64;
        assert_eq!(store.compact().unwrap(), (block, block));
        let mut store = reopen();
        store.enable_ownership_with_actions(no_actions).unwrap();
        check(&store, live, 2 * block);
        // B is at the physical tail. Its alias first keeps the repeated
        // parent from releasing it, then the surviving parent keeps it from
        // being released by eviction of the alias.
        assert_eq!(store.evict_tail(keys[LAST_PARENT], block).unwrap(), None);
        assert_eq!(store.evict(keys[B], no_actions).unwrap(), Some((0, 0)));
        live[B] = false;
        drop(store);
        let mut store = reopen();
        store.enable_ownership_with_actions(no_actions).unwrap();
        check(&store, live, 2 * block);
        assert_eq!(
            store.evict_tail(keys[LAST_PARENT], block + 1).unwrap(),
            None
        );
        assert_eq!(
            store.evict_tail(keys[LAST_PARENT], block).unwrap(),
            Some(block)
        );
        live[LAST_PARENT] = false;
        check(&store, live, block);

        // Reinstall the repeated manifest over surviving C and newly
        // appended B. One extent is appended even though B occurs twice.
        store.put(keys[LAST_PARENT], &objects[LAST_PARENT]).unwrap();
        live[LAST_PARENT] = true;
        check(&store, live, 2 * block);
        drop(store);
        let mut store = reopen();
        store.enable_ownership_with_actions(no_actions).unwrap();
        check(&store, live, 2 * block);
    }
}
