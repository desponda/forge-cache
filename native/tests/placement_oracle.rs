//! Independent placement accounting for the fixed whole-object sharding fixture.
//! The expected values below are checked in separately from the example output.
use forge_storage::split;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

const OBJECT_BYTES: usize = 8 * 1024 * 1024;
const GROUPS: [usize; 4] = [1, 2, 4, 8];
type DigestKey = [u8; 32];

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    versions: usize,
    whole_bytes: usize,
    payload_by_groups: [usize; GROUPS.len()],
}

fn lcg_bytes(mut state: u32) -> Vec<u8> {
    (0..OBJECT_BYTES)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect()
}

fn unrelated_bytes(version: u8) -> Vec<u8> {
    let count = OBJECT_BYTES / 32;
    let workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .clamp(1, 4);
    std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(workers);
        for worker in 0..workers {
            let start = worker * count / workers;
            let end = (worker + 1) * count / workers;
            jobs.push(scope.spawn(move || {
                let mut bytes = Vec::with_capacity((end - start) * 32);
                for index in start..end {
                    bytes.extend_from_slice(
                        &Sha256::new()
                            .chain_update([version])
                            .chain_update((index as u32).to_le_bytes())
                            .finalize(),
                    );
                }
                bytes
            }));
        }
        let mut bytes = Vec::with_capacity(OBJECT_BYTES);
        for job in jobs {
            bytes.extend(job.join().expect("fixture worker should complete"));
        }
        bytes
    })
}

fn digest(data: &[u8]) -> DigestKey {
    Sha256::digest(data).into()
}

/// Count each chunk once in every shard that contains a whole object using it.
/// This oracle models the placement rule directly and separately retains exact
/// byte sizes so an accidental same-digest/different-size fixture is rejected.
fn snapshots(prefix_versions: bool) -> Vec<Snapshot> {
    let base = lcg_bytes(42);
    let mut chunk_sizes: [HashMap<(usize, DigestKey), usize>; GROUPS.len()] =
        std::array::from_fn(|_| HashMap::new());
    let mut object_digests = HashSet::new();
    let mut whole_bytes = 0;
    let mut out = Vec::new();

    for version in 0..32_u8 {
        let data = match (prefix_versions, version) {
            (_, 0) => base.clone(),
            (true, n) => {
                let mut prefixed = Vec::with_capacity(base.len() + 1);
                prefixed.push(n);
                prefixed.extend_from_slice(&base);
                prefixed
            }
            (false, n) => unrelated_bytes(n),
        };
        let object_digest = digest(&data);
        assert!(
            object_digests.insert(object_digest),
            "fixture repeated an object digest"
        );
        whole_bytes += data.len();

        let mut reconstructed = 0;
        let chunks: Vec<(DigestKey, usize)> = split(&data)
            .map(|chunk| {
                reconstructed += chunk.len();
                (digest(chunk), chunk.len())
            })
            .collect();
        assert_eq!(
            reconstructed,
            data.len(),
            "chunk stream must cover the full object"
        );
        let group_byte = usize::from(object_digest[0]);
        for (slot, groups) in GROUPS.iter().copied().enumerate() {
            let group = group_byte % groups;
            for (chunk_hash, size) in &chunks {
                let key = (group, *chunk_hash);
                match chunk_sizes[slot].get(&key) {
                    Some(previous) => assert_eq!(previous, size, "same chunk key had two sizes"),
                    None => {
                        chunk_sizes[slot].insert(key, *size);
                    }
                }
            }
        }

        if version == 1 || version == 31 {
            let payload_by_groups = std::array::from_fn(|slot| chunk_sizes[slot].values().sum());
            out.push(Snapshot {
                versions: usize::from(version) + 1,
                whole_bytes,
                payload_by_groups,
            });
        }
    }
    out
}

fn check_bounds(snapshot: &Snapshot) {
    let globally_deduplicated = snapshot.payload_by_groups[0];
    let objects = snapshot.versions;
    let mut previous = 0;
    for (slot, groups) in GROUPS.iter().copied().enumerate() {
        let payload = snapshot.payload_by_groups[slot];
        let max_shard_copies = groups.min(objects);
        assert!(payload >= globally_deduplicated);
        assert!(payload <= max_shard_copies * globally_deduplicated);
        assert!(payload <= snapshot.whole_bytes);
        assert!(
            payload >= previous,
            "nested power-of-two partitions must not reduce reuse"
        );
        previous = payload;

        // The example's payload totals are one copy per distinct shard.
        // Each shard has three owner replicas, so this multiplies exactly by 3.
        let replica_bytes = payload * 3;
        assert!(replica_bytes >= globally_deduplicated * 3);
        assert!(replica_bytes <= max_shard_copies * globally_deduplicated * 3);
        assert!(replica_bytes <= snapshot.whole_bytes * 3);

        let excess_from_sharding = payload - globally_deduplicated;
        assert!(excess_from_sharding <= (max_shard_copies - 1) * globally_deduplicated);
        assert!(excess_from_sharding <= snapshot.whole_bytes - globally_deduplicated);
    }
}

#[test]
fn reference_prefix_and_unrelated_cases_match_exact_payload_oracle() {
    assert_eq!(split(&lcg_bytes(42)).count(), 99);
    let prefix = snapshots(true);
    let unrelated = snapshots(false);
    assert_eq!(prefix[0].versions, 2);
    assert_eq!(prefix[0].whole_bytes, 16_777_217);
    assert_eq!(
        prefix[0].payload_by_groups,
        [8_530_137, 16_777_217, 16_777_217, 16_777_217]
    );
    assert_eq!(prefix[1].versions, 32);
    assert_eq!(prefix[1].whole_bytes, 268_435_487);
    assert_eq!(
        prefix[1].payload_by_groups,
        [12_776_007, 21_023_087, 37_517_247, 70_505_567]
    );

    assert_eq!(unrelated[0].versions, 2);
    assert_eq!(unrelated[0].whole_bytes, 16_777_216);
    assert_eq!(unrelated[0].payload_by_groups, [16_777_216; 4]);
    assert_eq!(unrelated[1].versions, 32);
    assert_eq!(unrelated[1].whole_bytes, 268_435_456);
    assert_eq!(unrelated[1].payload_by_groups, [268_435_456; 4]);

    for snapshot in prefix.iter().chain(&unrelated) {
        check_bounds(snapshot);
    }
    for snapshot in &unrelated {
        assert_eq!(snapshot.payload_by_groups[0], snapshot.whole_bytes);
        assert!(
            snapshot
                .payload_by_groups
                .iter()
                .all(|bytes| *bytes == snapshot.whole_bytes)
        );
    }
}
