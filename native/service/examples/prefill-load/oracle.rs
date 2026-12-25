//! Independent placement and replica expectations for a single measured append.
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io};

const BUCKETS: usize = 1 << 16;
const MAX_GROUPS: usize = 8;
const MAX_OBJECTS: usize = 4096;
const MAX_OBJECT_BYTES: usize = 16 << 20;

pub(super) type Key = [u8; 32];
/// The runner builds a row only after reading and comparing its exact payload.
pub(super) type Rows = BTreeMap<Key, u64>;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[derive(Clone)]
pub(super) struct Placement {
    weights: Vec<u16>,
    buckets: Vec<u8>,
}

impl Placement {
    pub(super) fn initial(groups: usize) -> io::Result<Self> {
        if !matches!(groups, 1 | 2 | 4 | 8) {
            return Err(invalid("unsupported initial group count"));
        }
        Ok(Self {
            weights: vec![1; groups],
            buckets: (0..BUCKETS).map(|id| (id % groups) as u8).collect(),
        })
    }

    pub(super) fn append(&self, weight: u16) -> io::Result<Self> {
        if self.weights.len() == MAX_GROUPS || !(1..=256).contains(&weight) {
            return Err(invalid("invalid new group weight or group count"));
        }
        let mut weights = self.weights.clone();
        weights.push(weight);

        // Award all seats directly by rational comparison. The service starts
        // from proportional floors, which this reference need not assume.
        let mut seats = vec![0; weights.len()];
        for _ in 0..BUCKETS {
            let winner = (0..weights.len())
                .max_by(|&a, &b| {
                    (usize::from(weights[a]) * (seats[b] + 1))
                        .cmp(&(usize::from(weights[b]) * (seats[a] + 1)))
                        .then_with(|| b.cmp(&a))
                })
                .expect("at least one group");
            seats[winner] += 1;
        }

        let mut donor_ids = vec![Vec::new(); self.weights.len()];
        for (bucket, &group) in self.buckets.iter().enumerate() {
            donor_ids[usize::from(group)].push(bucket as u16);
        }
        let new_group = self.weights.len() as u8;
        let mut buckets = self.buckets.clone();
        for (ids, &keep) in donor_ids.iter_mut().zip(&seats) {
            if keep > ids.len() {
                return Err(invalid("weighted append increases an existing group"));
            }
            ids.sort_unstable_by_key(|&id| rank(weights.len(), id));
            for &released in &ids[keep..] {
                buckets[usize::from(released)] = new_group;
            }
        }
        Ok(Self { weights, buckets })
    }

    pub(super) fn route(&self, key: &Key) -> usize {
        let bucket = u16::from_le_bytes([key[0], key[1]]);
        self.buckets[usize::from(bucket)].into()
    }

    pub(super) fn weights(&self) -> &[u16] {
        &self.weights
    }

    pub(super) fn bucket_counts(&self) -> Vec<usize> {
        let mut counts = vec![0; self.weights.len()];
        for &group in &self.buckets {
            counts[usize::from(group)] += 1;
        }
        counts
    }
}

fn rank(groups: usize, bucket: u16) -> u64 {
    // Published placement-v1 permutation. Sort all ranks instead of using
    // the service's order-statistic selection.
    let mut z = (((groups as u64) << 32) | u64::from(bucket)).wrapping_add(0x9e3779b97f4a7c15);
    for (shift, multiplier) in [(30, 0xbf58476d1ce4e5b9), (27, 0x94d049bb133111eb)] {
        z = (z ^ (z >> shift)).wrapping_mul(multiplier);
    }
    z ^ (z >> 31)
}

#[derive(Clone, Copy)]
pub(super) enum Cohort {
    Before,
    After,
}

struct Attempt<'a> {
    payload: &'a [u8],
    acknowledged: bool,
}

/// All unique, synthetic attempts, including those for which a response
/// refused the whole request after committing some items.
pub(super) struct Ledger<'a> {
    pub(super) before: Placement,
    pub(super) after: Placement,
    old_writes: BTreeMap<Key, Attempt<'a>>,
    new_writes: BTreeMap<Key, Attempt<'a>>,
}

pub(super) struct SourceAudit<'a> {
    rows: &'a [[Rows; 3]],
    /// All moving objects in the union of the quiesced authoritative stores.
    pub(super) moving: Rows,
    pub(super) scanned_entries: usize,
    pub(super) logical_bytes: u64,
}

impl Ledger<'_> {
    pub(super) fn new(before: Placement, weight: u16) -> io::Result<Self> {
        let after = before.append(weight)?;
        Ok(Self {
            before,
            after,
            old_writes: BTreeMap::new(),
            new_writes: BTreeMap::new(),
        })
    }
}

impl<'a> Ledger<'a> {
    pub(super) fn record(
        &mut self,
        cohort: Cohort,
        key: Key,
        payload: &'a [u8],
        acknowledged: bool,
    ) -> io::Result<()> {
        if self.old_writes.len() + self.new_writes.len() == MAX_OBJECTS {
            return Err(invalid("fixture attempt budget exceeded"));
        }
        if self.old_writes.contains_key(&key) || self.new_writes.contains_key(&key) {
            return Err(invalid("fixture write digest repeated"));
        }
        if !(1..=MAX_OBJECT_BYTES).contains(&payload.len())
            || <Key>::from(Sha256::digest(payload)) != key
        {
            return Err(invalid("fixture payload length or digest is wrong"));
        }
        let writes = match cohort {
            Cohort::Before => &mut self.old_writes,
            Cohort::After => &mut self.new_writes,
        };
        writes.insert(
            key,
            Attempt {
                payload,
                acknowledged,
            },
        );
        Ok(())
    }

    pub(super) fn expected_payload(&self, key: &Key) -> Option<&'a [u8]> {
        self.old_writes
            .get(key)
            .or_else(|| self.new_writes.get(key))
            .map(|attempt| attempt.payload)
    }

    pub(super) fn verify_sources<'r>(&self, rows: &'r [[Rows; 3]]) -> io::Result<SourceAudit<'r>> {
        if rows.len() != self.before.weights().len() {
            return Err(invalid("wrong source group count"));
        }
        let new_group = rows.len();
        let mut moving = Rows::new();
        let mut scanned_entries = 0;
        for (group, triple) in rows.iter().enumerate() {
            for replica in triple {
                for (key, &size) in replica {
                    if self.before.route(key) != group
                        || !self
                            .old_writes
                            .get(key)
                            .is_some_and(|a| a.payload.len() as u64 == size)
                    {
                        return Err(invalid("unexpected source key, placement or length"));
                    }
                    if self.after.route(key) == new_group {
                        moving.insert(*key, size);
                    }
                }
                scanned_entries += replica.len();
            }
        }
        for (key, attempt) in &self.old_writes {
            if attempt.acknowledged
                && rows[self.before.route(key)]
                    .iter()
                    .any(|replica| !replica.contains_key(key))
            {
                return Err(invalid("acknowledged key missing on a source replica"));
            }
        }
        let logical_bytes = moving.values().sum();
        Ok(SourceAudit {
            rows,
            moving,
            scanned_entries,
            logical_bytes,
        })
    }

    /// Check old copies remained intact and all moving source keys reached the
    /// new triple. Fresh writes must follow the expanded placement. Unacknowledged
    /// writes may be absent or partially present on that triple.
    pub(super) fn verify_after(
        &self,
        sources: &SourceAudit<'_>,
        rows: &[[Rows; 3]],
    ) -> io::Result<()> {
        if rows.len() != self.after.weights().len()
            || sources.rows.len() != self.before.weights().len()
        {
            return Err(invalid("wrong expanded group count"));
        }
        for (group, triple) in rows.iter().enumerate() {
            for (member, observed) in triple.iter().enumerate() {
                let retained = sources
                    .rows
                    .get(group)
                    .map_or(&sources.moving, |original| &original[member]);
                for (key, &size) in retained {
                    if observed.get(key) != Some(&size) {
                        return Err(invalid("retained or migrated key missing after growth"));
                    }
                }
                for (key, &size) in observed {
                    if !retained.contains_key(key)
                        && (self.after.route(key) != group
                            || !self
                                .new_writes
                                .get(key)
                                .is_some_and(|a| a.payload.len() as u64 == size))
                    {
                        return Err(invalid("unexpected final key, placement or length"));
                    }
                }
            }
        }
        for (key, attempt) in &self.new_writes {
            if attempt.acknowledged
                && rows[self.after.route(key)]
                    .iter()
                    .any(|replica| !replica.contains_key(key))
            {
                return Err(invalid("acknowledged post-growth key missing on a replica"));
            }
        }
        Ok(())
    }
}

impl SourceAudit<'_> {
    /// Count moving objects missing from at least one of the three stage stores.
    /// A prefill pass can leave partial copies, and finishing must reconcile
    /// those too. Inspect the stage after the last prefill child has exited.
    pub(super) fn verify_stage(&self, staged: &[Rows; 3]) -> io::Result<usize> {
        for replica in staged {
            if replica
                .iter()
                .any(|(key, size)| self.moving.get(key) != Some(size))
            {
                return Err(invalid("stage contains a foreign key or wrong length"));
            }
        }
        Ok(self
            .moving
            .keys()
            .filter(|key| staged.iter().any(|replica| !replica.contains_key(*key)))
            .count())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_weighted_replay_matches_published_vectors() {
        let base = Placement::initial(2).unwrap();
        let weighted = base.append(2).unwrap();
        let repeated = weighted.append(1).unwrap();
        assert_eq!(base.bucket_counts(), [32_768, 32_768]);
        assert_eq!(weighted.weights(), [1, 1, 2]);
        assert_eq!(weighted.bucket_counts(), [16_384, 16_384, 32_768]);
        assert_eq!(repeated.bucket_counts(), [13_107, 13_107, 26_215, 13_107]);
        for (placement, expected) in [
            (&weighted, 0xb655_8d1f_74b0_1ff9),
            (&repeated, 0x6e45_e11a_9d6c_ac95),
        ] {
            let fingerprint = (0..=u16::MAX).fold(0xcbf2_9ce4_8422_2325u64, |hash, id| {
                let mut key = [0; 32];
                key[..2].copy_from_slice(&id.to_le_bytes());
                let actual = placement.route(&key);
                let previous = if placement.weights().len() == 3 {
                    base.route(&key)
                } else {
                    weighted.route(&key)
                };
                assert!(actual == previous || actual == placement.weights().len() - 1);
                (hash ^ actual as u64).wrapping_mul(0x100_0000_01b3)
            });
            assert_eq!(fingerprint, expected);
        }
        assert!(Placement::initial(3).is_err());
        assert!(base.append(0).is_err());
        assert!(base.append(257).is_err());
        assert!(Placement::initial(8).unwrap().append(2).is_err());
    }

    fn blob(ledger: &Ledger<'_>, group: usize, moves: bool, tag: u32) -> (Key, [u8; 8]) {
        for nonce in 0..4096u64 {
            let payload = ((u64::from(tag) << 32) | nonce).to_le_bytes();
            let key = Sha256::digest(payload).into();
            if ledger.before.route(&key) == group && (ledger.after.route(&key) != group) == moves {
                return (key, payload);
            }
        }
        panic!("failed to generate digest in requested placement");
    }

    #[test]
    fn source_union_catches_up_partial_prefill_and_preserves_old_replicas() {
        let mut ledger = Ledger::new(Placement::initial(2).unwrap(), 2).unwrap();
        let (hot, hot_bytes) = blob(&ledger, 0, false, 0);
        let (moving, moving_bytes) = blob(&ledger, 0, true, 1);
        let (partial, partial_bytes) = blob(&ledger, 1, true, 2);
        let (absent, absent_bytes) = blob(&ledger, 1, true, 3);
        let (fresh, fresh_bytes) = blob(&ledger, 0, true, 4);
        let (refused_after, refused_bytes) = blob(&ledger, 1, false, 5);
        for (key, bytes, acknowledged) in [
            (hot, &hot_bytes, true),
            (moving, &moving_bytes, true),
            (partial, &partial_bytes, false),
            (absent, &absent_bytes, false),
        ] {
            ledger
                .record(Cohort::Before, key, bytes, acknowledged)
                .unwrap();
        }
        ledger
            .record(Cohort::After, fresh, &fresh_bytes, true)
            .unwrap();
        ledger
            .record(Cohort::After, refused_after, &refused_bytes, false)
            .unwrap();
        assert_eq!(
            ledger.expected_payload(&partial),
            Some(partial_bytes.as_slice())
        );
        assert!(
            ledger
                .record(Cohort::After, moving, &moving_bytes, true)
                .is_err()
        );
        assert!(
            ledger
                .record(Cohort::After, [0; 32], &fresh_bytes, true)
                .is_err()
        );

        let mut before: [[Rows; 3]; 2] =
            std::array::from_fn(|_| std::array::from_fn(|_| Rows::new()));
        before[0].fill(Rows::from([(hot, 8), (moving, 8)]));
        before[1][2].insert(partial, 8);
        let audit = ledger.verify_sources(&before).unwrap();
        assert_eq!(audit.scanned_entries, 7);
        assert_eq!(audit.logical_bytes, 16);
        assert_eq!(audit.moving, Rows::from([(moving, 8), (partial, 8)]));

        let mut stage = std::array::from_fn(|_| Rows::from([(moving, 8)]));
        stage[1].insert(partial, 8);
        assert_eq!(audit.verify_stage(&stage).unwrap(), 1);
        stage[1].insert(absent, 8);
        assert!(audit.verify_stage(&stage).is_err());
        stage[1].remove(&absent);
        stage[2].insert(moving, 7);
        assert!(audit.verify_stage(&stage).is_err());

        let mut after = [
            before[0].clone(),
            before[1].clone(),
            std::array::from_fn(|_| Rows::from([(moving, 8), (partial, 8), (fresh, 8)])),
        ];
        after[1][1].insert(refused_after, 8);
        ledger.verify_after(&audit, &after).unwrap();

        after[2][2].remove(&fresh);
        assert!(ledger.verify_after(&audit, &after).is_err());
        after[2][2].insert(fresh, 8);
        after[2][2].remove(&partial);
        assert!(ledger.verify_after(&audit, &after).is_err());
        after[2][2].insert(partial, 8);
        after[2][2].insert(hot, 8);
        assert!(ledger.verify_after(&audit, &after).is_err());
        after[2][2].remove(&hot);
        after[0][2].remove(&moving);
        assert!(ledger.verify_after(&audit, &after).is_err());

        before[0][2].remove(&moving);
        assert!(ledger.verify_sources(&before).is_err());
        before[0][2].insert(moving, 8);
        before[0][2].insert(partial, 8);
        assert!(ledger.verify_sources(&before).is_err());
    }
}
