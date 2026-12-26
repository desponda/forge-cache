//! V3 wraps the canonical legacy placement with a separate lifecycle serial.
//! The checksum covers the little-endian serial, candidate count, nested
//! length, sorted candidate records and complete legacy bytes.

use super::{Config, DIGEST_BYTES, MAX_BYTES, Routes, invalid};
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::io;

pub(super) const MAGIC: &[u8] = b"forge-catalog-routes-v3\0";
const MAX_CANDIDATES: usize = 16;
const CANDIDATE_BYTES: usize = 32 + 8 + 8;
const HEADER_BYTES: usize = 8 + 1 + 2;
const MAX_FRAME: usize =
    MAGIC.len() + HEADER_BYTES + MAX_CANDIDATES * CANDIDATE_BYTES + MAX_BYTES + DIGEST_BYTES;

pub(in crate::frontend::cluster::catalog) type Candidate = ([u8; 32], u64, i64);

#[derive(Clone, Default)]
pub(super) struct Turnover {
    serial: u64,
    marked: Vec<Candidate>,
}

fn valid_candidates(marked: &[Candidate]) -> bool {
    marked.len() <= MAX_CANDIDATES
        && marked
            .iter()
            .all(|&(_, size, created)| (1..=OBJECT_LIMIT as u64).contains(&size) && created > 0)
        && marked.windows(2).all(|pair| pair[0].0 < pair[1].0)
}

impl Turnover {
    pub(super) fn validate(&self, two_copy: bool, active: bool) -> io::Result<()> {
        if self.serial != 0 && !two_copy
            || !valid_candidates(&self.marked)
            || !self.marked.is_empty() && (self.serial < 2 || !active)
        {
            return Err(invalid("invalid catalog turnover state"));
        }
        Ok(())
    }

    pub(super) fn follows(&self, prior: &Self, changed_placement: bool) -> bool {
        let Some(steps) = self.serial.checked_sub(prior.serial) else {
            return false;
        };
        if steps == 0 {
            // Without a lifecycle update the same mark cannot coexist with
            // a placement transition, even when that transition was skipped.
            return self.marked == prior.marked && (!changed_placement || self.marked.is_empty());
        }
        // A skipped history must have room to enable, clear the old mark
        // and create the new mark as required. Other steps may be barriers.
        let minimum = u64::from(prior.serial == 0)
            + u64::from(!prior.marked.is_empty())
            + u64::from(!self.marked.is_empty());
        steps >= minimum
    }

    pub(super) fn wrap(&self, nested: &[u8]) -> io::Result<Vec<u8>> {
        if nested.is_empty() || nested.len() > MAX_BYTES {
            return Err(invalid("invalid nested catalog placement length"));
        }
        let mut bytes = Vec::with_capacity(
            MAGIC.len()
                + HEADER_BYTES
                + self.marked.len() * CANDIDATE_BYTES
                + nested.len()
                + DIGEST_BYTES,
        );
        bytes.extend_from_slice(MAGIC);
        bytes.extend(self.serial.to_le_bytes());
        bytes.push(self.marked.len() as u8);
        bytes.extend((nested.len() as u16).to_le_bytes());
        for (digest, size, created) in &self.marked {
            bytes.extend(digest);
            bytes.extend(size.to_le_bytes());
            bytes.extend(created.to_le_bytes());
        }
        bytes.extend(nested);
        let checksum = Sha256::digest(&bytes);
        bytes.extend(checksum);
        Ok(bytes)
    }

    fn unwrap(bytes: &[u8]) -> io::Result<(Self, &[u8])> {
        let length = bytes
            .len()
            .checked_sub(DIGEST_BYTES)
            .filter(|&len| len >= MAGIC.len() + HEADER_BYTES && bytes.len() <= MAX_FRAME)
            .ok_or_else(|| invalid("invalid catalog turnover record length"))?;
        let (body, checksum) = bytes.split_at(length);
        if &Sha256::digest(body)[..] != checksum {
            return Err(invalid("invalid catalog turnover checksum"));
        }
        let (header, payload) = body[MAGIC.len()..]
            .split_first_chunk::<HEADER_BYTES>()
            .unwrap();
        let serial = u64::from_le_bytes(header[..8].try_into().unwrap());
        let count = usize::from(header[8]);
        let nested_len = usize::from(u16::from_le_bytes(header[9..].try_into().unwrap()));
        if serial == 0
            || count > MAX_CANDIDATES
            || !(1..=MAX_BYTES).contains(&nested_len)
            || payload.len() != count * CANDIDATE_BYTES + nested_len
        {
            return Err(invalid("invalid catalog turnover header"));
        }
        let (records, nested) = payload.split_at(count * CANDIDATE_BYTES);
        let marked = records
            .as_chunks::<CANDIDATE_BYTES>()
            .0
            .iter()
            .map(|record| {
                (
                    record[..32].try_into().unwrap(),
                    u64::from_le_bytes(record[32..40].try_into().unwrap()),
                    i64::from_le_bytes(record[40..].try_into().unwrap()),
                )
            })
            .collect();
        Ok((Self { serial, marked }, nested))
    }
}

impl Routes {
    pub(super) fn decode_turnover(base: &Config, bytes: &[u8], listener: u16) -> io::Result<Self> {
        let (turnover, nested) = Turnover::unwrap(bytes)?;
        // The legacy decoder already checks exact base bytes or canonical
        // member records and replacement history. Do not decode another V3.
        let mut routes = Self::decode_legacy(base, nested, listener)?;
        turnover.validate(base.two_copy, routes.is_active())?;
        routes.turnover = turnover;
        routes.version()?;
        Ok(routes)
    }

    pub(in crate::frontend::cluster::catalog) fn serial(&self) -> u64 {
        self.turnover.serial
    }

    pub(in crate::frontend::cluster::catalog) fn marked(&self) -> &[Candidate] {
        &self.turnover.marked
    }

    pub(in crate::frontend::cluster::catalog) fn enable_turnover(&self) -> io::Result<Self> {
        if self.serial() != 0 {
            return Err(invalid("catalog turnover is already enabled"));
        }
        self.advance_turnover(Vec::new())
    }

    pub(in crate::frontend::cluster::catalog) fn mark_turnover(
        &self,
        sorted: Vec<Candidate>,
    ) -> io::Result<Self> {
        if self.serial() == 0 || !self.marked().is_empty() || sorted.is_empty() {
            return Err(invalid(
                "catalog turnover mark requires enabled unmarked state",
            ));
        }
        self.advance_turnover(sorted)
    }

    pub(in crate::frontend::cluster::catalog) fn clear_turnover(&self) -> io::Result<Self> {
        if self.marked().is_empty() {
            return Err(invalid("no active catalog turnover mark"));
        }
        self.advance_turnover(Vec::new())
    }

    pub(in crate::frontend::cluster::catalog) fn barrier(&self) -> io::Result<Self> {
        if self.serial() == 0 || !self.marked().is_empty() {
            return Err(invalid(
                "catalog turnover barrier requires enabled unmarked state",
            ));
        }
        self.advance_turnover(Vec::new())
    }

    fn advance_turnover(&self, marked: Vec<Candidate>) -> io::Result<Self> {
        if !self.two_copy || !self.is_active() {
            return Err(invalid(
                "catalog turnover requires an active two-copy placement",
            ));
        }
        let serial = self
            .serial()
            .checked_add(1)
            .ok_or_else(|| invalid("catalog turnover serial exhausted"))?;
        let turnover = Turnover { serial, marked };
        turnover.validate(self.two_copy, true)?;
        let routes = Self {
            turnover,
            ..self.clone()
        };
        routes.version()?;
        Ok(routes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::cluster::catalog::routes::Candidate;
    use crate::frontend::cluster::members::Members;

    const FIRST: [u16; 3] = [23001, 23002, 23003];
    const PINS: [[u8; 32]; 3] = [[31; 32], [32; 32], [33; 32]];
    const A: Candidate = ([10; 32], 45, 67);
    const B: Candidate = ([11; 32], OBJECT_LIMIT as u64, i64::MAX);

    fn base(two_copy: bool) -> Config {
        Config {
            cluster_id: 1000,
            member_ids: [2001, 2002, 2003],
            endpoints: [21001, 21002, 21003],
            groups: vec![[22001, 22002, 22003]],
            two_copy,
            members: Members {
                large: false,
                ids: vec![[1; 32], [2; 32], [3; 32]],
                generation: 1,
                added: Vec::new(),
            },
        }
    }

    // Independent wire oracle. Also makes semantically invalid frames with
    // the correct checksum so validation cannot delegate to the checksum.
    fn wire(nested: &[u8], serial: u64, marked: &[Candidate]) -> Vec<u8> {
        let mut bytes = b"forge-catalog-routes-v3\0".to_vec();
        bytes.extend(serial.to_le_bytes());
        bytes.push(marked.len() as u8);
        bytes.extend((nested.len() as u16).to_le_bytes());
        for (digest, size, revision) in marked {
            bytes.extend(digest);
            bytes.extend(size.to_le_bytes());
            bytes.extend(revision.to_le_bytes());
        }
        bytes.extend(nested);
        let checksum = Sha256::digest(&bytes);
        bytes.extend(checksum);
        bytes
    }

    fn reopen(base: &Config, routes: &Routes) -> Routes {
        let bytes = routes.encode(base).unwrap();
        let decoded = Routes::decode(base, &bytes, 20000).unwrap();
        assert_eq!(decoded.encode(base).unwrap(), bytes);
        decoded
    }

    #[test]
    fn wraps_exact_legacy_bytes_and_accounts_each_lifecycle_transition() {
        let base = base(true);
        let initial = Routes::initial(&base);
        let grown = initial
            .begin(&base, FIRST, PINS, 17)
            .unwrap()
            .finish()
            .unwrap();
        let replaced = grown
            .begin_replacement(&base, 4, PINS[1], [55; 32])
            .unwrap()
            .finish_replacement()
            .unwrap();
        for legacy in [initial, grown, replaced] {
            let nested = legacy.encode(&base).unwrap();
            let enabled = legacy.enable_turnover().unwrap();
            let marked = enabled.mark_turnover(vec![A, B]).unwrap();
            let cleared = marked.clear_turnover().unwrap();
            let barrier = cleared.barrier().unwrap();
            for (serial, transition, candidates) in [
                (1, &enabled, &[][..]),
                (2, &marked, &[A, B][..]),
                (3, &cleared, &[][..]),
                (4, &barrier, &[][..]),
            ] {
                assert_eq!(
                    transition.encode(&base).unwrap(),
                    wire(&nested, serial, candidates)
                );
                let decoded = reopen(&base, transition);
                assert_eq!(decoded.serial(), serial);
                assert_eq!(decoded.marked(), candidates);
                assert_eq!(decoded.current, legacy.current);
                assert_eq!(
                    decoded.version().unwrap(),
                    legacy.version().unwrap() + serial as i64
                );
            }
            assert!(marked.follows(&enabled));
            assert!(barrier.follows(&marked));
            assert!(barrier.follows(&legacy));
            assert!(!legacy.follows(&barrier));
        }
    }

    #[test]
    fn rejects_invalid_frames_even_with_a_matching_checksum() {
        let config = base(true);
        let nested = config.encode().unwrap();
        let bytes = wire(&nested, 2, &[A, B]);
        for end in 0..bytes.len() {
            assert!(
                Routes::decode(&config, &bytes[..end], 0).is_err(),
                "cut {end}"
            );
        }
        let mut bad_checksum = bytes.clone();
        *bad_checksum.last_mut().unwrap() ^= 1;
        assert!(Routes::decode(&config, &bad_checksum, 0).is_err());
        let mut wrong_base = config.clone();
        wrong_base.cluster_id += 1;
        assert!(Routes::decode(&wrong_base, &bytes, 0).is_err());
        let strict = base(false);
        assert!(Routes::decode(&strict, &wire(&strict.encode().unwrap(), 1, &[]), 0).is_err());

        let too_many: Vec<_> = (0..17).map(|n| ([n; 32], 1, 1)).collect();
        for (serial, marked) in [
            (0, &[][..]),
            (1, &[A][..]),
            (2, &[B, A][..]),
            (2, &[A, (A.0, A.1 + 1, A.2)][..]),
            (2, too_many.as_slice()),
            (2, &[(A.0, 0, 1)][..]),
            (2, &[(A.0, B.1 + 1, 1)][..]),
            (2, &[(A.0, 1, 0)][..]),
            (2, &[(A.0, 1, -1)][..]),
        ] {
            assert!(Routes::decode(&config, &wire(&nested, serial, marked), 0).is_err());
        }
        let max: Vec<_> = (0..16).map(|n| ([n; 32], 1, 1)).collect();
        assert_eq!(
            Routes::decode(&config, &wire(&nested, 2, &max), 0)
                .unwrap()
                .marked(),
            max
        );
        for bad_nested in [&[][..], &bytes[..], &vec![0; MAX_BYTES + 1][..]] {
            assert!(Routes::decode(&config, &wire(bad_nested, 2, &[A]), 0).is_err());
        }
        let mut trailing = nested;
        trailing.push(0);
        assert!(Routes::decode(&config, &wire(&trailing, 2, &[A]), 0).is_err());
    }

    #[test]
    fn mark_blocks_growth_and_rebuild_and_survives_strict_reopen() {
        let config = base(true);
        let strict = base(false);
        assert!(Routes::initial(&strict).enable_turnover().is_err());
        let legacy = Routes::initial(&config);
        assert!(legacy.barrier().is_err());
        assert!(legacy.mark_turnover(vec![A]).is_err());
        let enabled = legacy.enable_turnover().unwrap();
        assert!(enabled.enable_turnover().is_err());
        assert!(enabled.clear_turnover().is_err());
        for candidates in [vec![], vec![B, A], vec![A, A], vec![(A.0, 0, 1)]] {
            assert!(enabled.mark_turnover(candidates).is_err());
        }
        let marked = reopen(&config, &enabled.mark_turnover(vec![A]).unwrap());
        assert!(marked.begin(&config, FIRST, PINS, 2).is_err());
        assert!(
            marked
                .begin_replacement(&config, 0, [1; 32], [44; 32])
                .is_err()
        );
        assert!(marked.barrier().is_err());
        assert!(marked.mark_turnover(vec![B]).is_err());
        let cleared = marked.clear_turnover().unwrap();
        let copying = reopen(&config, &cleared.begin(&config, FIRST, PINS, 2).unwrap());
        let rebuilding = reopen(
            &config,
            &cleared
                .begin_replacement(&config, 0, [1; 32], [44; 32])
                .unwrap(),
        );
        for busy in [&copying, &rebuilding] {
            assert_eq!(busy.serial(), 3);
            assert!(busy.mark_turnover(vec![A]).is_err());
            assert!(busy.barrier().is_err());
            let nested = busy.encode_legacy(&config).unwrap();
            assert!(Routes::decode(&config, &wire(&nested, 4, &[A]), 0).is_err());
            assert!(
                !Routes::decode(&config, &wire(&nested, 4, &[]), 0)
                    .unwrap()
                    .follows(busy)
            );
        }
        for finished in [
            copying.abort().unwrap(),
            copying.finish().unwrap(),
            rebuilding.finish_replacement().unwrap(),
        ] {
            assert_eq!(reopen(&config, &finished).serial(), 3);
            assert!(finished.follows(&marked));
        }
    }

    #[test]
    fn skips_valid_histories_without_masking_a_placement_or_serial_rollback() {
        let config = base(true);
        let start = Routes::initial(&config).enable_turnover().unwrap();
        let marked = start.mark_turnover(vec![A]).unwrap();
        let cleared = marked.clear_turnover().unwrap();
        let remarked = cleared.mark_turnover(vec![B]).unwrap();
        assert!(remarked.follows(&marked));
        assert!(remarked.follows(&start));
        let nested = start.encode_legacy(&config).unwrap();
        let impossible = Routes::decode(&config, &wire(&nested, 3, &[B]), 0).unwrap();
        assert!(!impossible.follows(&marked));

        let pending = cleared.begin(&config, FIRST, PINS, 2).unwrap();
        let grown = pending.finish().unwrap().barrier().unwrap();
        assert!(grown.follows(&marked));
        assert!(grown.follows(&pending));
        let fork = cleared
            .begin(&config, FIRST, PINS, 3)
            .unwrap()
            .finish()
            .unwrap()
            .barrier()
            .unwrap();
        assert!(!fork.follows(&pending));
        let weight_two = grown.barrier().unwrap().barrier().unwrap();
        let fork_grown = fork.barrier().unwrap();
        assert!(!weight_two.follows(&fork_grown));
        let returned = cleared
            .barrier()
            .unwrap()
            .barrier()
            .unwrap()
            .barrier()
            .unwrap()
            .barrier()
            .unwrap();
        assert!(returned.version().unwrap() > grown.version().unwrap());
        assert!(!returned.follows(&grown));
        let old_serial = grown
            .begin_replacement(&config, 0, [1; 32], [44; 32])
            .unwrap()
            .finish_replacement()
            .unwrap()
            .begin_replacement(&config, 0, [44; 32], [45; 32])
            .unwrap();
        assert!(old_serial.version().unwrap() > weight_two.version().unwrap());
        assert!(!old_serial.follows(&weight_two));
    }

    #[test]
    fn total_row_version_never_wraps() {
        let config = base(true);
        let nested = config.encode().unwrap();
        let last = Routes::decode(&config, &wire(&nested, i64::MAX as u64 - 1, &[]), 0).unwrap();
        assert_eq!(last.version().unwrap(), i64::MAX);
        assert!(last.barrier().is_err());
        assert!(last.mark_turnover(vec![A]).is_err());
        assert!(last.begin(&config, FIRST, PINS, 2).is_err());
        assert!(
            last.begin_replacement(&config, 0, [1; 32], [44; 32])
                .is_err()
        );
        for serial in [i64::MAX as u64, u64::MAX] {
            assert!(Routes::decode(&config, &wire(&nested, serial, &[]), 0).is_err());
        }
        let pending = Routes::initial(&config)
            .begin(&config, FIRST, PINS, 2)
            .unwrap();
        let nested = pending.encode(&config).unwrap();
        let last = Routes::decode(&config, &wire(&nested, i64::MAX as u64 - 2, &[]), 0).unwrap();
        assert_eq!(last.version().unwrap(), i64::MAX);
        assert!(last.finish().is_err());
        assert!(last.abort().is_err());
    }
}
