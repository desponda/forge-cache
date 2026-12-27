//! V3, V4 and V5 wrap the canonical legacy placement with a lifecycle serial.
//! V4 and V5 identify irreversible protected withdrawal for standard and
//! large catalogs, respectively.
//! The checksum covers the little-endian serial, candidate count, nested
//! length, sorted candidate records and complete legacy bytes.

use super::{Config, DIGEST_BYTES, MAX_BYTES, Routes, invalid};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use sha2::{Digest, Sha256};
use std::io;

pub(super) const MAGIC: &[u8] = b"forge-catalog-routes-v3\0";
pub(super) const PROTECTED_MAGIC: &[u8; MAGIC.len()] = b"forge-catalog-routes-v4\0";
pub(super) const LARGE_PROTECTED_MAGIC: &[u8; MAGIC.len()] = b"forge-catalog-routes-v5\0";
const MAX_CANDIDATES: usize = 16;
const CANDIDATE_BYTES: usize = 32 + 8 + 8;
const HEADER_BYTES: usize = 8 + 1 + 2;
const MAX_FRAME: usize =
    MAGIC.len() + HEADER_BYTES + MAX_CANDIDATES * CANDIDATE_BYTES + MAX_BYTES + DIGEST_BYTES;

pub(in crate::frontend::cluster::catalog) type Candidate = ([u8; 32], u64, i64);

#[derive(Clone, Default)]
pub(super) struct Turnover {
    serial: u64,
    protected: bool,
    marked: Vec<Candidate>,
}

fn valid_candidates(marked: &[Candidate], object_limit: usize) -> bool {
    marked.len() <= MAX_CANDIDATES
        && marked
            .iter()
            .all(|&(_, size, created)| (1..=object_limit as u64).contains(&size) && created > 0)
        && marked.windows(2).all(|pair| pair[0].0 < pair[1].0)
}

impl Turnover {
    pub(super) fn validate(&self, two_copy: bool, active: bool, large: bool) -> io::Result<()> {
        let object_limit = if large {
            LARGE_OBJECT_LIMIT
        } else {
            OBJECT_LIMIT
        };
        if (large || self.serial != 0) && !two_copy
            || self.protected && self.serial == 0
            || large && self.serial != 0 && !self.protected
            || !valid_candidates(&self.marked, object_limit)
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
        if prior.protected && !self.protected {
            return false;
        }
        let activates = self.protected && !prior.protected;
        if steps == 0 {
            // Without a lifecycle update the same mark cannot coexist with
            // a placement transition, even when that transition was skipped.
            return !activates
                && self.marked == prior.marked
                && (!changed_placement || self.marked.is_empty());
        }
        // Protection can enable lifecycle directly. From V3 it needs a
        // separate step, after clearing a mark and before setting a new one.
        let minimum = u64::from(prior.serial == 0 || activates)
            + u64::from(!prior.marked.is_empty())
            + u64::from(!self.marked.is_empty());
        steps >= minimum
    }

    pub(super) fn wrap(&self, nested: &[u8], large: bool) -> io::Result<Vec<u8>> {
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
        let magic = if large {
            LARGE_PROTECTED_MAGIC
        } else if self.protected {
            PROTECTED_MAGIC
        } else {
            MAGIC
        };
        bytes.extend_from_slice(magic);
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

    fn unwrap(bytes: &[u8], large: bool) -> io::Result<(Self, &[u8])> {
        let length = bytes
            .len()
            .checked_sub(DIGEST_BYTES)
            .filter(|&len| len >= MAGIC.len() + HEADER_BYTES && bytes.len() <= MAX_FRAME)
            .ok_or_else(|| invalid("invalid catalog turnover record length"))?;
        let (body, checksum) = bytes.split_at(length);
        if &Sha256::digest(body)[..] != checksum {
            return Err(invalid("invalid catalog turnover checksum"));
        }
        let protected_magic = if large {
            LARGE_PROTECTED_MAGIC
        } else {
            PROTECTED_MAGIC
        };
        let wrong_format = || invalid("catalog turnover record does not match the profile");
        let (protected, payload) = if let Some(payload) = body.strip_prefix(protected_magic) {
            (true, payload)
        } else if !large {
            (false, body.strip_prefix(MAGIC).ok_or_else(wrong_format)?)
        } else {
            return Err(wrong_format());
        };
        let (header, payload) = payload.split_first_chunk::<HEADER_BYTES>().unwrap();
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
        Ok((
            Self {
                serial,
                protected,
                marked,
            },
            nested,
        ))
    }
}

impl Routes {
    pub(super) fn decode_turnover(base: &Config, bytes: &[u8], listener: u16) -> io::Result<Self> {
        let (turnover, nested) = Turnover::unwrap(bytes, base.members.large)?;
        // The legacy decoder already checks exact base bytes or canonical
        // member records and replacement history. Never unwrap a nested lifecycle record.
        let mut routes = Self::decode_legacy(base, nested, listener)?;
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

    pub(in crate::frontend::cluster::catalog) fn protected_turnover(&self) -> bool {
        self.turnover.protected
    }

    pub(in crate::frontend::cluster::catalog) fn protect_turnover(&self) -> io::Result<Self> {
        if self.protected_turnover()
            || !self.marked().is_empty()
            || self.current.large && self.serial() != 0
        {
            return Err(invalid(
                "catalog turnover protection requires an unprotected catalog without a mark",
            ));
        }
        self.advance_turnover(Vec::new(), true)
    }

    pub(in crate::frontend::cluster::catalog) fn enable_turnover(&self) -> io::Result<Self> {
        if self.current.large {
            return Err(invalid("large catalogs require protected turnover"));
        }
        if self.serial() != 0 {
            return Err(invalid("catalog turnover is already enabled"));
        }
        self.advance_turnover(Vec::new(), false)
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
        self.advance_turnover(sorted, self.protected_turnover())
    }

    pub(in crate::frontend::cluster::catalog) fn clear_turnover(&self) -> io::Result<Self> {
        if self.marked().is_empty() {
            return Err(invalid("no active catalog turnover mark"));
        }
        self.advance_turnover(Vec::new(), self.protected_turnover())
    }

    pub(in crate::frontend::cluster::catalog) fn barrier(&self) -> io::Result<Self> {
        if self.current.large {
            return Err(invalid("catalog sweep barrier requires a standard catalog"));
        }
        if self.serial() == 0 || !self.marked().is_empty() {
            return Err(invalid(
                "catalog turnover barrier requires enabled unmarked state",
            ));
        }
        self.advance_turnover(Vec::new(), self.protected_turnover())
    }

    pub(in crate::frontend::cluster::catalog) fn large_barrier(&self) -> io::Result<Self> {
        if !self.current.large || !self.protected_turnover() || self.serial() == 0 {
            return Err(invalid(
                "large catalog sweep barrier requires protected large turnover",
            ));
        }
        if !self.marked().is_empty() {
            return Err(invalid(
                "large catalog sweep barrier requires unmarked state",
            ));
        }
        self.advance_turnover(Vec::new(), true)
    }

    fn advance_turnover(&self, marked: Vec<Candidate>, protected: bool) -> io::Result<Self> {
        if !self.two_copy || !self.is_active() {
            return Err(invalid(
                "catalog turnover requires an active two-copy placement",
            ));
        }
        let serial = self
            .serial()
            .checked_add(1)
            .ok_or_else(|| invalid("catalog turnover serial exhausted"))?;
        let turnover = Turnover {
            serial,
            protected,
            marked,
        };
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
    const V5: &[u8] = b"forge-catalog-routes-v5\0";
    const A: Candidate = ([10; 32], 45, 67);
    const B: Candidate = ([11; 32], OBJECT_LIMIT as u64, i64::MAX);

    fn base(two_copy: bool) -> Config {
        Config {
            cluster_id: 1000,
            member_ids: [2001, 2002, 2003],
            endpoints: [21001, 21002, 21003],
            groups: vec![[22001, 22002, 22003]],
            two_copy,
            striped: false,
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
        wire_version(b"forge-catalog-routes-v3\0", nested, serial, marked)
    }

    fn wire_version(magic: &[u8], nested: &[u8], serial: u64, marked: &[Candidate]) -> Vec<u8> {
        let mut bytes = magic.to_vec();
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
    fn protection_uses_one_serial_and_reopens_exactly() {
        let config = base(true);
        let initial = Routes::initial(&config);
        let grown = initial
            .begin(&config, FIRST, PINS, 17)
            .unwrap()
            .finish()
            .unwrap()
            .begin_replacement(&config, 4, PINS[1], [55; 32])
            .unwrap()
            .finish_replacement()
            .unwrap();
        for prior in [initial, grown.enable_turnover().unwrap()] {
            let nested = prior.encode_legacy(&config).unwrap();
            let protected = prior.protect_turnover().unwrap();
            let serial = prior.serial() + 1;
            let magic = b"forge-catalog-routes-v4\0";
            let bytes = protected.encode(&config).unwrap();
            assert_eq!(bytes, wire_version(magic, &nested, serial, &[]));
            // The previous decoder recognized only V3 as an envelope
            // and otherwise delegated to the unchanged legacy decoder.
            assert!(!bytes.starts_with(b"forge-catalog-routes-v3\0"));
            assert!(Routes::decode_legacy(&config, &bytes, 0).is_err());
            let protected = reopen(&config, &protected);
            assert!(protected.protected_turnover());
            assert_eq!(protected.current, prior.current);
            assert_eq!(protected.version().unwrap(), prior.version().unwrap() + 1);
            assert!(protected.follows(&prior));
            assert!(protected.protect_turnover().is_err());
            let marked = protected.mark_turnover(vec![A]).unwrap();
            assert_eq!(
                marked.encode(&config).unwrap(),
                wire_version(magic, &nested, serial + 1, &[A])
            );
            let cleared = marked.clear_turnover().unwrap().barrier().unwrap();
            assert!(reopen(&config, &cleared).protected_turnover());
            assert!(cleared.follows(&marked));
            assert!(cleared.follows(&prior));
        }
    }

    #[test]
    fn protection_refuses_invalid_states_and_impossible_skips() {
        let config = base(true);
        let strict = base(false);
        let mut large = config.clone();
        large.members.large = true;
        assert!(Routes::initial(&strict).protect_turnover().is_err());
        for unsupported in [strict, large] {
            let nested = unsupported.encode().unwrap();
            assert!(
                Routes::decode(
                    &unsupported,
                    &wire_version(b"forge-catalog-routes-v4\0", &nested, 1, &[]),
                    0
                )
                .is_err()
            );
        }

        let initial = Routes::initial(&config);
        let nested = initial.encode(&config).unwrap();
        let enabled = initial.enable_turnover().unwrap();
        let marked = enabled.mark_turnover(vec![A]).unwrap();
        let copying = enabled.begin(&config, FIRST, PINS, 2).unwrap();
        let rebuilding = enabled
            .begin_replacement(&config, 0, [1; 32], [44; 32])
            .unwrap();
        for blocked in [&marked, &copying, &rebuilding] {
            assert!(blocked.protect_turnover().is_err());
        }
        let protected = marked
            .clear_turnover()
            .unwrap()
            .protect_turnover()
            .unwrap()
            .mark_turnover(vec![B])
            .unwrap();
        assert!(protected.follows(&marked));
        for serial in [2, 3, 4] {
            let forged = wire_version(b"forge-catalog-routes-v4\0", &nested, serial, &[B]);
            assert!(
                !Routes::decode(&config, &forged, 0)
                    .unwrap()
                    .follows(&marked)
            );
        }
        let downgrade = marked
            .clear_turnover()
            .unwrap()
            .barrier()
            .unwrap()
            .barrier()
            .unwrap()
            .barrier()
            .unwrap();
        assert!(downgrade.serial() > protected.serial());
        assert!(!downgrade.follows(&protected));

        let magic = b"forge-catalog-routes-v4\0";
        let valid = wire_version(magic, &nested, 2, &[A]);
        for end in 0..valid.len() {
            assert!(Routes::decode(&config, &valid[..end], 0).is_err());
        }
        for (serial, candidates) in [(0, &[][..]), (1, &[A][..]), (2, &[A, A][..])] {
            assert!(
                Routes::decode(
                    &config,
                    &wire_version(magic, &nested, serial, candidates),
                    0
                )
                .is_err()
            );
        }
        assert!(Routes::decode(&config, &wire_version(magic, &valid, 2, &[]), 0).is_err());
        let last = wire_version(magic, &nested, i64::MAX as u64 - 1, &[]);
        assert!(
            Routes::decode(&config, &last, 0)
                .unwrap()
                .barrier()
                .is_err()
        );
    }

    #[test]
    fn protection_retains_placement_lineage_across_skipped_growth() {
        let config = base(true);
        let initial = Routes::initial(&config);
        let protected = initial.protect_turnover().unwrap();
        let rebuilding = protected
            .begin_replacement(&config, 0, [1; 32], [44; 32])
            .unwrap();
        let replaced = rebuilding.finish_replacement().unwrap();
        let copying = replaced.begin(&config, FIRST, PINS, 17).unwrap();
        let grown = copying.finish().unwrap();
        for routes in [&rebuilding, &replaced, &copying, &grown] {
            assert!(reopen(&config, routes).protected_turnover());
            assert_eq!(routes.serial(), 1);
            assert!(routes.follows(&initial));
        }
        assert!(grown.follows(&rebuilding));
        assert_eq!(
            grown.current.ids,
            vec![[44; 32], [2; 32], [3; 32], PINS[0], PINS[1], PINS[2]]
        );
        assert_eq!(grown.current.added, vec![(FIRST, 17)]);
        assert!(
            grown
                .begin_replacement(&config, 0, [44; 32], [1; 32])
                .is_err()
        );

        let newer_unprotected = initial
            .enable_turnover()
            .unwrap()
            .begin_replacement(&config, 0, [1; 32], [44; 32])
            .unwrap()
            .finish_replacement()
            .unwrap()
            .begin(&config, FIRST, PINS, 17)
            .unwrap()
            .finish()
            .unwrap()
            .barrier()
            .unwrap();
        assert!(!newer_unprotected.follows(&protected));
        let real_successor = newer_unprotected.protect_turnover().unwrap();
        assert!(real_successor.follows(&newer_unprotected));
        assert!(real_successor.follows(&protected));
    }

    #[test]
    fn large_v5_preserves_exact_placement_bytes_and_protection() {
        let mut config = base(true);
        config.members.large = true;
        let initial = Routes::initial(&config);
        let nested = config.encode().unwrap();
        assert_eq!(initial.encode(&config).unwrap(), nested);
        assert!(initial.enable_turnover().is_err());

        let protected = initial.protect_turnover().unwrap();
        let bytes = protected.encode(&config).unwrap();
        assert_eq!(bytes, wire_version(V5, &nested, 1, &[]));
        assert!(!bytes.starts_with(b"forge-catalog-routes-v3\0"));
        assert!(!bytes.starts_with(b"forge-catalog-routes-v4\0"));
        assert!(Routes::decode_legacy(&config, &bytes, 0).is_err());
        let protected = reopen(&config, &protected);
        assert!(protected.protected_turnover());
        assert_eq!(protected.current, initial.current);
        assert_eq!(protected.version().unwrap(), 2);
        assert!(protected.follows(&initial));
        assert!(protected.protect_turnover().is_err());
        assert!(protected.enable_turnover().is_err());
        assert!(protected.barrier().is_err());

        let large = ([12; 32], 128 << 20, i64::MAX);
        let marked = protected.mark_turnover(vec![A, B, large]).unwrap();
        assert_eq!(
            marked.encode(&config).unwrap(),
            wire_version(V5, &nested, 2, &[A, B, large])
        );
        let marked = reopen(&config, &marked);
        assert_eq!(marked.marked(), &[A, B, large]);
        assert!(marked.follows(&protected));
        assert!(!protected.follows(&marked));

        let cleared = reopen(&config, &marked.clear_turnover().unwrap());
        assert_eq!(
            cleared.encode(&config).unwrap(),
            wire_version(V5, &nested, 3, &[])
        );
        assert!(cleared.protected_turnover());
        assert!(cleared.follows(&marked));
        assert!(!initial.follows(&cleared));

        let copying = cleared.begin(&config, FIRST, PINS, 17).unwrap();
        let grown = copying.finish().unwrap();
        let rebuilding = grown
            .begin_replacement(&config, 4, PINS[1], [44; 32])
            .unwrap();
        let active = rebuilding.finish_replacement().unwrap();
        for route in [copying, grown, rebuilding, active.clone()] {
            assert_eq!(
                route.encode(&config).unwrap(),
                wire_version(V5, &route.encode_legacy(&config).unwrap(), 3, &[]),
            );
            assert!(reopen(&config, &route).protected_turnover());
            assert!(route.follows(&cleared));
        }
        // Even a later placement with the same lineage cannot forget protection.
        let later_unprotected = initial
            .begin(&config, FIRST, PINS, 17)
            .unwrap()
            .finish()
            .unwrap()
            .begin_replacement(&config, 4, PINS[1], [44; 32])
            .unwrap()
            .finish_replacement()
            .unwrap()
            .begin(
                &config,
                [25001, 25002, 25003],
                [[51; 32], [52; 32], [53; 32]],
                3,
            )
            .unwrap()
            .finish()
            .unwrap();
        assert!(!later_unprotected.follows(&active));
        assert!(!active.follows(&later_unprotected));
    }

    #[test]
    fn large_sweep_barrier_preserves_v5_and_exact_topology() {
        let mut config = base(true);
        config.members.large = true;
        let protected = Routes::initial(&config).protect_turnover().unwrap();
        let active = protected
            .begin(&config, FIRST, PINS, 17)
            .unwrap()
            .finish()
            .unwrap()
            .begin_replacement(&config, 4, PINS[1], [44; 32])
            .unwrap()
            .finish_replacement()
            .unwrap();
        let nested = active.encode_legacy(&config).unwrap();
        let barrier = active.large_barrier().unwrap();
        assert_eq!(barrier.serial(), active.serial() + 1);
        assert_eq!(barrier.version().unwrap(), active.version().unwrap() + 1);
        assert_eq!(barrier.current, active.current);
        assert!(barrier.protected_turnover());
        assert!(barrier.marked().is_empty());
        assert!(barrier.follows(&active));
        assert!(!active.follows(&barrier));
        assert_eq!(
            barrier.encode(&config).unwrap(),
            wire_version(V5, &nested, 2, &[])
        );
        assert!(reopen(&config, &barrier).follows(&active));
        assert!(barrier.barrier().is_err());
    }

    #[test]
    fn large_sweep_barrier_refuses_wrong_profile_mark_and_busy_placement() {
        let standard = Routes::initial(&base(true)).protect_turnover().unwrap();
        let mut config = base(true);
        config.members.large = true;
        let initial = Routes::initial(&config);
        let protected = initial.protect_turnover().unwrap();
        let mut strict = protected.clone();
        strict.two_copy = false;
        let marked = protected.mark_turnover(vec![A]).unwrap();
        let copying = protected.begin(&config, FIRST, PINS, 17).unwrap();
        let rebuilding = protected
            .begin_replacement(&config, 0, [1; 32], [44; 32])
            .unwrap();
        let exhausted = Routes::decode(
            &config,
            &wire_version(V5, &config.encode().unwrap(), i64::MAX as u64 - 1, &[]),
            0,
        )
        .unwrap();

        for (route, expected) in [
            (
                &standard,
                "large catalog sweep barrier requires protected large turnover",
            ),
            (
                &initial,
                "large catalog sweep barrier requires protected large turnover",
            ),
            (
                &strict,
                "catalog turnover requires an active two-copy placement",
            ),
            (
                &marked,
                "large catalog sweep barrier requires unmarked state",
            ),
            (
                &copying,
                "catalog turnover requires an active two-copy placement",
            ),
            (
                &rebuilding,
                "catalog turnover requires an active two-copy placement",
            ),
            (&exhausted, "catalog transition counter exhausted"),
        ] {
            let error = route
                .large_barrier()
                .err()
                .expect("unsafe sweep barrier accepted");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn large_v5_rejects_resealed_wrong_profiles_bounds_and_topology() {
        let standard = base(true);
        let mut large = standard.clone();
        large.members.large = true;
        let mut strict = large.clone();
        strict.two_copy = false;
        let initial = Routes::initial(&large);
        let nested = large.encode().unwrap();
        let large_limit = 128 << 20;
        let valid = ([12; 32], large_limit, 68);

        for magic in [b"forge-catalog-routes-v3\0", b"forge-catalog-routes-v4\0"] {
            assert!(Routes::decode(&large, &wire_version(magic, &nested, 1, &[]), 0).is_err());
        }
        let wrapped = wire_version(V5, &nested, 2, &[valid]);
        let std_nested = standard.encode().unwrap();
        assert!(Routes::decode(&standard, &wire_version(V5, &std_nested, 1, &[]), 0).is_err());
        assert!(Routes::decode(&large, &wire_version(V5, &std_nested, 1, &[]), 0).is_err());
        assert!(Routes::decode(&strict, &wrapped, 0).is_err());
        assert!(Routes::initial(&strict).protect_turnover().is_err());
        assert!(Routes::decode(&large, &wire_version(V5, &wrapped, 1, &[]), 0).is_err());
        let mut damaged = wrapped.clone();
        damaged[V5.len()] ^= 1;
        assert!(Routes::decode(&large, &damaged, 0).is_err());
        for end in 0..wrapped.len() {
            assert!(Routes::decode(&large, &wrapped[..end], 0).is_err());
        }
        let overfull: Vec<_> = (1..=17).map(|id| ([id; 32], large_limit, 69)).collect();
        let full = &overfull[..16];
        let opened = Routes::decode(&large, &wire_version(V5, &nested, 2, full), 0).unwrap();
        assert_eq!(opened.marked(), full);
        assert!(
            Routes::decode(
                &standard,
                &wire_version(b"forge-catalog-routes-v4\0", &std_nested, 2, &[valid]),
                0
            )
            .is_err()
        );
        for (serial, items) in [
            (0, &[][..]),
            (1, &[valid][..]),
            (2, &[([12; 32], 0, 68)][..]),
            (2, &[([12; 32], large_limit + 1, 68)][..]),
            (2, &[([12; 32], large_limit, 0)][..]),
            (2, &[valid, valid][..]),
            (2, &[valid, A][..]),
            (2, overfull.as_slice()),
            (i64::MAX as u64, &[][..]),
        ] {
            assert!(Routes::decode(&large, &wire_version(V5, &nested, serial, items), 0).is_err());
            if serial == 2 {
                assert!(
                    initial
                        .protect_turnover()
                        .unwrap()
                        .mark_turnover(items.to_vec())
                        .is_err()
                );
            }
        }

        let copying = initial.begin(&large, FIRST, PINS, 17).unwrap();
        let rebuilding = initial
            .begin_replacement(&large, 0, [1; 32], [44; 32])
            .unwrap();
        for busy in [&copying, &rebuilding] {
            assert!(busy.protect_turnover().is_err());
            let nested_busy = busy.encode(&large).unwrap();
            assert!(
                Routes::decode(&large, &wire_version(V5, &nested_busy, 2, &[valid]), 0).is_err()
            );
        }
        let marked = Routes::decode(&large, &wrapped, 0).unwrap();
        assert!(marked.begin(&large, FIRST, PINS, 17).is_err());
        assert!(
            marked
                .begin_replacement(&large, 0, [1; 32], [44; 32])
                .is_err()
        );
        assert!(marked.protect_turnover().is_err());

        let grown = copying.finish().unwrap().encode(&large).unwrap();
        let forged = wire_version(V5, &grown, 2, &[valid]);
        assert!(!Routes::decode(&large, &forged, 0).unwrap().follows(&marked));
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
