//! Last membership accepted alongside the action index. This detects an
//! isolated snapshot rollback, not restoring the two together.
use super::*;

pub(super) mod replacement;

pub(super) const RECEIPT: TableDefinition<u8, (u64, &Key, &Key)> =
    TableDefinition::new("placement.receipt.v1");

type Receipt = (u64, Key);
type PendingRow<'a> = (u64, &'a Key, u64, &'a Key, &'a Key);
const PENDING: TableDefinition<u8, PendingRow<'static>> =
    TableDefinition::new("placement.pending.v1");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pending {
    current: Receipt,
    next: Receipt,
}

impl Pending {
    fn validate(self) -> io::Result<()> {
        if self.current.0 == 0 || self.current.0.checked_add(1) != Some(self.next.0) {
            return Err(corrupt());
        }
        Ok(())
    }

    fn checksum(self) -> Key {
        Sha256::new()
            .chain_update(b"forge-placement-pending-v1\0")
            .chain_update(self.current.0.to_le_bytes())
            .chain_update(self.current.1)
            .chain_update(self.next.0.to_le_bytes())
            .chain_update(self.next.1)
            .finalize()
            .into()
    }

    fn stage(self, tx: &redb::WriteTransaction) -> io::Result<()> {
        tx.open_table(PENDING)
            .map_err(Error::other)?
            .insert(
                0,
                (
                    self.current.0,
                    &self.current.1,
                    self.next.0,
                    &self.next.1,
                    &self.checksum(),
                ),
            )
            .map_err(Error::other)?;
        Ok(())
    }
}

fn checksum(generation: u64, fingerprint: &Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-placement-receipt-v1\0")
        .chain_update(generation.to_le_bytes())
        .chain_update(fingerprint)
        .finalize()
        .into()
}

fn replacement_fence((generation, fingerprint): Receipt) -> Key {
    Sha256::new()
        .chain_update(b"forge-placement-replacement-v1\0")
        .chain_update(generation.to_le_bytes())
        .chain_update(fingerprint)
        .finalize()
        .into()
}

fn read_fenced(tx: &redb::ReadTransaction) -> io::Result<Option<(Receipt, bool)>> {
    let table = match tx.open_table(RECEIPT) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(Error::other(error)),
    };
    let len = table.len().map_err(Error::other)?;
    if !(1..=2).contains(&len) {
        return Err(corrupt());
    }
    let row = table.get(0).map_err(Error::other)?.ok_or_else(corrupt)?;
    let (generation, fingerprint, expected) = row.value();
    if generation == 0 || checksum(generation, fingerprint) != *expected {
        return Err(corrupt());
    }
    let current = (generation, *fingerprint);
    if len == 2 {
        let guard = table.get(1).map_err(Error::other)?.ok_or_else(corrupt)?;
        let (g, f, seal) = guard.value();
        if (g, *f) != current || *seal != replacement_fence(current) {
            return Err(corrupt());
        }
    }
    Ok(Some((current, len == 2)))
}

pub(super) fn read(tx: &redb::ReadTransaction) -> io::Result<Option<Receipt>> {
    Ok(read_fenced(tx)?.map(|(receipt, _)| receipt))
}

fn read_pending(tx: &redb::ReadTransaction, current: Receipt) -> io::Result<Option<Pending>> {
    let table = match tx.open_table(PENDING) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(Error::other(error)),
    };
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    let row = table.get(0).map_err(Error::other)?.ok_or_else(corrupt)?;
    let (generation, fingerprint, next_generation, next_fingerprint, seal) = row.value();
    let pending = Pending {
        current: (generation, *fingerprint),
        next: (next_generation, *next_fingerprint),
    };
    pending.validate()?;
    if pending.current != current || pending.checksum() != *seal {
        return Err(corrupt());
    }
    Ok(Some(pending))
}

impl Store {
    /// Absent on older action stores. Treat an empty or malformed table as corruption.
    pub fn placement_receipt(&self) -> io::Result<Option<(u64, Key)>> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        read(&tx)
    }

    /// Check at startup or under the offline placement lock. Reopening the
    /// same generation without a pending change costs no metadata write.
    pub fn accept_placement(&mut self, generation: u64, fingerprint: Key) -> io::Result<()> {
        self.require_no_replacement()?;
        if generation == 0 {
            return Err(corrupt());
        }
        if let Some((old, stored)) = self.placement_receipt()? {
            if old == generation && stored == fingerprint {
                return self.resume_placement(generation, fingerprint);
            }
            if generation <= old {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "stale or conflicting membership in action directory",
                ));
            }
        }
        self.commit_placement((generation, fingerprint))
    }

    /// Record an exact next placement before publishing membership. The
    /// coordinator must hold the exclusive placement lock and may replace a
    /// prepare only while the current membership is still published.
    pub fn prepare_placement(&mut self, expected: (u64, Key), next: (u64, Key)) -> io::Result<()> {
        self.index_mutation(|store| store.write_prepared_placement(expected, next))
    }

    fn write_prepared_placement(&mut self, expected: Receipt, next: Receipt) -> io::Result<()> {
        self.require_no_replacement()?;
        let proposed = Pending {
            current: expected,
            next,
        };
        proposed.validate()?;
        let (current, pending) = self.placement_transition()?;
        if current != expected {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "placement changed before prepare",
            ));
        }
        if pending == Some(proposed) {
            return Ok(());
        }
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        proposed.stage(&tx)?;
        self.commit(tx)
    }

    /// Reconcile a validated membership under the placement lock. The old
    /// membership remains usable after an interrupted prepare. A published
    /// successor can finalize only the exact durable transition.
    pub fn resume_placement(&mut self, generation: u64, fingerprint: Key) -> io::Result<()> {
        self.require_no_replacement()?;
        let requested = (generation, fingerprint);
        let (current, pending) = self.placement_transition()?;
        if requested == current {
            // If publication never became visible, the old route is about
            // to serve new writes without a bridge. Its prepared successor
            // ceases to cover all acknowledged objects. Retire it durably
            // before allowing the first old-only request after a restart.
            return if pending.is_some() {
                self.commit_placement(current)
            } else {
                Ok(())
            };
        }
        if pending.is_none_or(|transition| transition.next != requested) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "membership has no matching placement prepare",
            ));
        }
        self.commit_placement(requested)
    }

    fn placement_transition(&self) -> io::Result<(Receipt, Option<Pending>)> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let current = read(&tx)?.ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidData,
                "missing committed placement receipt",
            )
        })?;
        Ok((current, read_pending(&tx, current)?))
    }

    // Offline adoption and strict finalization both clear the previous
    // transition in the same transaction that installs the new receipt.
    fn commit_placement(&mut self, receipt: Receipt) -> io::Result<()> {
        self.index_mutation(|store| store.write_placement_receipt(receipt))
    }

    fn write_placement_receipt(&mut self, receipt: Receipt) -> io::Result<()> {
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        stage_receipt(&tx, receipt)?;
        self.commit(tx)
    }
}

fn stage_receipt(
    tx: &redb::WriteTransaction,
    (generation, fingerprint): Receipt,
) -> io::Result<()> {
    {
        let mut table = tx.open_table(RECEIPT).map_err(Error::other)?;
        table.remove(1).map_err(Error::other)?;
        table
            .insert(
                0,
                (
                    generation,
                    &fingerprint,
                    &checksum(generation, &fingerprint),
                ),
            )
            .map_err(Error::other)?;
    }
    tx.delete_table(PENDING).map_err(Error::other)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use failed_sync::{Timing, inject};

    const OLD: Receipt = (3, [4; 32]);
    const NEXT: Receipt = (4, [5; 32]);
    const ALTERNATE: Receipt = (4, [6; 32]);

    fn reopen(dir: &cas_dir::Dir) -> Store {
        Store::open_existing(&dir.0, 1024, 8, 16).unwrap()
    }

    fn seeded(dir: &cas_dir::Dir) -> Store {
        let mut db = Store::open(&dir.0, 1024, 8, 16).unwrap();
        db.accept_placement(OLD.0, OLD.1).unwrap();
        db
    }

    fn resume(db: &mut Store, receipt: Receipt) -> io::Result<()> {
        db.resume_placement(receipt.0, receipt.1)
    }

    #[test]
    fn strict_recovery_does_not_bootstrap_or_adopt_unprepared_generations() {
        let dir = cas_dir::Dir::new();
        let mut db = Store::open(&dir.0, 1024, 8, 16).unwrap();
        assert!(resume(&mut db, OLD).is_err());
        assert!(db.prepare_placement(OLD, NEXT).is_err());
        assert_eq!(db.placement_receipt().unwrap(), None);
        db.accept_placement(OLD.0, OLD.1).unwrap();
        for invalid in [(0, OLD.1), (2, OLD.1), (3, NEXT.1), NEXT, (5, NEXT.1)] {
            assert!(resume(&mut db, invalid).is_err(), "{invalid:?}");
        }
        for (expected, next) in [
            ((2, OLD.1), (3, NEXT.1)),
            ((3, NEXT.1), NEXT),
            (OLD, OLD),
            (OLD, (5, NEXT.1)),
        ] {
            assert!(db.prepare_placement(expected, next).is_err());
        }
        resume(&mut db, OLD).unwrap();
        assert_eq!(db.placement_transition().unwrap(), (OLD, None));
    }

    #[test]
    fn prepare_replacement_and_exact_restarts_are_idempotent() {
        let dir = cas_dir::Dir::new();
        let mut db = seeded(&dir);
        db.prepare_placement(OLD, NEXT).unwrap();
        drop(db);
        let mut db = reopen(&dir);
        let probe = inject(&mut db, &dir.0);
        let before = probe.io_counts();
        db.prepare_placement(OLD, NEXT).unwrap();
        assert_eq!(probe.io_counts(), before);
        resume(&mut db, OLD).unwrap();
        assert_eq!(db.placement_transition().unwrap(), (OLD, None));
        let resumed = probe.io_counts();
        assert_ne!(resumed, before);
        db.accept_placement(OLD.0, OLD.1).unwrap();
        resume(&mut db, OLD).unwrap();
        assert_eq!(probe.io_counts(), resumed);
        db.prepare_placement(OLD, NEXT).unwrap();
        assert!(resume(&mut db, ALTERNATE).is_err());

        db.prepare_placement(OLD, ALTERNATE).unwrap();
        assert!(resume(&mut db, NEXT).is_err());
        drop(db);
        let mut db = reopen(&dir);
        assert!(resume(&mut db, NEXT).is_err());
        resume(&mut db, ALTERNATE).unwrap();
        drop(db);
        let mut db = reopen(&dir);
        let probe = inject(&mut db, &dir.0);
        let before = probe.io_counts();
        resume(&mut db, ALTERNATE).unwrap();
        assert!(resume(&mut db, OLD).is_err());
        assert!(db.prepare_placement(OLD, NEXT).is_err());
        assert_eq!(db.placement_transition().unwrap(), (ALTERNATE, None));
        assert_eq!(probe.io_counts(), before);
    }

    #[test]
    fn resuming_the_old_route_must_retire_a_prepared_successor_before_writes() {
        for strict in [false, true] {
            let dir = cas_dir::Dir::new();
            let mut db = seeded(&dir);
            db.prepare_placement(OLD, NEXT).unwrap();
            drop(db);
            let mut db = reopen(&dir);
            if strict {
                resume(&mut db, OLD).unwrap();
            } else {
                db.accept_placement(OLD.0, OLD.1).unwrap();
            }
            // An old-only write after this startup would never have reached
            // NEXT. Restoring that file alone must now fail strict startup.
            drop(db);
            let mut db = reopen(&dir);
            assert!(
                resume(&mut db, NEXT).is_err(),
                "stale prepare accepted after strict={strict}"
            );
            assert_eq!(db.placement_transition().unwrap(), (OLD, None));
        }
    }

    #[test]
    fn explicit_adoption_clears_pending_in_the_new_generation() {
        let dir = cas_dir::Dir::new();
        let mut db = seeded(&dir);
        db.prepare_placement(OLD, NEXT).unwrap();
        let adopted = (7, [8; 32]);
        db.accept_placement(adopted.0, adopted.1).unwrap();
        assert_eq!(db.placement_transition().unwrap(), (adopted, None));
        assert!(resume(&mut db, NEXT).is_err());
        drop(db);
        let mut db = reopen(&dir);
        resume(&mut db, adopted).unwrap();
        db.prepare_placement(adopted, (8, [9; 32])).unwrap();
    }

    #[test]
    fn malformed_or_unbound_pending_fails_closed() {
        for mode in 0..5 {
            let dir = cas_dir::Dir::new();
            let db = seeded(&dir);
            let tx = db.db.begin_write().unwrap();
            {
                let mut table = tx.open_table(PENDING).unwrap();
                let pending = Pending {
                    current: if mode == 2 { (OLD.0, [8; 32]) } else { OLD },
                    next: if mode == 3 { (5, NEXT.1) } else { NEXT },
                };
                if mode != 0 {
                    let seal = if mode == 1 {
                        [0; 32]
                    } else {
                        pending.checksum()
                    };
                    let entry = (
                        pending.current.0,
                        &pending.current.1,
                        pending.next.0,
                        &pending.next.1,
                        &seal,
                    );
                    table.insert(0, entry).unwrap();
                    if mode == 4 {
                        table.insert(1, entry).unwrap();
                    }
                }
            }
            tx.commit().unwrap();
            drop(db);
            let mut db = reopen(&dir);
            assert!(resume(&mut db, OLD).is_err(), "mode {mode}");
            assert!(resume(&mut db, NEXT).is_err(), "mode {mode}");
            assert!(db.prepare_placement(OLD, ALTERNATE).is_err(), "mode {mode}");
            assert_eq!(db.placement_receipt().unwrap(), Some(OLD));
        }
    }

    #[test]
    fn interrupted_prepare_preserves_current_and_retry_binds_exact_pair() {
        for timing in [Timing::Before, Timing::After] {
            let dir = cas_dir::Dir::new();
            let mut db = seeded(&dir);
            let fault = inject(&mut db, &dir.0);
            fault.arm(1, timing);
            assert!(db.prepare_placement(OLD, NEXT).is_err());
            assert!(fault.fired());
            assert!(db.placement_receipt().is_err());
            drop(db);

            let mut db = reopen(&dir);
            assert_eq!(db.placement_receipt().unwrap(), Some(OLD));
            resume(&mut db, OLD).unwrap();
            db.prepare_placement(OLD, NEXT).unwrap();
            resume(&mut db, NEXT).unwrap();
            assert_eq!(db.placement_transition().unwrap(), (NEXT, None));
        }
    }

    #[test]
    fn interrupted_retirement_never_releases_the_old_route_for_writes() {
        for timing in [Timing::Before, Timing::After] {
            let dir = cas_dir::Dir::new();
            let mut db = seeded(&dir);
            db.prepare_placement(OLD, NEXT).unwrap();
            let fault = inject(&mut db, &dir.0);
            fault.arm(1, timing);
            assert!(resume(&mut db, OLD).is_err());
            assert!(fault.fired());
            assert!(db.placement_receipt().is_err());
            drop(db);
            let mut db = reopen(&dir);
            resume(&mut db, OLD).unwrap();
            assert_eq!(db.placement_transition().unwrap(), (OLD, None));
            assert!(resume(&mut db, NEXT).is_err());
        }
    }

    #[test]
    fn interrupted_finalize_recovers_an_atomic_pair_and_can_retry() {
        for timing in [Timing::Before, Timing::After] {
            let dir = cas_dir::Dir::new();
            let mut db = seeded(&dir);
            let fault = inject(&mut db, &dir.0);
            db.prepare_placement(OLD, NEXT).unwrap();
            fault.arm(1, timing);
            assert!(resume(&mut db, NEXT).is_err());
            assert!(fault.fired());
            assert!(db.placement_receipt().is_err());
            drop(db);

            let mut db = reopen(&dir);
            let recovered = db.placement_transition().unwrap();
            let prepared = Pending {
                current: OLD,
                next: NEXT,
            };
            assert!(
                recovered == (OLD, Some(prepared)) || recovered == (NEXT, None),
                "partial transition: {recovered:?}"
            );
            resume(&mut db, NEXT).unwrap();
            assert_eq!(db.placement_transition().unwrap(), (NEXT, None));
        }
    }

    #[test]
    fn receipt_survives_restart_and_rejects_conflicting_history() {
        let dir = cas_dir::Dir::new();
        let open = || Store::open(&dir.0, 1024, 8, 16).unwrap();
        let mut db = open();
        assert_eq!(db.placement_receipt().unwrap(), None);
        assert!(db.accept_placement(0, [3; 32]).is_err());
        db.accept_placement(3, [4; 32]).unwrap();
        drop(db);
        let mut db = open();
        db.accept_placement(3, [4; 32]).unwrap();
        assert!(db.accept_placement(3, [2; 32]).is_err());
        assert!(db.accept_placement(2, [4; 32]).is_err());
        assert_eq!(db.placement_receipt().unwrap(), Some((3, [4; 32])));
        db.accept_placement(4, [5; 32]).unwrap();
        db.audit(None).unwrap();
        let tx = db.db.begin_write().unwrap();
        tx.open_table(RECEIPT)
            .unwrap()
            .insert(0, (4, &[9; 32], &[0; 32]))
            .unwrap();
        tx.commit().unwrap();
        assert!(db.audit(None).is_err());
        assert!(db.accept_placement(5, [6; 32]).is_err());
        assert!(db.prepare_placement(NEXT, (5, [6; 32])).is_err());
        assert!(resume(&mut db, NEXT).is_err());
    }
}
