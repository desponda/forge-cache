//! Last membership accepted alongside the action index. This detects an
//! isolated snapshot rollback, not restoring the two together.
use super::*;

pub(super) const RECEIPT: TableDefinition<u8, (u64, &Key, &Key)> =
    TableDefinition::new("placement.receipt.v1");

fn checksum(generation: u64, fingerprint: &Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-placement-receipt-v1\0")
        .chain_update(generation.to_le_bytes())
        .chain_update(fingerprint)
        .finalize()
        .into()
}

pub(super) fn read(tx: &redb::ReadTransaction) -> io::Result<Option<(u64, Key)>> {
    let table = match tx.open_table(RECEIPT) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(Error::other(error)),
    };
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    let row = table.get(0).map_err(Error::other)?.ok_or_else(corrupt)?;
    let (generation, fingerprint, expected) = row.value();
    if generation == 0 || checksum(generation, fingerprint) != *expected {
        return Err(corrupt());
    }
    Ok(Some((generation, *fingerprint)))
}

impl Store {
    /// Absent on older action stores. Treat an empty or malformed table as corruption.
    pub fn placement_receipt(&self) -> io::Result<Option<(u64, Key)>> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        read(&tx)
    }

    /// Check at startup or under the offline placement lock. Reopening the
    /// same generation must cost no metadata write.
    pub fn accept_placement(&mut self, generation: u64, fingerprint: Key) -> io::Result<()> {
        if generation == 0 {
            return Err(corrupt());
        }
        if let Some((old, stored)) = self.placement_receipt()? {
            if old == generation && stored == fingerprint {
                return Ok(());
            }
            if generation <= old {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "stale or conflicting membership in action directory",
                ));
            }
        }
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        tx.open_table(RECEIPT)
            .map_err(Error::other)?
            .insert(
                0,
                (
                    generation,
                    &fingerprint,
                    &checksum(generation, &fingerprint),
                ),
            )
            .map_err(Error::other)?;
        self.commit(tx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    }
}
