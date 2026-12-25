//! A member identifies one store, independent of the address serving it.
//! Older stores have no table. An existing table must never be empty.
use super::*;
use std::io::Read;

pub(super) const MEMBER: TableDefinition<u8, (&Key, &Key)> = TableDefinition::new("member.v1");

pub(super) fn checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-member-v1\0")
        .chain_update(id)
        .finalize()
        .into()
}

pub(super) fn read(tx: &redb::ReadTransaction) -> io::Result<Option<Key>> {
    let table = match tx.open_table(MEMBER) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(Error::other(error)),
    };
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    let row = table.get(0).map_err(Error::other)?.ok_or_else(corrupt)?;
    let (id, expected) = row.value();
    if *id == [0; 32] || checksum(*id) != *expected {
        return Err(corrupt());
    }
    Ok(Some(*id))
}

impl Store {
    /// Inspect the persisted identity without assigning one.
    pub fn member_id(&self) -> io::Result<Option<[u8; 32]>> {
        read(&self.index()?.begin_read().map_err(Error::other)?)
    }

    /// Assign once under exclusive store ownership. A failed commit fences
    /// the store until reopen, even if the new identity reached disk.
    pub fn ensure_member_id(&mut self) -> io::Result<[u8; 32]> {
        if let Some(id) = self.member_id()? {
            return Ok(id);
        }
        let mut id = [0; 32];
        File::open("/dev/urandom")?.read_exact(&mut id)?;
        if id == [0; 32] {
            return Err(Error::other("invalid member entropy"));
        }
        self.index_mutation(|store| {
            let mut tx = store.index()?.begin_write().map_err(Error::other)?;
            tx.set_durability(Durability::Immediate);
            tx.open_table(MEMBER)
                .map_err(Error::other)?
                .insert(0, (&id, &checksum(id)))
                .map_err(Error::other)?;
            store.commit(tx)?;
            Ok(id)
        })
    }
}
