//! A member identifies one store, independent of the address serving it.
//! Older stores have no table. Row 1 fences old readers after a Tree action
//! commits, including on stores that have never had an assigned identity.
use super::*;
use std::io::Read;

pub(super) const MEMBER: TableDefinition<u8, (&Key, &Key)> = TableDefinition::new("member.v1");
const ID: u8 = 0;
const TREE: u8 = 1;

#[derive(Default)]
struct Membership {
    id: Option<Key>,
    tree: bool,
}

pub(super) fn checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-member-v1\0")
        .chain_update(id)
        .finalize()
        .into()
}

// A distinct key also fences older readers if someone renames an index.
// There is deliberately no ordinary member record on a mapping volume.
const MAPPING: u8 = 2;

fn mapping_checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-mapping-volume-v1\0")
        .chain_update(id)
        .finalize()
        .into()
}

fn tree_checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-member-v2\0tree-action\0")
        .chain_update(id)
        .finalize()
        .into()
}

fn fresh_id() -> io::Result<Key> {
    let mut id = [0; 32];
    File::open("/dev/urandom")?.read_exact(&mut id)?;
    if id == [0; 32] {
        return Err(Error::other("invalid member entropy"));
    }
    Ok(id)
}

pub(super) fn initialize_mapping(tx: &redb::WriteTransaction) -> io::Result<()> {
    let id = fresh_id()?;
    tx.open_table(MEMBER)
        .map_err(Error::other)?
        .insert(MAPPING, (&id, &mapping_checksum(id)))
        .map_err(Error::other)?;
    Ok(())
}

pub(super) fn read_for(tx: &redb::ReadTransaction, format: StoreFormat) -> io::Result<Option<Key>> {
    if format != StoreFormat::Mapping {
        return read(tx);
    }
    let table = tx.open_table(MEMBER).map_err(|_| corrupt())?;
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    let row = table
        .get(MAPPING)
        .map_err(Error::other)?
        .ok_or_else(corrupt)?;
    let (id, expected) = row.value();
    if *id == [0; 32] || mapping_checksum(*id) != *expected {
        return Err(corrupt());
    }
    Ok(Some(*id))
}

fn state(tx: &redb::ReadTransaction) -> io::Result<Membership> {
    let table = match tx.open_table(MEMBER) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Membership::default()),
        Err(error) => return Err(Error::other(error)),
    };
    let id = if let Some(row) = table.get(ID).map_err(Error::other)? {
        let (id, expected) = row.value();
        if *id == [0; 32] || checksum(*id) != *expected {
            return Err(corrupt());
        }
        Some(*id)
    } else {
        None
    };
    let tree = table.get(TREE).map_err(Error::other)?;
    let len = table.len().map_err(Error::other)?;
    if len == 0 || len != u64::from(id.is_some()) + u64::from(tree.is_some()) {
        return Err(corrupt());
    }
    if let Some(row) = &tree {
        let (bound, expected) = row.value();
        if *bound != id.unwrap_or_default() || tree_checksum(*bound) != *expected {
            return Err(corrupt());
        }
    }
    Ok(Membership {
        id,
        tree: tree.is_some(),
    })
}

pub(super) fn read(tx: &redb::ReadTransaction) -> io::Result<Option<Key>> {
    Ok(state(tx)?.id)
}

/// The identity to bind if this transaction must install the format fence.
/// All-zero binds to the absence of an identity and never serves as a pin.
pub(super) fn missing_tree_marker(tx: &redb::ReadTransaction) -> io::Result<Option<Key>> {
    let state = state(tx)?;
    Ok((!state.tree).then_some(state.id.unwrap_or_default()))
}

pub(super) fn stage_tree_marker(tx: &redb::WriteTransaction, id: Key) -> io::Result<()> {
    tx.open_table(MEMBER)
        .map_err(Error::other)?
        .insert(TREE, (&id, &tree_checksum(id)))
        .map_err(Error::other)?;
    Ok(())
}

impl Store {
    /// Inspect the persisted identity without assigning one.
    pub fn member_id(&self) -> io::Result<Option<[u8; 32]>> {
        read_for(
            &self.index()?.begin_read().map_err(Error::other)?,
            self.format,
        )
    }

    /// Assign once under exclusive store ownership. A failed commit fences
    /// the store until reopen, even if the new identity reached disk.
    pub fn ensure_member_id(&mut self) -> io::Result<[u8; 32]> {
        if self.repair_policy == debt::Policy::LargeAuthority {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "large repair authority cannot enroll as an owner",
            ));
        }
        if self.format == StoreFormat::Mapping {
            return self.member_id()?.ok_or_else(corrupt);
        }
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        if placement::read(&tx)?.is_some() {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "an action authority cannot receive a storage identity",
            ));
        }
        let old = state(&tx)?;
        drop(tx);
        if let Some(id) = old.id {
            return Ok(id);
        }
        let id = fresh_id()?;
        self.index_mutation(|store| {
            let mut tx = store.index()?.begin_write().map_err(Error::other)?;
            tx.set_durability(Durability::Immediate);
            tx.open_table(MEMBER)
                .map_err(Error::other)?
                .insert(ID, (&id, &checksum(id)))
                .map_err(Error::other)?;
            if old.tree {
                stage_tree_marker(&tx, id)?;
            }
            store.commit(tx)?;
            Ok(id)
        })
    }
}
