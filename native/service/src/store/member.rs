//! A member identifies one store, independent of the address serving it.
//! Older stores have no table. Row 1 fences old readers after a Tree action
//! commits, including on stores that have never had an assigned identity.
//! Sparse large owners replace their ordinary identity row with row 3.
use super::*;
use redb::TableHandle;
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
const SPARSE_LARGE: u8 = 3;
const DISPOSABLE: u8 = 4;

fn mapping_checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-mapping-volume-v1\0")
        .chain_update(id)
        .finalize()
        .into()
}

fn disposable_checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-disposable-owner-v1\0")
        .chain_update(id)
        .finalize()
        .into()
}

fn sparse_large_checksum(id: Key) -> Key {
    Sha256::new()
        .chain_update(b"forge-sparse-large-owner-v1\0")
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
    initialize_dedicated(tx, MAPPING, mapping_checksum)
}

pub(super) fn initialize_disposable(tx: &redb::WriteTransaction) -> io::Result<()> {
    initialize_dedicated(tx, DISPOSABLE, disposable_checksum)
}

fn initialize_dedicated(
    tx: &redb::WriteTransaction,
    key: u8,
    checksum: fn(Key) -> Key,
) -> io::Result<()> {
    let id = fresh_id()?;
    tx.open_table(MEMBER)
        .map_err(Error::other)?
        .insert(key, (&id, &checksum(id)))
        .map_err(Error::other)?;
    Ok(())
}

pub(super) fn read_for(tx: &redb::ReadTransaction, format: StoreFormat) -> io::Result<Option<Key>> {
    if format == StoreFormat::Large
        && let Some(id) = sparse_large(tx)?
    {
        return Ok(Some(id));
    }
    match format {
        StoreFormat::Mapping => read_dedicated(tx, MAPPING, mapping_checksum).map(Some),
        StoreFormat::Disposable => read_dedicated(tx, DISPOSABLE, disposable_checksum).map(Some),
        _ => read(tx),
    }
}

fn read_dedicated(
    tx: &redb::ReadTransaction,
    key: u8,
    checksum: fn(Key) -> Key,
) -> io::Result<Key> {
    let table = tx.open_table(MEMBER).map_err(|_| corrupt())?;
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    let row = table.get(key).map_err(Error::other)?.ok_or_else(corrupt)?;
    let (id, expected) = row.value();
    if *id == [0; 32] || checksum(*id) != *expected {
        return Err(corrupt());
    }
    Ok(*id)
}

fn sparse_row(
    table: &impl ReadableTable<u8, (&'static Key, &'static Key)>,
) -> io::Result<Option<Key>> {
    let Some(row) = table.get(SPARSE_LARGE).map_err(Error::other)? else {
        return Ok(None);
    };
    let (id, seal) = row.value();
    if table.len().map_err(Error::other)? != 1
        || *id == [0; 32]
        || sparse_large_checksum(*id) != *seal
    {
        return Err(corrupt());
    }
    Ok(Some(*id))
}

/// Read the sparse format fence. A missing fence leaves ordinary member
/// validation to `read_for`.
pub(super) fn sparse_large(tx: &redb::ReadTransaction) -> io::Result<Option<Key>> {
    let table = match tx.open_table(MEMBER) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(Error::other(error)),
    };
    let Some(id) = sparse_row(&table)? else {
        return Ok(None);
    };
    if placement::read(tx)?.is_some()
        || action_usage(&tx.open_table(USAGE).map_err(Error::other)?)? != (0, 0)
    {
        return Err(corrupt());
    }
    match tx.open_table(ACTIONS) {
        Ok(actions) if !actions.is_empty().map_err(Error::other)? => return Err(corrupt()),
        Ok(_) | Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(error) => return Err(Error::other(error)),
    }
    Ok(Some(id))
}

/// Stage the format fence in the same transaction as sparse reclamation.
/// The caller must have verified the dedicated large owner and its index
/// table set under the exclusive store lock. Sparse owners must remain
/// CAS-only after this transaction commits.
pub(super) fn stage_sparse_large(tx: &redb::WriteTransaction, id: Key) -> io::Result<()> {
    if id == [0; 32] {
        return Err(corrupt());
    }
    if tx
        .list_multimap_tables()
        .map_err(Error::other)?
        .next()
        .is_some()
    {
        return Err(corrupt());
    }
    // Opening an absent table in a write transaction would create it.
    let (mut member, mut usage, mut actions) = (false, false, false);
    for table in tx.list_tables().map_err(Error::other)? {
        let name = table.name();
        if name == placement::RECEIPT.name() {
            return Err(corrupt());
        }
        member |= name == MEMBER.name();
        usage |= name == USAGE.name();
        actions |= name == ACTIONS.name();
    }
    if !member
        || !usage
        || action_usage(&tx.open_table(USAGE).map_err(Error::other)?)? != (0, 0)
        || actions
            && !tx
                .open_table(ACTIONS)
                .map_err(Error::other)?
                .is_empty()
                .map_err(Error::other)?
    {
        return Err(corrupt());
    }
    let mut table = tx.open_table(MEMBER).map_err(Error::other)?;
    if let Some(existing) = sparse_row(&table)? {
        return if existing == id {
            Ok(())
        } else {
            Err(corrupt())
        };
    }
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    {
        let row = table.get(ID).map_err(Error::other)?.ok_or_else(corrupt)?;
        if row.value() != (&id, &checksum(id)) {
            return Err(corrupt());
        }
    }
    table.remove(ID).map_err(Error::other)?;
    table
        .insert(SPARSE_LARGE, (&id, &sparse_large_checksum(id)))
        .map_err(Error::other)?;
    Ok(())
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
        if matches!(self.format, StoreFormat::Mapping | StoreFormat::Disposable) {
            return self.member_id()?.ok_or_else(corrupt);
        }
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        if placement::read(&tx)?.is_some() {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "an action authority cannot receive a storage identity",
            ));
        }
        if self.format == StoreFormat::Large
            && let Some(id) = sparse_large(&tx)?
        {
            return Ok(id);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::cas_dir::Dir;
    use redb::backends::InMemoryBackend;

    const PIN: Key = [21; 32];
    const OTHER: Key = [90; 32];

    fn index(rows: &[(u8, Key, Key)]) -> Database {
        let db = Database::builder()
            .create_with_backend(InMemoryBackend::new())
            .unwrap();
        let tx = db.begin_write().unwrap();
        tx.open_table(USAGE).unwrap().insert(0, (0, 0)).unwrap();
        if !rows.is_empty() {
            let mut table = tx.open_table(MEMBER).unwrap();
            for &(key, id, seal) in rows {
                table.insert(key, (&id, &seal)).unwrap();
            }
        }
        tx.commit().unwrap();
        db
    }

    #[test]
    fn sparse_large_replaces_the_old_row_and_rejects_other_profiles() {
        let db = index(&[(ID, PIN, checksum(PIN))]);
        let tx = db.begin_write().unwrap();
        assert!(stage_sparse_large(&tx, OTHER).is_err());
        stage_sparse_large(&tx, PIN).unwrap();
        tx.abort().unwrap();

        let snapshot = db.begin_read().unwrap();
        assert_eq!(sparse_large(&snapshot).unwrap(), None);
        assert_eq!(read(&snapshot).unwrap(), Some(PIN));
        drop(snapshot);

        let tx = db.begin_write().unwrap();
        stage_sparse_large(&tx, PIN).unwrap();
        stage_sparse_large(&tx, PIN).unwrap();
        assert!(stage_sparse_large(&tx, OTHER).is_err());
        tx.commit().unwrap();

        let tx = db.begin_read().unwrap();
        assert_eq!(sparse_large(&tx).unwrap(), Some(PIN));
        assert_eq!(read_for(&tx, StoreFormat::Large).unwrap(), Some(PIN));
        assert!(read(&tx).is_err());
        assert!(read_for(&tx, StoreFormat::Standard).is_err());
        assert!(read_for(&tx, StoreFormat::Mapping).is_err());
        assert!(matches!(
            tx.open_table(ACTIONS),
            Err(redb::TableError::TableDoesNotExist(_))
        ));
        let table = tx.open_table(MEMBER).unwrap();
        assert_eq!(table.len().unwrap(), 1);
        assert!(table.get(ID).unwrap().is_none());
        assert_eq!(
            table.get(3).unwrap().unwrap().value(),
            (&PIN, &sparse_large_checksum(PIN))
        );
    }

    #[test]
    fn sparse_large_refuses_unbound_mixed_and_malformed_rows() {
        let valid = (SPARSE_LARGE, PIN, sparse_large_checksum(PIN));
        for rows in [
            vec![(SPARSE_LARGE, [0; 32], sparse_large_checksum([0; 32]))],
            vec![(SPARSE_LARGE, PIN, checksum(PIN))],
            vec![valid, (ID, PIN, checksum(PIN))],
            vec![valid, (TREE, PIN, tree_checksum(PIN))],
            vec![valid, (MAPPING, PIN, mapping_checksum(PIN))],
        ] {
            let db = index(&rows);
            let snapshot = db.begin_read().unwrap();
            assert!(sparse_large(&snapshot).is_err());
            assert!(read_for(&snapshot, StoreFormat::Large).is_err());
            assert!(stage_sparse_large(&db.begin_write().unwrap(), PIN).is_err());
        }
        for rows in [
            vec![],
            vec![(MAPPING, PIN, mapping_checksum(PIN))],
            vec![(ID, PIN, checksum(PIN)), (TREE, PIN, tree_checksum(PIN))],
        ] {
            let db = index(&rows);
            assert_eq!(sparse_large(&db.begin_read().unwrap()).unwrap(), None);
            assert!(stage_sparse_large(&db.begin_write().unwrap(), PIN).is_err());
        }
    }

    #[test]
    fn sparse_large_rejects_action_rows_even_without_usage() {
        for row in [
            (ID, PIN, checksum(PIN)),
            (SPARSE_LARGE, PIN, sparse_large_checksum(PIN)),
        ] {
            let db = index(&[row]);
            let tx = db.begin_write().unwrap();
            tx.open_table(ACTIONS)
                .unwrap()
                .insert((&OTHER, 1), (&OTHER, &b"action"[..]))
                .unwrap();
            assert!(stage_sparse_large(&tx, PIN).is_err());
            tx.commit().unwrap();

            let tx = db.begin_read().unwrap();
            if row.0 == SPARSE_LARGE {
                assert!(sparse_large(&tx).is_err());
            } else {
                assert_eq!(read_for(&tx, StoreFormat::Large).unwrap(), Some(PIN));
            }
        }
    }

    #[test]
    fn ensuring_a_large_member_keeps_ordinary_format_and_never_reassigns_sparse_id() {
        let dir = Dir::new();
        let open = |existing| Store::open_large(&dir.0, 1024, 4, 8, existing).unwrap();
        let mut store = open(false);
        let pin = store.ensure_member_id().unwrap();
        drop(store);

        let mut store = open(true);
        assert_eq!(store.ensure_member_id().unwrap(), pin);
        assert_eq!(read(&store.db.begin_read().unwrap()).unwrap(), Some(pin));
        assert_eq!(sparse_large(&store.db.begin_read().unwrap()).unwrap(), None);
        let tx = store.db.begin_write().unwrap();
        stage_sparse_large(&tx, pin).unwrap();
        tx.commit().unwrap();
        drop(store);

        let mut store = open(true);
        assert_eq!(store.member_id().unwrap(), Some(pin));
        assert_eq!(store.ensure_member_id().unwrap(), pin);
        assert_eq!(
            sparse_large(&store.db.begin_read().unwrap()).unwrap(),
            Some(pin)
        );
    }
}

// Disposable cyclic owners are never ordinary or sparse durable replicas.
// Bind even the configured quotas before deciding whether to trim any tail.
const CYCLE: u8 = 5;

fn cycle_seal(id: Key, limits: [u64; 3]) -> Key {
    let mut hash = Sha256::new()
        .chain_update(b"forge-disposable-cycle-v1\0")
        .chain_update(id);
    for limit in limits {
        hash.update(limit.to_be_bytes());
    }
    hash.finalize().into()
}

pub(super) fn initialize_cycle(tx: &redb::WriteTransaction, limits: [u64; 3]) -> io::Result<()> {
    let id = fresh_id()?;
    tx.open_table(MEMBER)
        .map_err(Error::other)?
        .insert(CYCLE, (&id, &cycle_seal(id, limits)))
        .map_err(Error::other)?;
    Ok(())
}

pub(super) fn cycle(tx: &redb::ReadTransaction, limits: [u64; 3]) -> io::Result<Key> {
    let table = tx.open_table(MEMBER).map_err(|_| corrupt())?;
    if table.len().map_err(Error::other)? != 1 {
        return Err(corrupt());
    }
    let row = table
        .get(CYCLE)
        .map_err(Error::other)?
        .ok_or_else(corrupt)?;
    let (id, seal) = row.value();
    if *id == [0; 32] || *seal != cycle_seal(*id, limits) {
        return Err(corrupt());
    }
    Ok(*id)
}
