//! Route owner traffic to one admission policy under the existing store lock.
use crate::{Store, actions};
use forge_service::store::{Placement, RetainingStore, RetentionPolicy};
use std::{
    ffi::OsStr,
    io,
    ops::{Deref, Range},
    sync::Arc,
};
use tokio::sync::Notify;

type Key = [u8; 32];

pub(crate) enum Backend {
    Standard(Store),
    Retaining(RetainingStore, Arc<Notify>),
}

impl From<Store> for Backend {
    fn from(store: Store) -> Self {
        Self::Standard(store)
    }
}

// Presence, action validation and inventory never count as popularity.
// Do not expose DerefMut. Every mutation must pass through the policy.
impl Deref for Backend {
    type Target = Store;
    fn deref(&self) -> &Store {
        match self {
            Self::Standard(db) => db,
            Self::Retaining(db, _) => db.store(),
        }
    }
}

pub(crate) fn policy(value: Option<&OsStr>) -> io::Result<Option<RetentionPolicy>> {
    match value.map(OsStr::to_str) {
        None | Some(Some("off")) => Ok(None),
        Some(Some("fifo")) => Ok(Some(RetentionPolicy::Fifo)),
        Some(Some("second-chance")) => Ok(Some(RetentionPolicy::SecondChance)),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "FORGE_RETENTION must be off, fifo or second-chance",
        )),
    }
}

impl Backend {
    pub(crate) fn retaining(
        store: Store,
        policy: RetentionPolicy,
        failed: Arc<Notify>,
    ) -> io::Result<Self> {
        Self::retaining_after_audit(store, policy, failed, || {})
    }

    pub(crate) fn retaining_after_audit(
        store: Store,
        policy: RetentionPolicy,
        failed: Arc<Notify>,
        after_audit: impl FnOnce(),
    ) -> io::Result<Self> {
        Ok(Self::Retaining(
            store.into_retaining_after_audit(actions::stored_dependencies, policy, after_audit)?,
            failed,
        ))
    }

    pub(crate) fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        match self {
            Self::Standard(db) => db.get(key, size),
            Self::Retaining(db, _) => db.get(key, size),
        }
    }

    pub(crate) fn get_range(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
    ) -> io::Result<Option<Vec<u8>>> {
        match self {
            Self::Standard(db) => db.get_range(key, size, range),
            Self::Retaining(db, _) => db.get_range(key, size, range),
        }
    }

    pub(crate) fn put_action(&mut self, key: Key, size: u64, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Standard(db) => db.put_action(key, size, data),
            Self::Retaining(db, _) => db.put_action(key, size, data),
        }
    }

    pub(crate) fn put(&mut self, key: Key, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Standard(db) => db.put(key, data),
            Self::Retaining(db, failed) => {
                let result = db.put(key, data);
                if db.requires_reopen() {
                    failed.notify_one();
                }
                match result?.placement {
                    Placement::Full => Err(io::ErrorKind::StorageFull.into()),
                    _ => Ok(()),
                }
            }
        }
    }

    pub(crate) fn put_batch(&mut self, items: &[(Key, &[u8])]) -> io::Result<Vec<io::Result<()>>> {
        match self {
            Self::Standard(db) => db.put_batch(items),
            Self::Retaining(db, failed) => {
                let result = db.put_batch(items);
                if db.requires_reopen() {
                    failed.notify_one();
                }
                result
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retention_is_explicit() {
        assert_eq!(policy(None).unwrap(), None);
        assert_eq!(policy(Some(OsStr::new("off"))).unwrap(), None);
        for invalid in ["", "true", "1", "FIFO", " fifo"] {
            assert!(policy(Some(OsStr::new(invalid))).is_err());
        }
        assert_eq!(
            policy(Some(OsStr::new("fifo"))).unwrap(),
            Some(RetentionPolicy::Fifo)
        );
        assert_eq!(
            policy(Some(OsStr::new("second-chance"))).unwrap(),
            Some(RetentionPolicy::SecondChance)
        );
    }
    #[tokio::test]
    async fn failed_replacement_wakes_owner_supervision() {
        use sha2::{Digest, Sha256};
        use std::os::unix::fs::FileExt;
        for batch in [false, true] {
            let dir = crate::cas_dir::Dir::new();
            let mut db = Store::open(&dir.0, 4096, 1, 1).unwrap();
            let old = [1; 4096];
            db.put(Sha256::digest(old).into(), &old).unwrap();
            let failed = Arc::new(Notify::new());
            let mut owner = Backend::retaining(db, RetentionPolicy::Fifo, failed.clone()).unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(dir.0.join("payload.v1.seg"))
                .unwrap()
                .write_all_at(&[0], 0)
                .unwrap();
            let data = [2; 4096];
            let key = Sha256::digest(data).into();
            if batch {
                assert!(owner.put_batch(&[(key, &data)]).is_err());
            } else {
                assert!(owner.put(key, &data).is_err());
            }
            tokio::time::timeout(std::time::Duration::from_secs(1), failed.notified())
                .await
                .unwrap();
            assert!(owner.put(key, &data).is_err());
        }
    }
}
