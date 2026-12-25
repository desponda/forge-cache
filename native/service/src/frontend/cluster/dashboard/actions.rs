//! Keyset pagination over the local authority's action index.

use crate::{Backend, frontend::cluster::Cluster};
use hyper::StatusCode;
use std::sync::{Arc, RwLock};
use tokio::sync::Semaphore;

type ActionKey = ([u8; 32], u64);
const MAX_ROWS: usize = 32;

#[derive(Debug)]
pub(super) struct ActionPage {
    /// Action digests and their declared input sizes, in index order.
    pub rows: Vec<ActionKey>,
    pub more: bool,
}

pub(super) async fn page(
    route: &Cluster,
    slot: Arc<Semaphore>,
    after: Option<ActionKey>,
    limit: usize,
) -> Result<ActionPage, StatusCode> {
    let authority = route
        .local_actions()
        .map_err(|_| StatusCode::NOT_IMPLEMENTED)?;
    read_page(Arc::clone(&authority.store), slot, after, limit).await
}

async fn read_page(
    store: Arc<RwLock<Backend>>,
    slot: Arc<Semaphore>,
    after: Option<ActionKey>,
    limit: usize,
) -> Result<ActionPage, StatusCode> {
    if !(1..=MAX_ROWS).contains(&limit) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let permit = slot
        .try_acquire_owned()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    tokio::task::spawn_blocking(move || {
        // Keep the independent slot charged even if the HTTP request drops.
        let _permit = permit;
        let store = store
            .try_read()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let page = store
            .action_page_after(after)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let more = page.more || page.entries.len() > limit;
        let rows = page
            .entries
            .into_iter()
            .take(limit)
            .map(|entry| (entry.digest, entry.size))
            .collect();
        Ok(ActionPage { rows, more })
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Store, cas_dir::Dir};
    use std::time::Duration;
    use tokio::{sync::oneshot, time::timeout};

    #[tokio::test]
    async fn action_pages_preserve_the_size_in_the_exclusive_cursor() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 1 << 20, 64, 128).unwrap();
        let digest = [7; 32];
        for size in 1..=33 {
            store
                .put_action(digest, size, b"unverified fixture metadata")
                .unwrap();
        }
        let store = Arc::new(RwLock::new(store.into()));
        let slot = Arc::new(Semaphore::new(1));
        let page = read_page(store.clone(), slot.clone(), None, MAX_ROWS)
            .await
            .unwrap();
        assert_eq!(
            page.rows,
            (1..=32).map(|size| (digest, size)).collect::<Vec<_>>()
        );
        assert!(page.more);
        let page = read_page(store.clone(), slot.clone(), Some((digest, 31)), 1)
            .await
            .unwrap();
        assert_eq!(page.rows, [(digest, 32)]);
        assert!(page.more);
        let page = read_page(store.clone(), slot.clone(), Some((digest, 32)), 1)
            .await
            .unwrap();
        assert_eq!(page.rows, [(digest, 33)]);
        assert!(!page.more);
        let page = read_page(store, slot, Some((digest, 33)), 1).await.unwrap();
        assert!(page.rows.is_empty());
        assert!(!page.more);
    }

    #[tokio::test]
    async fn action_page_refuses_when_its_slot_or_store_is_busy() {
        let dir = Dir::new();
        let store = Store::open(&dir.0, 1 << 20, 8, 16).unwrap();
        let store = Arc::new(RwLock::new(store.into()));
        let slot = Arc::new(Semaphore::new(1));
        let held = slot.clone().try_acquire_owned().unwrap();
        assert_eq!(
            read_page(store.clone(), slot.clone(), None, 1)
                .await
                .unwrap_err(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(held);
        assert_eq!(
            read_page(store.clone(), slot.clone(), None, 0)
                .await
                .unwrap_err(),
            StatusCode::BAD_REQUEST
        );

        let writer_store = store.clone();
        let (locked, ready) = oneshot::channel();
        let (release, finish) = std::sync::mpsc::channel();
        let writer = tokio::task::spawn_blocking(move || {
            let _write = writer_store.write().unwrap();
            locked.send(()).unwrap();
            let _ = finish.recv_timeout(Duration::from_secs(5));
        });
        timeout(Duration::from_secs(2), ready)
            .await
            .unwrap()
            .unwrap();
        let result = timeout(
            Duration::from_secs(2),
            read_page(store, slot.clone(), None, 1),
        )
        .await;
        release.send(()).unwrap();
        writer.await.unwrap();
        assert_eq!(
            result.unwrap().unwrap_err(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(slot.available_permits(), 1);
    }
}
