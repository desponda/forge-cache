use super::*;
use crate::cas_dir;
use forge_service::store::Store;
use sha2::{Digest, Sha256};
use tokio_stream::StreamExt;

fn request(data: &[u8]) -> Request<ReadRequest> {
    Request::new(ReadRequest {
        resource_name: format!("blobs/{:x}/{}", Sha256::digest(data), data.len()),
        ..Default::default()
    })
}

async fn verify_rest(mut stream: BoxStream<ReadResponse>, mut expected: &[u8]) {
    while let Some(frame) = stream.next().await {
        let bytes = frame.unwrap().data;
        assert!(!bytes.is_empty());
        expected = expected.strip_prefix(bytes.as_ref()).expect("wrong frame");
    }
    assert!(expected.is_empty());
}

#[tokio::test]
async fn paused_stream_survives_tail_reuse_and_cancel_releases_permit() {
    check_paused(false, false).await;
}

#[tokio::test]
async fn paused_stream_survives_interior_reuse_and_cancel_releases_permit() {
    check_paused(true, false).await;
}

#[tokio::test]
async fn paused_stream_survives_automatic_replacement() {
    for interior in [false, true] {
        check_paused(interior, true).await;
    }
}

async fn check_paused(interior: bool, automatic: bool) {
    let dir = cas_dir::Dir::new();
    let old = [vec![7; 256 << 10], vec![8; 256 << 10]].concat();
    let new = [vec![9; 256 << 10], vec![10; 256 << 10]].concat();
    let size = old.len() as u64;
    let old_key = Sha256::digest(&old).into();
    let new_key = Sha256::digest(&new).into();
    let guard = [11; 4096];
    let guard_key = Sha256::digest(guard).into();
    let extra = u64::from(interior);
    let capacity = size + extra * guard.len() as u64;
    let open = || Store::open(&dir.0, capacity, 1 + extra, 2 + extra).unwrap();
    let mut store = open();
    store.put(old_key, &old).unwrap();
    if interior {
        store.put(guard_key, &guard).unwrap();
    }
    let cache = if automatic {
        Cache::new(
            crate::Backend::retaining(
                store,
                forge_service::store::RetentionPolicy::Fifo,
                Arc::default(),
            )
            .unwrap(),
        )
    } else {
        store
            .enable_ownership_with_actions(crate::actions::stored_dependencies)
            .unwrap();
        Cache::new(store)
    };
    let mut paused = cache.read(request(&old)).await.unwrap().into_inner();
    let first = paused.next().await.unwrap().unwrap().data;
    assert_eq!(first.as_ref(), &old[..65536]);
    assert_eq!(cache.transfers.available_permits(), 3);
    assert_eq!(cache.slots.available_permits(), 8);

    // Reuse the entire extent while the response still owns its unread bytes.
    {
        let mut backend = cache.store.try_write().unwrap();
        if automatic {
            backend.put(new_key, &new).unwrap();
        } else {
            let crate::Backend::Standard(store) = &mut *backend else {
                unreachable!()
            };
            if interior {
                assert_eq!(store.evict_for_gap(old_key, size).unwrap(), Some(size));
                store.put_reusing_gap(new_key, &new).unwrap();
            } else {
                assert_eq!(store.evict_tail(old_key, size).unwrap(), Some(size));
                store.put(new_key, &new).unwrap();
            }
        }
    }
    assert!(
        cache
            .read(request(&old))
            .await
            .is_err_and(|e| e.code() == tonic::Code::NotFound)
    );
    let fresh = cache.read(request(&new)).await.unwrap().into_inner();
    verify_rest(fresh, &new).await;
    let mut cancelled = cache.read(request(&new)).await.unwrap().into_inner();
    assert!(cancelled.next().await.unwrap().is_ok());
    assert_eq!(cache.transfers.available_permits(), 2);
    drop(cancelled);
    assert_eq!(cache.transfers.available_permits(), 3);
    verify_rest(paused, &old[first.len()..]).await;
    assert_eq!(cache.transfers.available_permits(), 4);
    assert_eq!(cache.slots.available_permits(), 8);

    drop(cache);
    let reopened = open();
    assert_eq!(reopened.audit(None).unwrap().end, capacity);
    if interior {
        assert_eq!(
            reopened
                .get(guard_key, guard.len() as u64)
                .unwrap()
                .unwrap(),
            guard
        );
    }
    assert!(reopened.get(old_key, size).unwrap().is_none());
    assert_eq!(reopened.get(new_key, size).unwrap().unwrap(), new);
}
