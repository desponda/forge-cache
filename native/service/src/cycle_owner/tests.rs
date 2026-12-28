//! Hold an unpolled owner response so transport buffering cannot mask a lease bug.
use super::*;
use sha2::Digest as _;
use tokio_stream::StreamExt;

#[tokio::test]
async fn cycle_owner_unpolled_response_pins_the_full_manifest_until_drop() {
    let dir = crate::cas_dir::Dir::new();
    let pinned = File::open(&dir.0).unwrap();
    let mut db = LargeCycle::create(&dir.0, 2 << 20, 1, 2048).unwrap();
    let payload = vec![3; OBJECT_LIMIT + 1];
    let key: [u8; 32] = Sha256::digest(&payload).into();
    let size = payload.len() as u64;
    LargeCycle::prepare_large(key, size, io::Cursor::new(payload)).unwrap()(&mut db).unwrap();
    let owner = CycleOwner {
        state: Arc::new(State {
            store: RwLock::new(db),
            _directory: pinned,
            workers: Arc::new(Semaphore::new(8)),
            transfers: Arc::new(Semaphore::new(4)),
            waiters: Semaphore::new(16),
            capacity: Arc::new(Semaphore::new(1)),
            staging: bytestream::Budget::open_with_floor(&dir.0, 0).unwrap(),
        }),
    };
    let request = ReadRequest {
        resource_name: format!("blobs/{:x}/{size}", Output::<Sha256>::from(key)),
        read_offset: size as i64 - 3,
        read_limit: 1,
    };
    let mut response = owner
        .read(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(owner.state.transfers.available_permits(), 3);

    let fresh = [19; 4096];
    let new_key = Sha256::digest(fresh).into();
    // The first attempt may clear second chance. The second still must fail
    // because a range response holds a pin for the entire object.
    for _ in 0..2 {
        let mut store = owner.state.store.write().unwrap();
        assert_eq!(
            store.put(new_key, &fresh).unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        assert!(store.contains(key, size).unwrap());
    }
    assert_eq!(response.next().await.unwrap().unwrap().data.as_ref(), [3]);
    drop(response);
    assert_eq!(owner.state.transfers.available_permits(), 4);
    let mut store = owner.state.store.write().unwrap();
    store.put(new_key, &fresh).unwrap();
    assert!(!store.contains(key, size).unwrap());
    assert_eq!(
        store.get(new_key, fresh.len() as u64).unwrap().unwrap(),
        fresh
    );
}
