use super::*;
use crate::cas_dir::Dir;
use forge_service::store::Store;

fn dashboard(dir: &Dir) -> (Dashboard, watch::Receiver<Option<Instant>>) {
    let mut store = Store::open(&dir.0, 256, 128, 128).unwrap();
    for byte in 0..70 {
        use sha2::Digest;
        let data = [byte];
        store.put(sha2::Sha256::digest(data).into(), &data).unwrap();
    }
    store.enable_occupancy().unwrap();
    let (deadline, deadlines) = watch::channel(None);
    (
        Dashboard {
            host: "127.0.0.1".into(),
            owner_slot: Arc::new(Semaphore::new(1)),
            sample_slot: Arc::new(Semaphore::new(1)),
            page_slot: Arc::new(Semaphore::new(1)),
            metrics: Arc::default(),
            uploads: Arc::default(),
            retention: None,
            flights: Arc::default(),
            nonce: 1,
            sequence: AtomicU64::new(0),
            store: Arc::new(RwLock::new(store.into())),
            active: Arc::default(),
            deadline,
        },
        deadlines,
    )
}

fn json_page(dashboard: &Dashboard, cursor: Option<String>) -> Value {
    serde_json::from_str(&dashboard.page(cursor).unwrap()).unwrap()
}

fn cursor(page: &Value) -> String {
    page["nextCursor"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn idle_expiry_drops_the_parked_snapshot_without_a_request() {
    let dir = Dir::new();
    let (dashboard, deadlines) = dashboard(&dir);
    let reaper = tokio::spawn(reap_idle(dashboard.active.clone(), deadlines));
    let first = json_page(&dashboard, None);
    let expires = {
        let mut active = dashboard.active.lock().unwrap();
        let session = active.as_mut().unwrap();
        session.expires = Instant::now() + Duration::from_millis(25);
        session.expires
    };
    dashboard.deadline.send_replace(Some(expires));

    tokio::time::timeout(Duration::from_secs(2), async {
        while dashboard.active.lock().unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("idle snapshot remained parked");
    assert!(Instant::now() >= expires);
    assert_eq!(dashboard.page(Some(cursor(&first))), Err(Code::GONE));
    drop(dashboard);
    reaper.await.unwrap();
}

#[test]
fn continuation_keeps_the_revision_and_deadline_across_a_write() {
    let dir = Dir::new();
    let (dashboard, _deadlines) = dashboard(&dir);
    let first = json_page(&dashboard, None);
    let expires = dashboard.active.lock().unwrap().as_ref().unwrap().expires;
    {
        use sha2::Digest;
        let mut store = dashboard.store.write().unwrap();
        store.put(sha2::Sha256::digest([70]).into(), &[70]).unwrap();
    }
    let second = json_page(&dashboard, Some(cursor(&first)));
    assert_eq!(first["snapshot"], second["snapshot"]);
    assert_eq!(first["capacity"], second["capacity"]);
    assert_eq!(
        dashboard.active.lock().unwrap().as_ref().unwrap().expires,
        expires
    );
    assert_eq!(dashboard.page(Some(cursor(&first))), Err(Code::GONE));

    let replaced = json_page(&dashboard, None);
    assert_ne!(replaced["snapshot"], first["snapshot"]);
    assert_eq!(replaced["totals"]["objects"], 71);
    assert_eq!(dashboard.page(Some(cursor(&second))), Err(Code::GONE));
    let third = json_page(&dashboard, Some(cursor(&replaced)));
    let last = json_page(&dashboard, Some(cursor(&third)));
    assert!(last["nextCursor"].is_null());
    assert!(dashboard.active.lock().unwrap().is_none());
}

#[test]
fn a_page_finishing_after_expiry_cannot_repark_its_pin() {
    let dir = Dir::new();
    let (dashboard, _deadlines) = dashboard(&dir);
    let first = json_page(&dashboard, None);
    let mut in_flight = dashboard.take_cursor(&cursor(&first)).unwrap();
    assert!(dashboard.active.lock().unwrap().is_none());
    in_flight.expires = Instant::now();
    assert_eq!(dashboard.finish_page(in_flight, true), Err(Code::GONE));
    assert!(dashboard.active.lock().unwrap().is_none());
}

#[tokio::test]
async fn disconnect_does_not_free_the_page_worker_slot_early() {
    let dir = Dir::new();
    let (dashboard, _deadlines) = dashboard(&dir);
    let permit = dashboard.page_permit().unwrap();
    let (start, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let worker = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        start.send(()).unwrap();
        wait.recv().unwrap();
    });
    started.await.unwrap();
    worker.abort();
    assert_eq!(
        dashboard.page_permit().unwrap_err(),
        Code::SERVICE_UNAVAILABLE
    );
    release.send(()).unwrap();
    worker.await.unwrap();
    assert!(dashboard.page_permit().is_ok());
}
