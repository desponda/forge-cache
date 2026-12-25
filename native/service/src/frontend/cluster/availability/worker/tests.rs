use super::{repair, retry_assist_permit};
use std::{future::ready, sync::Arc, time::Duration};
use tokio::{sync::Semaphore, time::timeout};

#[tokio::test]
async fn assistance_retries_after_pressure_and_leaves_queued_upload_first() {
    let slots = Arc::new(Semaphore::new(4));
    let primary = slots.clone().try_acquire_owned().unwrap();
    let mut uploads = (0..3)
        .map(|_| slots.clone().try_acquire_owned().unwrap())
        .collect::<Vec<_>>();
    let queued_upload = slots.clone().acquire_owned();
    tokio::pin!(queued_upload);
    tokio::select! {
        biased;
        _ = &mut queued_upload => panic!("foreground admission exceeded four slots"),
        () = ready(()) => {}
    }

    assert!(repair::background_permit(&slots).is_none());
    let helper = retry_assist_permit(&slots);
    tokio::pin!(helper);
    tokio::select! {
        biased;
        _ = &mut helper => panic!("assistant admitted under full pressure"),
        () = ready(()) => {}
    }

    drop(uploads.pop().unwrap());
    let queued_upload = timeout(Duration::from_secs(1), queued_upload)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(slots.available_permits(), 0);

    drop(uploads.pop().unwrap());
    assert_eq!(slots.available_permits(), 1);
    tokio::select! {
        biased;
        _ = &mut helper => panic!("assistant consumed the last available slot"),
        () = ready(()) => {}
    }
    drop(uploads.pop().unwrap());
    let helper = timeout(Duration::from_secs(1), helper)
        .await
        .expect("assistant did not retry while the primary was held");
    assert_eq!(slots.available_permits(), 1);
    drop((queued_upload, primary, helper));
    assert_eq!(slots.available_permits(), 4);
}
