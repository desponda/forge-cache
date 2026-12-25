use super::*;

#[test]
fn target_must_replay_the_append_even_when_weights_match() {
    let source = Placement::initial(1).unwrap();
    assert!(validate_placement(&source, &source).is_err());
    assert!(validate_placement(&source, &source.append(1).unwrap()).is_ok());
    assert!(validate_placement(&source, &Placement::initial(2).unwrap()).is_err());
    let two_appends = source.append(1).unwrap().append(1).unwrap();
    assert!(validate_placement(&source, &two_appends).is_err());
}

#[test]
fn an_inventory_row_moves_only_from_its_current_group() {
    let source = Placement::initial(1).unwrap().append(1).unwrap();
    let target = source.append(2).unwrap();
    validate_placement(&source, &target).unwrap();
    let mut moved = [0; 2];
    for (bucket, (&before, &after)) in source.buckets().iter().zip(target.buckets()).enumerate() {
        let mut key = [0; 32];
        key[..2].copy_from_slice(&(bucket as u16).to_le_bytes());
        let current = usize::from(before);
        let stale = 1 - current;
        let selected = moves(&source, &target, current, &key);
        assert_eq!(selected, before != after);
        assert!(!moves(&source, &target, stale, &key));
        moved[current] += usize::from(selected);
    }
    assert_eq!(moved, [16_384, 16_384]);
}

#[tokio::test]
async fn transfer_reserve_leaves_a_slot_and_releases_its_own() {
    let slots = Arc::new(Semaphore::new(2));
    let migration = reserve(&slots).await.unwrap();
    let foreground = slots.clone().try_acquire_owned().unwrap();
    assert!(slots.clone().try_acquire_owned().is_err());
    drop(migration);
    assert_eq!(slots.available_permits(), 1);
    drop(foreground);
    assert_eq!(slots.available_permits(), 2);
}

#[tokio::test]
async fn cancelling_a_saturated_wait_does_not_claim_the_spare_slot() {
    let slots = Arc::new(Semaphore::new(1));
    {
        let mut waiting = std::pin::pin!(reserve(&slots));
        std::future::poll_fn(|cx| {
            use std::future::Future;
            assert!(waiting.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    // Cancelling a pending background wait cannot leave an acquisition queued.
    let foreground = slots.clone().try_acquire_owned().unwrap();
    assert_eq!(slots.available_permits(), 0);
    drop(foreground);
    assert_eq!(slots.available_permits(), 1);
}
