use super::*;

const KEY: Key = ([1; 32], 42);

#[test]
fn only_equal_digests_join_before_dispatch() {
    let pending = Pending::default();
    let first = pending.join(KEY);
    let peer = pending.join(KEY);
    let different_hash = pending.join(([2; 32], KEY.1));
    let different_size = pending.join((KEY.0, KEY.1 + 1));
    assert!(Arc::ptr_eq(&first, &peer));
    assert!(!Arc::ptr_eq(&first, &different_hash));
    assert!(!Arc::ptr_eq(&first, &different_size));

    pending.seal(&first);
    let late = pending.join(KEY);
    assert!(!Arc::ptr_eq(&late, &first));
    // A retry of a cancelled dispatch must not unregister its successor.
    pending.seal(&peer);
    assert!(Arc::ptr_eq(&late, &pending.join(KEY)));
    assert!(Arc::ptr_eq(
        &different_hash,
        &pending.join(([2; 32], KEY.1))
    ));
}

#[test]
fn cancelled_before_dispatch_releases_fill_and_prunes_registration() {
    let pending = Pending::default();
    for size in 1..=32 {
        let fill = pending.join((KEY.0, size));
        assert_eq!(pending.0.lock().unwrap().len(), 1);
        let weak = Arc::downgrade(&fill);
        drop(fill);
        assert!(weak.upgrade().is_none());
    }
    let retry = pending.join(KEY);
    assert!(retry.get().is_none());
    assert_eq!(pending.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn cancelled_leader_allows_waiting_peer_to_retry() {
    let pending = Pending::default();
    let leader = pending.join(KEY);
    let peer = pending.join(KEY);
    let mut attempt = Box::pin(leader.get_or_init(|| async {
        pending.seal(&leader);
        std::future::pending().await
    }));
    let mut retry = Box::pin(peer.get_or_init(|| async {
        pending.seal(&peer);
        Ok(Reply::default())
    }));
    // Poll both once in order, without sleeping or depending on task scheduling.
    tokio::select! {
        biased;
        _ = &mut attempt => panic!("unexpected leader completion"),
        _ = &mut retry => panic!("second initializer ran concurrently"),
        _ = std::future::ready(()) => {}
    }
    let later = pending.join(KEY);
    assert!(!Arc::ptr_eq(&leader, &later));
    drop(attempt);
    tokio::select! {
        biased;
        result = &mut retry => assert!(result.is_ok()),
        _ = std::future::ready(()) => panic!("cancelled leader still owns initialization"),
    }
    assert!(Arc::ptr_eq(&later, &pending.join(KEY)));
}

#[test]
fn only_uncompressed_default_instance_singletons_within_budget_are_eligible() {
    let mut r = Request {
        digests: vec![crate::api::Digest {
            hash: "01".repeat(32),
            size_bytes: KEY.1 as i64,
        }],
        ..Default::default()
    };
    assert_eq!(eligible(&r), Some(KEY));
    r.digest_function = 1;
    assert_eq!(eligible(&r), Some(KEY));
    r.digest_function = 2;
    assert_eq!(eligible(&r), None);
    r.digest_function = 0;
    r.instance_name = "other".into();
    assert_eq!(eligible(&r), None);
    r.instance_name.clear();
    r.acceptable_compressors.push(1);
    assert_eq!(eligible(&r), None);
    r.acceptable_compressors.clear();
    r.digests.push(r.digests[0].clone());
    assert_eq!(eligible(&r), None);
    r.digests.pop();
    r.digests[0].size_bytes = crate::BATCH as i64;
    assert_eq!(eligible(&r), Some((KEY.0, crate::BATCH)));
    r.digests[0].size_bytes += 1;
    assert_eq!(eligible(&r), None);
    r.digests[0].size_bytes = -1;
    assert_eq!(eligible(&r), None);
    r.digests[0].size_bytes = 0;
    r.digests[0].hash.pop();
    assert_eq!(eligible(&r), None);
    r.digests.clear();
    assert_eq!(eligible(&r), None);
}

#[tokio::test]
async fn overlapping_handlers_dispatch_once_even_if_the_leader_drops() {
    use crate::{
        Cache, Store, api::content_addressable_storage_server::ContentAddressableStorage, cas_dir,
        metrics::BatchReads,
    };
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tonic::transport::Channel;

    let dir = cas_dir::Dir::new();
    let data = b"shared";
    let hash = Sha256::digest(data);
    let mut store = Store::open(&dir.0, 1024, 8, 8).unwrap();
    store.put(hash.into(), data).unwrap();
    let metrics = Arc::new(BatchReads::default());
    let mut owner = Cache::new(store);
    owner.metrics = Some(metrics.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        crate::serve(
            crate::shutdown::Shutdown::install().unwrap(),
            listener,
            owner,
            Default::default(),
            None,
        )
        .await
        .unwrap()
    });
    let endpoint = Channel::from_shared(format!("http://{addr}")).unwrap();
    let channel = crate::frontend::owner::Owner::new(endpoint, addr.port());
    let frontend = Frontend::new(channel, true);
    let call = || {
        frontend.batch_read_blobs(tonic::Request::new(Request {
            digests: vec![crate::api::Digest {
                hash: format!("{hash:x}"),
                size_bytes: data.len() as i64,
            }],
            ..Default::default()
        }))
    };
    let check = |response: Response<Reply>| {
        let items = &response.get_ref().responses;
        assert_eq!(items.len(), 1);
        assert!(items[0].status.is_none());
        assert_eq!(&items[0].data[..], data);
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        for (cancel, total) in [(false, 1), (true, 2)] {
            let mut leader = call();
            let mut peer = call();
            // Park the leader at its pre-dispatch yield and the peer on the cell.
            tokio::select! {
                biased;
                _ = &mut leader => panic!("leader completed before dispatch"),
                _ = &mut peer => panic!("peer completed before dispatch"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(
                frontend.pending.as_ref().unwrap().0.lock().unwrap()[0]
                    .1
                    .strong_count(),
                2
            );
            if cancel {
                drop(leader);
                check(peer.await.unwrap());
            } else {
                let (a, b) = tokio::try_join!(leader, peer).unwrap();
                check(a);
                check(b);
            }
            assert_eq!(frontend.unary.available_permits(), 4);
            assert!(
                frontend
                    .pending
                    .as_ref()
                    .unwrap()
                    .0
                    .lock()
                    .unwrap()
                    .is_empty()
            );
            let calls =
                format!("forge_cache_batch_read_blobs_calls_total{{outcome=\"ok\"}} {total}");
            assert!(metrics.render((0, 0)).lines().any(|line| line == calls));
        }
    })
    .await
    .expect("joined handler stalled");
    server.abort();
    let _ = server.await;
}
