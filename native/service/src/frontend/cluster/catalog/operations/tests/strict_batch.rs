//! Lose a real owner's success after storage but before the router sees it.
//! The pinned KV fixture records attempted mutations as well as committed rows.
use super::*;
use crate::{
    Cache, ContentAddressableStorage, ContentAddressableStorageServer, Store, api,
    frontend::cluster::catalog::base_router,
    incoming::{REPLICA, member_header},
};
use api::{
    BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, batch_update_blobs_request::Request as Item,
    batch_update_blobs_response::Response as Ack,
};
use std::{net::Shutdown, time::Duration};
use tokio::{net::TcpStream, sync::mpsc, time::timeout};
use tokio_stream::StreamExt;

struct Owner {
    cache: Cache,
    member: usize,
    pin: Key,
    cut: Mutex<Option<std::net::TcpStream>>,
    completed: mpsc::Sender<(usize, bool, Vec<Ack>)>,
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let expected = member_header(&self.pin);
        let mut pins = request.metadata().get_all(REPLICA).iter();
        assert_eq!(pins.next().unwrap().as_encoded_bytes(), expected.as_bytes());
        assert!(pins.next().is_none());
        let peer = request.remote_addr();
        let reply = self.cache.batch_update_blobs(request).await?;
        // Cut the exact transport before tonic can encode even response headers.
        // The retry uses a fresh connection and returns the unmodified reply.
        let cut = self.cut.lock().unwrap().take();
        if let Some(socket) = &cut {
            assert_eq!(peer, Some(socket.peer_addr().unwrap()));
            socket.shutdown(Shutdown::Both).unwrap();
        }
        self.completed
            .try_send((
                self.member,
                cut.is_some(),
                reply.get_ref().responses.clone(),
            ))
            .unwrap();
        Ok(reply)
    }
}

#[tokio::test]
async fn lost_third_batch_reply_keeps_both_receipts_private_until_retry() {
    timeout(Duration::from_secs(10), exercise()).await.unwrap();
}

async fn exercise() {
    let root = crate::cas_dir::Dir::new();
    let mut owners = JoinSet::new();
    let mut ports = [0; 3];
    let mut stores = Vec::new();
    let mut pins = Vec::new();
    let (completed, mut events) = mpsc::channel(6);
    for (member, port) in ports.iter_mut().enumerate() {
        let dir = root.0.join(member.to_string());
        std::fs::create_dir(&dir).unwrap();
        let mut store = Store::open(&dir, 1 << 20, 16, 64).unwrap();
        let pin = store.ensure_member_id().unwrap();
        pins.push(pin);
        let cache = Cache::new(store);
        stores.push(cache.clone());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let completed = completed.clone();
        owners.spawn(async move {
            let socket = listener.accept().await.unwrap().0.into_std().unwrap();
            let cut = (member == 2).then(|| socket.try_clone().unwrap());
            let first = TcpStream::from_std(socket).unwrap();
            let incoming = tokio_stream::once(Ok(first)).chain(TcpListenerStream::new(listener));
            let owner = Owner {
                cache,
                member,
                pin,
                cut: Mutex::new(cut),
                completed,
            };
            Server::builder()
                .add_service(ContentAddressableStorageServer::new(owner))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
    }
    drop(completed);
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_roster([0; 3], false, false, vec![ports], pins).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    // Two fresh digests force ordinary dispatch, never singleton grouping.
    let mut batch = BatchUpdateBlobsRequest {
        digest_function: 1,
        ..Default::default()
    };
    let mut expected = Vec::new();
    let mut keys = Vec::new();
    for tag in [41u8, 42] {
        let data = vec![tag; 128];
        let hash = Sha256::digest(&data);
        let digest = Some(api::Digest {
            hash: format!("{hash:x}"),
            size_bytes: data.len() as i64,
        });
        keys.push((hash.into(), data.len() as u64));
        expected.push(Ack {
            digest: digest.clone(),
            status: None,
        });
        batch.requests.push(Item {
            data,
            digest,
            compressor: 0,
        });
    }
    let write = || router.batch_update_blobs(Request::new(batch.clone()));
    let failed = write().await.unwrap_err();
    assert_eq!(failed.code(), Code::Unavailable);
    for (member, store) in stores.iter().enumerate() {
        let (slot, cut, replies) = events.try_recv().unwrap();
        assert_eq!((slot, cut), (member, member == 2));
        assert_eq!(replies, expected);
        let db = store.store.read().unwrap();
        for (&(key, size), item) in keys.iter().zip(&batch.requests) {
            assert_eq!(db.get(key, size).unwrap().unwrap(), item.data);
        }
    }
    {
        let state = ledger.lock().unwrap();
        state.assert_read_only();
        state.assert_accounting([0; 3]);
        assert_eq!(state.rows.len(), 2); // Only configuration and usage.
    }
    assert_eq!(
        catalog.missing(&keys).await.unwrap().missing,
        keys.iter().copied().collect()
    );

    let retried = write().await.unwrap().into_inner();
    assert_eq!(retried.responses, expected);
    for member in 0..3 {
        let (slot, cut, replies) = events.try_recv().unwrap();
        assert_eq!((slot, cut), (member, false));
        assert_eq!(replies, expected);
    }
    assert!(events.try_recv().is_err());
    assert!(catalog.missing(&keys).await.unwrap().missing.is_empty());
    let state = ledger.lock().unwrap();
    state.assert_accounting([2, 0, 0]);
    assert_eq!(state.calls.committed, 1);
    for key in keys {
        assert!(state.rows.contains_key(&object(key)));
    }
}
