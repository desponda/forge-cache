use crate::api::{
    Digest, FindMissingBlobsRequest,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddr, time::Duration};

pub(crate) async fn check(addr: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut client = ContentAddressableStorageClient::connect(format!("http://{addr}"))
            .await?
            .max_decoding_message_size(4096);
        // A nonempty digest exercises storage admission and a real index lookup.
        // Presence and absence are both healthy.
        let data = b"forge-readiness-v1";
        let digest = Digest {
            hash: format!("{:x}", Sha256::digest(data)),
            size_bytes: data.len() as i64,
        };
        let missing = client
            .find_missing_blobs(FindMissingBlobsRequest {
                blob_digests: vec![digest.clone()],
                ..Default::default()
            })
            .await?
            .into_inner()
            .missing_blob_digests;
        if !missing.is_empty() && missing != [digest] {
            return Err("unexpected readiness response".into());
        }
        Ok(())
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::time::{Instant, timeout};

    #[tokio::test]
    async fn readiness_requires_storage_admission_and_recovers() {
        use crate::{
            Cache, Store, api::content_addressable_storage_server::ContentAddressableStorageServer,
            cas_dir, incoming,
        };
        let dir = cas_dir::Dir::new();
        let owner = Cache::new(Store::open(&dir.0, 1024, 8, 8).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ContentAddressableStorageServer::new(owner.clone()))
                .serve_with_incoming(incoming::bounded(listener)),
        );
        check(addr).await.unwrap();
        let permits = owner.slots.try_acquire_many(8).unwrap();
        let error = check(addr).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<tonic::Status>().unwrap().code(),
            tonic::Code::ResourceExhausted
        );
        drop(permits);
        let data = b"forge-readiness-v1";
        owner
            .store
            .write()
            .unwrap()
            .put(Sha256::digest(data).into(), data)
            .unwrap();
        check(addr).await.unwrap();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn http_listener_is_not_a_ready_owner() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let reply = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        };
        timeout(Duration::from_secs(4), async {
            let (result, ()) = tokio::join!(check(addr), reply);
            assert!(result.is_err());
        })
        .await
        .expect("probe hung on an HTTP listener");
    }

    #[tokio::test]
    async fn stalled_owner_cannot_hold_the_probe_open() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let start = Instant::now();
        // join! holds the accepted socket open without replying until check returns.
        let (result, accepted) = timeout(Duration::from_secs(3), async {
            tokio::join!(check(addr), listener.accept())
        })
        .await
        .expect("probe exceeded its two-second deadline plus scheduling slack");
        let (_socket, _) = accepted.unwrap();
        assert!(result.is_err());
        assert!(start.elapsed() >= Duration::from_millis(1900));
    }
}
