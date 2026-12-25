//! Opt-in inventory pages for a trusted maintenance client. The replica
//! admission layer checks the expected identity before dispatch.
use crate::{
    Cache, incoming, storage_error,
    wire::forge::migration::v1::{Entry, ListRequest, ListResponse, migration_server::Migration},
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status, metadata::MetadataMap};

// Existing wire response for a read that lost the race with a writer.
// The live walker may repeat only this non-mutating operation.
pub(crate) const STORE_BUSY: &str = "store busy";
pub(crate) const LARGE_INVENTORY: &str = "x-forge-large-inventory-v1";
pub(crate) const LARGE_INVENTORY_VERSION: &str = "1";

#[derive(Clone, Copy)]
pub(crate) enum Profile {
    Standard,
    Large,
}

impl Profile {
    pub(crate) fn accepts(self, metadata: &MetadataMap) -> bool {
        let values = metadata.get_all(LARGE_INVENTORY);
        let mut values = values.iter();
        let value = values.next();
        match self {
            Self::Standard => value.is_none(),
            Self::Large => {
                value.is_some_and(|value| value == LARGE_INVENTORY_VERSION)
                    && values.next().is_none()
            }
        }
    }

    pub(crate) fn object_limit(self) -> u64 {
        use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
        match self {
            Self::Standard => OBJECT_LIMIT as u64,
            Self::Large => LARGE_OBJECT_LIMIT as u64,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Catalog {
    cache: Cache,
    budget: Arc<Semaphore>,
    profile: Profile,
}

impl Catalog {
    pub(crate) fn new(cache: Cache, profile: Profile) -> Self {
        Self {
            cache,
            budget: Arc::new(Semaphore::new(1)),
            profile,
        }
    }
}

#[tonic::async_trait]
impl Migration for Catalog {
    async fn list_cas(
        &self,
        request: Request<ListRequest>,
    ) -> Result<Response<ListResponse>, Status> {
        if !request.metadata().contains_key(incoming::REPLICA) {
            return Err(Status::failed_precondition(
                "expected a pinned migration request",
            ));
        }
        if !self.profile.accepts(request.metadata()) {
            return Err(Status::failed_precondition("inventory profile mismatch"));
        }
        let cursor = request.into_inner().after;
        let after = if cursor.is_empty() {
            None
        } else {
            Some(
                cursor
                    .try_into()
                    .map_err(|_| Status::invalid_argument("expected SHA-256 cursor"))?,
            )
        };
        let slot = self
            .budget
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("inventory busy"))?;
        let mut response = self
            .cache
            .run(move |db| {
                let _slot = slot;
                let page = db
                    .try_read()
                    .map_err(|error| match error {
                        std::sync::TryLockError::WouldBlock => Status::unavailable(STORE_BUSY),
                        std::sync::TryLockError::Poisoned(_) => {
                            Status::internal("store unavailable")
                        }
                    })?
                    .cas_page_after(after)
                    .map_err(storage_error)?;
                Ok(ListResponse {
                    entries: page
                        .entries
                        .into_iter()
                        .map(|entry| Entry {
                            digest: entry.digest.to_vec(),
                            size: entry.size,
                        })
                        .collect(),
                    more: page.more,
                })
            })
            .await?;
        if matches!(self.profile, Profile::Large) {
            response.metadata_mut().insert(
                LARGE_INVENTORY,
                tonic::metadata::MetadataValue::from_static(LARGE_INVENTORY_VERSION),
            );
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge::migration::v1::migration_server::MigrationServer;
    use crate::{Store, actions, cas_dir::Dir};
    use http_body_util::{BodyExt, Full};
    use hyper::header::HeaderValue;
    use prost::{Message, bytes::Bytes};
    use sha2::{Digest, Sha256};
    use std::time::Duration;
    use tokio::{sync::oneshot, time::timeout};
    use tonic::{Code, body::Body, service::Routes};
    use tower::{Layer, ServiceExt};

    const PAGE_SIZE: usize = 128;
    const WAIT: Duration = Duration::from_secs(5);

    #[derive(Clone)]
    struct Item {
        digest: [u8; 32],
        bytes: Vec<u8>,
    }

    fn items() -> Vec<Item> {
        let mut items: Vec<_> = (0..260u16)
            .map(|id| {
                let bytes = id.to_le_bytes().repeat(usize::from(id % 8 + 1));
                Item {
                    digest: Sha256::digest(&bytes).into(),
                    bytes,
                }
            })
            .collect();
        items.sort_unstable_by_key(|item| item.digest);
        assert!(items.windows(2).all(|pair| pair[0].digest < pair[1].digest));
        items
    }

    fn open(dir: &Dir) -> Store {
        Store::open(&dir.0, 16 << 10, 272, 272).unwrap()
    }

    // Drive the generated RPC route through the production identity layer.
    // Construct gRPC frames in memory so the checks need no listener.
    async fn call(
        catalog: &Catalog,
        owner: Option<&HeaderValue>,
        pins: &[HeaderValue],
        after: &[u8],
    ) -> Result<ListResponse, Status> {
        let message = ListRequest {
            after: after.to_vec(),
        }
        .encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
        frame.extend(message);
        let mut request = hyper::Request::post("/forge.migration.v1.Migration/ListCas")
            .header("content-type", "application/grpc")
            .body(Body::new(Full::new(Bytes::from(frame))))
            .unwrap();
        for pin in pins {
            request.headers_mut().append(incoming::REPLICA, pin.clone());
        }
        let routes = Routes::new(
            MigrationServer::new(catalog.clone())
                .max_decoding_message_size(64)
                .max_encoding_message_size(8192),
        )
        .map_request(incoming::preserve_request_errors);
        let response = incoming::AdmissionLayer::new(owner.cloned())
            .layer(routes)
            .oneshot(request)
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        assert_eq!(parts.status, hyper::StatusCode::OK);
        let body = body.collect().await.unwrap();
        let status = parts
            .headers
            .get("grpc-status")
            .or_else(|| {
                body.trailers()
                    .and_then(|trailers| trailers.get("grpc-status"))
            })
            .expect("gRPC status");
        let code = Code::from_bytes(status.as_bytes());
        let response_status = Status::from_header_map(&parts.headers)
            .or_else(|| body.trailers().and_then(Status::from_header_map));
        let bytes = body.to_bytes();
        if code != Code::Ok {
            assert!(bytes.is_empty(), "failed RPC sent response bytes");
            return Err(response_status.expect("non-OK gRPC status"));
        }
        let (header, message) = bytes.split_at(5);
        assert_eq!(header[0], 0, "expected one uncompressed response");
        assert_eq!(
            u32::from_be_bytes(header[1..].try_into().unwrap()) as usize,
            message.len()
        );
        Ok(ListResponse::decode(message).unwrap())
    }

    async fn page(catalog: &Catalog, pin: &HeaderValue, after: &[u8]) -> ListResponse {
        timeout(
            WAIT,
            call(catalog, Some(pin), std::slice::from_ref(pin), after),
        )
        .await
        .expect("catalog page timed out")
        .unwrap()
    }

    fn assert_page<'a>(
        response: ListResponse,
        expected: impl IntoIterator<Item = &'a Item>,
        more: bool,
    ) {
        let expected: Vec<_> = expected
            .into_iter()
            .map(|item| Entry {
                digest: item.digest.to_vec(),
                size: item.bytes.len() as u64,
            })
            .collect();
        assert!(response.entries.len() <= PAGE_SIZE);
        assert_eq!(response.more, more);
        assert_eq!(response.entries, expected);
    }

    #[tokio::test]
    async fn require_pinned_requests_and_bound_work() {
        let dir = Dir::new();
        let cache = Cache::new(Store::open(&dir.0, 4096, 16, 32).unwrap());
        let catalog = Catalog::new(cache, Profile::Standard);
        let request = |n| {
            let mut r = Request::new(ListRequest { after: vec![1; n] });
            r.metadata_mut()
                .insert(incoming::REPLICA, "checked".parse().unwrap());
            r
        };
        let empty = Request::new(ListRequest::default());
        assert_eq!(
            catalog.list_cas(empty).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert_eq!(
            catalog.list_cas(request(1)).await.unwrap_err().code(),
            Code::InvalidArgument
        );
        let slot = catalog.budget.try_acquire().unwrap();
        assert_eq!(
            catalog.list_cas(request(32)).await.unwrap_err().code(),
            Code::ResourceExhausted
        );
        drop(slot);
        let page = catalog.list_cas(request(0)).await.unwrap().into_inner();
        assert!(!page.more && page.entries.is_empty());
        let mut marked = request(0);
        marked.metadata_mut().insert(
            "x-forge-large-inventory-v1",
            tonic::metadata::MetadataValue::from_static("1"),
        );
        assert_eq!(
            catalog.list_cas(marked).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn dedicated_large_catalog_requires_and_returns_its_profile() {
        let dir = Dir::new();
        let store = Store::open_large(&dir.0, 4096, 16, 32, false).unwrap();
        let catalog = Catalog::new(Cache::new(store), Profile::Large);
        let request = |markers: &[&'static str]| {
            let mut request = Request::new(ListRequest::default());
            request
                .metadata_mut()
                .insert(incoming::REPLICA, "checked".parse().unwrap());
            for marker in markers {
                request
                    .metadata_mut()
                    .append("x-forge-large-inventory-v1", marker.parse().unwrap());
            }
            request
        };
        for markers in [&[][..], &["0"][..], &["1", "1"][..]] {
            assert_eq!(
                catalog.list_cas(request(markers)).await.unwrap_err().code(),
                Code::FailedPrecondition
            );
        }
        let response = catalog.list_cas(request(&["1"])).await.unwrap();
        let metadata = response.metadata().get_all("x-forge-large-inventory-v1");
        let mut markers = metadata.iter();
        assert_eq!(markers.next().unwrap(), "1");
        assert!(markers.next().is_none());
        assert!(response.get_ref().entries.is_empty());
    }

    #[tokio::test]
    async fn migration_pages_resume_across_busy_writer_and_restarted_owner() {
        let dir = Dir::new();
        let mut store = open(&dir);
        let identity = store.ensure_member_id().unwrap();
        let pin = incoming::member_header(&identity);
        let items = items();
        let initial: Vec<_> = items[1..129]
            .iter()
            .chain(&items[130..])
            .map(|item| (item.digest, item.bytes.as_slice()))
            .collect();
        assert!(store.put_batch(&initial).unwrap().iter().all(Result::is_ok));

        // Include both a colliding action key with a different size and an
        // action-only key that sorts after every CAS entry.
        let action_only = [255; 32];
        assert!(items.last().unwrap().digest < action_only);
        store.put_action(items[130].digest, 99, &[]).unwrap();
        store.put_action(action_only, 1, &[]).unwrap();

        let catalog = Catalog::new(Cache::new(store), Profile::Standard);
        let first = page(&catalog, &pin, &[]).await;
        let cursor = first.entries.last().unwrap().digest.clone();
        assert_eq!(cursor, items[128].digest);
        assert_page(first, &items[1..129], true);

        let (held, locked) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        let backend = catalog.cache.store.clone();
        let earlier = items[0].clone();
        let later = items[129].clone();
        let writer = tokio::task::spawn_blocking(move || {
            let mut store = backend.write().unwrap();
            held.send(()).unwrap();
            proceed.blocking_recv().unwrap();
            let results = store
                .put_batch(&[
                    (earlier.digest, &earlier.bytes),
                    (later.digest, &later.bytes),
                ])
                .unwrap();
            assert_eq!(results.len(), 2);
            assert!(results.iter().all(Result::is_ok));
        });
        timeout(WAIT, locked).await.unwrap().unwrap();
        let busy = timeout(
            WAIT,
            call(&catalog, Some(&pin), std::slice::from_ref(&pin), &cursor),
        )
        .await;
        release.send(()).unwrap();
        timeout(WAIT, writer).await.unwrap().unwrap();
        let error = busy.expect("catalog waited for the writer").unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "store busy");
        assert_page(page(&catalog, &pin, &cursor).await, &items[129..257], true);
        drop(catalog);

        // Standard owners only evict offline. Delete the boundary and an
        // unseen entry while the owner is stopped, then start a new catalog.
        let mut store = open(&dir);
        for removed in [128, 131] {
            assert!(
                store
                    .evict(items[removed].digest, actions::stored_dependencies)
                    .unwrap()
                    .is_some()
            );
        }
        drop(store);
        let store = open(&dir);
        assert_eq!(store.member_id().unwrap(), Some(identity));
        assert_eq!(store.get_action(action_only, 1).unwrap(), Some(Vec::new()));
        assert_eq!(
            store.get_action(items[130].digest, 99).unwrap(),
            Some(Vec::new())
        );
        let catalog = Catalog::new(Cache::new(store), Profile::Standard);

        let next = page(&catalog, &pin, &cursor).await;
        let next_cursor = next.entries.last().unwrap().digest.clone();
        assert_eq!(next_cursor, items[257].digest);
        assert_page(next, items[129..131].iter().chain(&items[132..258]), true);

        let last = page(&catalog, &pin, &next_cursor).await;
        let end = last.entries.last().unwrap().digest.clone();
        assert_page(last, &items[258..], false);
        assert_page(page(&catalog, &pin, &end).await, [], false);
        assert_page(page(&catalog, &pin, &[]).await, &items[..128], true);
        // Exactly one page remains after this key, so the lookahead must
        // distinguish the 128th returned row from a real continuation.
        assert_page(
            page(&catalog, &pin, &items[130].digest).await,
            &items[132..],
            false,
        );
    }

    #[tokio::test]
    async fn migration_route_requires_exactly_one_matching_identity_pin() {
        let dir = Dir::new();
        let mut store = open(&dir);
        let mut wrong_id = store.ensure_member_id().unwrap();
        let pin = incoming::member_header(&wrong_id);
        wrong_id[0] ^= 1;
        let wrong = incoming::member_header(&wrong_id);
        let catalog = Catalog::new(Cache::new(store), Profile::Standard);

        for (owner, pins, cursor, code) in [
            (Some(&pin), vec![], &[][..], Code::FailedPrecondition),
            (Some(&pin), vec![wrong], &[3][..], Code::Unavailable),
            (
                Some(&pin),
                vec![pin.clone(), pin.clone()],
                &[][..],
                Code::Unavailable,
            ),
            (None, vec![pin.clone()], &[][..], Code::Unavailable),
            (
                Some(&pin),
                vec![pin.clone()],
                &[3][..],
                Code::InvalidArgument,
            ),
        ] {
            let result = timeout(WAIT, call(&catalog, owner, &pins, cursor))
                .await
                .unwrap();
            assert_eq!(result.unwrap_err().code(), code);
        }
        assert_page(page(&catalog, &pin, &[]).await, [], false);
    }
}
