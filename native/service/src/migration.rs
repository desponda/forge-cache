//! Opt-in inventory pages for a trusted maintenance client. The replica
//! admission layer checks the expected identity before dispatch.
use crate::{
    Cache, incoming, storage_error,
    wire::forge::migration::v1::{Entry, ListRequest, ListResponse, migration_server::Migration},
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub(crate) struct Catalog {
    cache: Cache,
    budget: Arc<Semaphore>,
}

impl Catalog {
    pub(crate) fn new(cache: Cache) -> Self {
        Self {
            cache,
            budget: Arc::new(Semaphore::new(1)),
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
        self.cache
            .run(move |db| {
                let _slot = slot;
                let page = db
                    .try_read()
                    .map_err(|_| Status::unavailable("store busy"))?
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
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Store, cas_dir::Dir};
    use tonic::Code;

    #[tokio::test]
    async fn require_pinned_requests_and_bound_work() {
        let dir = Dir::new();
        let cache = Cache::new(Store::open(&dir.0, 4096, 16, 32).unwrap());
        let catalog = Catalog::new(cache);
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
    }
}
