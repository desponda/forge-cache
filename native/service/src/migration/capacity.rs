//! Report one pinned owner's capacity without opening inventory ranges.

use super::{CapacityRequest, CapacityResponse, Catalog, try_store};
use crate::{backend::Backend, incoming, storage_error, wire::forge::migration::v1::CapacityQuota};
use forge_service::store::inventory::{Quota, StorageObservation, Summary};
use tonic::{Request, Response, Status};

pub(super) async fn get(
    catalog: &Catalog,
    request: Request<CapacityRequest>,
) -> Result<Response<CapacityResponse>, Status> {
    let pins = request.metadata().get_all(incoming::REPLICA);
    let mut pins = pins.iter();
    let pin = pins
        .next()
        .ok_or_else(|| Status::failed_precondition("expected a pinned capacity request"))?
        .clone();
    if pins.next().is_some() {
        return Err(Status::unavailable(incoming::WRONG_MEMBER));
    }

    let profile = catalog.profile;
    let turnover = catalog.turnover;
    let expected = pin.clone();
    let mut response = catalog
        .observe(move |db| {
            let (summary, paths) = {
                let db = try_store(db)?;
                let store = match (&*db, turnover) {
                    (Backend::Standard(store), false) => store,
                    (Backend::Retaining(store, _), true) if store.store().is_disposable() => {
                        store.store()
                    }
                    (_, true) => {
                        return Err(Status::failed_precondition(
                            "capacity requires a dedicated turnover owner",
                        ));
                    }
                    (_, false) => {
                        return Err(Status::failed_precondition(
                            "capacity requires a standard owner",
                        ));
                    }
                };
                let member = store
                    .member_id()
                    .map_err(storage_error)?
                    .ok_or_else(|| Status::unavailable(incoming::WRONG_MEMBER))?;
                let identity = incoming::member_header(&member);
                let actual = match (profile, turnover) {
                    (_, true) => incoming::disposable_member_pin(&identity),
                    (super::Profile::Standard, false) => identity,
                    (super::Profile::Large, false) => incoming::large_member_pin(&identity),
                };
                if actual.as_bytes() != expected.as_encoded_bytes() {
                    return Err(Status::unavailable(incoming::WRONG_MEMBER));
                }
                (
                    store.inventory_summary().map_err(storage_error)?,
                    store.inventory_files().clone(),
                )
            };
            // Like /api/capacity, filesystem reads do not hold the Store
            // lock. The observation slot stays charged through both samples.
            let files = paths.observe();
            Ok(report(summary, files))
        })
        .await?;
    response.metadata_mut().insert(incoming::REPLICA, pin);
    Ok(response)
}

pub(crate) fn report(summary: Summary, files: StorageObservation) -> CapacityResponse {
    CapacityResponse {
        bytes: Some(quota(summary.bytes_quota)),
        objects: Some(quota(summary.objects_quota)),
        parts: Some(quota(summary.parts_quota)),
        committed_end_bytes: summary.committed_end,
        reserved_tail_bytes: summary.tail_bytes,
        action_result_bytes: summary.action_bytes,
        indexed_chunk_bytes: summary.indexed_bytes,
        segment_writable: summary.segment_writable,
        payload_file_bytes: files.segment.apparent_bytes,
        payload_allocated_bytes: files.segment.allocated_bytes,
        index_file_bytes: files.index.apparent_bytes,
        index_allocated_bytes: files.index.allocated_bytes,
        payload_filesystem_available_bytes: files.segment.filesystem_available_bytes,
        index_filesystem_available_bytes: files.index.filesystem_available_bytes,
    }
}

fn quota(value: Quota) -> CapacityQuota {
    CapacityQuota {
        limit: value.limit,
        used: value.used,
        remaining: value.remaining,
    }
}
