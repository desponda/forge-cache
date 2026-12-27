//! Opportunistic grouping for already queued one-item requests. A flight
//! owns one writer seat from dispatch through durable publication. The
//! original request futures only wait for their own result after claim.
use super::super::catalog::Catalog;
use super::{BlobKey, Cluster, Frontend, WaveKind, WriteItem, api, failure, malformed};
use api::{
    BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, batch_update_blobs_request::Request as Item,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{OwnedSemaphorePermit, oneshot},
    time::Instant,
};
use tonic::{Response, Status};

#[cfg(test)]
mod tests;
const MAX_WAITING: usize = 8;
const BUSY: &str = "owner unary queue full";
type Outcome = Result<WriteItem, Status>;

struct Waiting {
    id: Arc<()>,
    peers: Arc<Vec<[Frontend; 3]>>,
    revision: i64,
    group: usize,
    until: Instant,
    blob: BlobKey,
    item: Item,
    answer: oneshot::Sender<Outcome>,
    boundary: bool,
}

#[derive(Default)]
pub(in super::super) struct Queue(Mutex<VecDeque<Waiting>>);

struct Registration<'a> {
    queue: &'a Queue,
    id: Arc<()>,
}

fn unavailable() -> Status {
    Status::unavailable("batch admission unavailable")
}

impl Queue {
    #[cfg(test)]
    pub(in super::super) fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    // Do not join calls across an intervening ordinary writer.
    pub(in super::super) fn boundary(&self) -> Result<(), Status> {
        if let Some(last) = self.0.lock().map_err(|_| unavailable())?.back_mut() {
            last.boundary = true;
        }
        Ok(())
    }

    fn register(&self, mut request: Waiting) -> Result<Registration<'_>, Status> {
        // Keep the final protobuf values alone. A short value may still
        // own an allocation sized for a longer occurrence of the field.
        request.item.data = request.item.data.into_boxed_slice().into_vec();
        if let Some(digest) = request.item.digest.as_mut() {
            digest.hash = std::mem::take(&mut digest.hash)
                .into_boxed_str()
                .into_string();
        }
        let mut waiting = self.0.lock().map_err(|_| unavailable())?;
        if waiting.len() >= MAX_WAITING {
            return Err(Status::resource_exhausted(BUSY));
        }
        let id = request.id.clone();
        waiting.push_back(request);
        Ok(Registration { queue: self, id })
    }
}

impl Registration<'_> {
    // Semaphore grants can be polled out of order on different executors.
    // Only take the contiguous compatible suffix following our own grant.
    // A missing registration was already claimed by a preceding writer.
    fn claim(&self, available: bool) -> Result<Option<Vec<Waiting>>, Status> {
        let mut queue = self.queue.0.lock().map_err(|_| unavailable())?;
        let Some(at) = queue.iter().position(|w| Arc::ptr_eq(&self.id, &w.id)) else {
            return Ok(None);
        };
        if !available || queue[at].until <= Instant::now() {
            return Err(Status::resource_exhausted(BUSY));
        }
        let mut group = vec![queue.remove(at).ok_or_else(unavailable)?];
        while let Some(next) = queue.get(at) {
            let leader = &group[0];
            if group.last().is_some_and(|w| w.boundary)
                || next.until <= Instant::now()
                || next.answer.is_closed()
                || next.group != leader.group
                || next.revision != leader.revision
                || !Arc::ptr_eq(&next.peers, &leader.peers)
                || group.iter().any(|w| w.blob.0 == next.blob.0)
            {
                break;
            }
            group.push(queue.remove(at).ok_or_else(unavailable)?);
        }
        // A later grant can wake first. Keep the gap it leaves behind
        // so an older writer cannot collect across a removed boundary.
        if at != 0 {
            queue[at - 1].boundary = true;
        }
        Ok(Some(group))
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if let Ok(mut queue) = self.queue.0.lock()
            && let Some(i) = queue.iter().position(|w| Arc::ptr_eq(&self.id, &w.id))
            && let Some(old) = queue.remove(i)
            && old.boundary
            && i > 0
        {
            queue[i - 1].boundary = true;
        }
    }
}

// A slow catalog lookup can span several admission deadlines. Once a
// request has been claimed, the group owns its reply. Refuse only callers
// whose own window closed and keep the others in their original order.
fn dispatch_cutoff(waiting: &mut Vec<Waiting>, now: Instant) -> Option<Instant> {
    for expired in waiting.extract_if(.., |w| w.until <= now) {
        let _ = expired.answer.send(Err(Status::resource_exhausted(BUSY)));
    }
    waiting.iter().map(|w| w.until).min()
}

async fn confirm_before_dispatch(
    waiting: &mut Vec<Waiting>,
    confirmation: impl Future<Output = Result<(), Status>>,
) -> Result<Option<Instant>, Status> {
    // A slow read must not hold a writer seat beyond every admission
    // deadline. Poll the same read across partial expiries. It is safe to
    // abandon here because no owner mutation has been dispatched.
    tokio::pin!(confirmation);
    while let Some(until) = dispatch_cutoff(waiting, Instant::now()) {
        if let Ok(result) = tokio::time::timeout_at(until, &mut confirmation).await {
            let remaining = dispatch_cutoff(waiting, Instant::now());
            result?;
            return Ok(remaining);
        }
    }
    Ok(None)
}

impl Cluster {
    pub(super) async fn queued_write(
        &self,
        catalog: &Catalog,
        revision: i64,
        until: Instant,
        blob: BlobKey,
        item: Item,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let (answer, mut result) = oneshot::channel();
        let registration = catalog.singletons.register(Waiting {
            id: Arc::new(()),
            revision,
            group: self.shard(&blob.0),
            peers: self.shards.clone(),
            until,
            blob,
            item,
            answer,
            boundary: false,
        })?;
        let kind = WaveKind::AdmittedUnary(until);
        let response = tokio::select! {
            biased;
            result = &mut result => result,
            permit = kind.reserve(&catalog.batch_writers, BUSY) => {
                if let Some(waiters) = registration.claim(permit.is_ok())? {
                    let seat = permit?;
                    let router = self.clone();
                    // No await between claim and spawn. Dispatched ownership
                    // survives a dropped leader and is bounded by writer seats.
                    tokio::spawn(async move { router.finish_queued(waiters, seat).await });
                } else {
                    drop(permit);
                }
                result.await
            }
        }
        .map_err(|_| unavailable())??;
        Ok(Response::new(BatchUpdateBlobsResponse {
            responses: vec![response],
        }))
    }

    async fn finish_queued(&self, mut waiting: Vec<Waiting>, _seat: OwnedSemaphorePermit) {
        let reply = self.commit_queued(&mut waiting).await;
        match reply {
            Ok(rows) if rows.len() == waiting.len() => {
                for (w, row) in waiting.into_iter().zip(rows) {
                    let _ = w.answer.send(Ok(row));
                }
            }
            other => {
                let error = other.err().unwrap_or_else(malformed);
                for w in waiting {
                    let _ = w.answer.send(Err(error.clone()));
                }
            }
        }
    }

    async fn commit_queued(&self, waiting: &mut Vec<Waiting>) -> Result<Vec<WriteItem>, Status> {
        let first = waiting.first().ok_or_else(malformed)?;
        let (group, revision) = (first.group, first.revision);
        let catalog = self.catalog().ok_or_else(unavailable)?;
        let check = catalog.confirm_batch_epoch(revision);
        let Some(until) = confirm_before_dispatch(waiting, check).await? else {
            return Ok(Vec::new());
        };
        let requests = waiting
            .iter_mut()
            .map(|w| std::mem::take(&mut w.item))
            .collect();
        let request = BatchUpdateBlobsRequest {
            requests,
            digest_function: 1,
            ..Default::default()
        };
        let mut rows: Vec<_> = request
            .requests
            .iter()
            .map(|item| WriteItem {
                digest: item.digest.clone(),
                status: None,
            })
            .collect();
        let mut groups = self.groups();
        groups[group].extend(0..waiting.len());
        let (debt, _) = self
            .send_batches(
                &request,
                groups,
                &mut rows,
                WaveKind::AdmittedUnary(until),
                None,
                false,
                true,
            )
            .await?;
        drop(request);
        let accepted: Vec<_> = waiting
            .iter()
            .zip(&rows)
            .filter_map(|(w, r)| r.status.is_none().then_some(w.blob))
            .collect();
        if accepted.is_empty() {
            return Ok(rows);
        }
        // Owner I/O remains parallel. Once this group is ready, do not
        // race other local writers for the same receipt counters.
        let _turn = catalog.batch_publication_turn().await?;
        let outcomes = if debt.is_empty() {
            let batches: Vec<_> = accepted.iter().map(|v| vec![*v]).collect();
            catalog
                .publish_group(revision, &batches)
                .await?
                .into_iter()
                .map(|r| match r {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(Status::aborted(
                        "placement changed during batch publication",
                    )),
                    Err(e) => Err(e),
                })
                .collect::<Vec<_>>()
        } else {
            if accepted != debt {
                return Err(malformed());
            }
            let pins = self.shards[group]
                .iter()
                .map(|peer| peer.replica.clone().ok_or_else(unavailable))
                .collect::<Result<Vec<_>, _>>()?;
            let outcomes = catalog
                .publish_degraded_group(&pins, revision, &accepted)
                .await?;
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics
                    .degraded_write_items
                    .add(outcomes.iter().filter(|r| r.is_ok()).count() as u64);
            }
            outcomes
        };
        if outcomes.len() != accepted.len() {
            return Err(malformed());
        }
        for (row, outcome) in rows
            .iter_mut()
            .filter(|row| row.status.is_none())
            .zip(outcomes)
        {
            if let Err(e) = outcome {
                row.status = failure(e.code());
            }
        }
        Ok(rows)
    }
}
