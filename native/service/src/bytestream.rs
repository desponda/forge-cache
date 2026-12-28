use crate::frontend::spool_lease::{SpoolFile, SpoolLease, SpoolWriter};
use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse, byte_stream_server::ByteStream,
};
use crate::{Cache, api, parse, storage_error};
use forge_service::store::{BatchInput, LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use prost::bytes::Bytes;
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};

#[cfg(test)]
mod batch_view_tests;
mod large;
mod staging;
#[cfg(test)]
mod view_tests;

mod timed;
pub(crate) mod view;

pub(crate) use large::AbortQueued;
#[cfg(target_os = "linux")]
pub(crate) use large::{cycle_frames, cycle_small_frames};
pub(crate) mod replay;
pub(crate) use staging::Budget;
pub(crate) use timed::timed;

// Queue before decoding upload frames or allocating a read buffer.
// A cancelled wait releases its queue slot and leaves the FIFO.
pub(crate) async fn transfer(
    active: &Arc<Semaphore>,
    waiting: &Semaphore,
) -> Result<OwnedSemaphorePermit, Status> {
    let busy = || Status::resource_exhausted("transfer capacity exhausted");
    if let Ok(permit) = active.clone().try_acquire_owned() {
        return Ok(permit);
    }
    let _queued = waiting.try_acquire().map_err(|_| busy())?;
    tokio::time::timeout(Duration::from_secs(2), active.clone().acquire_owned())
        .await
        .map_err(|_| busy())?
        .map_err(|_| busy())
}

pub(crate) fn resource(name: &str, upload: bool) -> Result<([u8; 32], u64), Status> {
    if name.len() > 4096 {
        return Err(Status::resource_exhausted("resource name too long"));
    }
    let bad = || Status::invalid_argument("expected an identity blob in the default instance");
    let mut parts = name.split('/');
    if upload && (parts.next() != Some("uploads") || parts.next().is_none_or(str::is_empty)) {
        return Err(bad());
    }
    if parts.next() != Some("blobs") {
        return Err(bad());
    }
    let hash = parts.next().ok_or_else(bad)?;
    let length = parts.next().ok_or_else(bad)?;
    if hash.len() != 64
        || !length.bytes().all(|b| b.is_ascii_digit())
        || (!upload && parts.next().is_some())
    {
        return Err(bad());
    }
    parse(&api::Digest {
        hash: hash.to_owned(),
        size_bytes: length.parse().map_err(|_| bad())?,
    })
}

pub(crate) const FRAME: usize = 64 * 1024;
pub(crate) const STAGING_BUSY: &str = "upload staging busy";

pub(crate) struct ReadRange {
    pub(crate) key: [u8; 32],
    pub(crate) size: u64,
    pub start: u64,
    pub end: u64,
}

pub(crate) fn validate_read(r: &ReadRequest) -> Result<ReadRange, Status> {
    let (key, size) = resource(&r.resource_name, false)?;
    if r.read_offset < 0 || r.read_offset as u64 > size {
        return Err(Status::out_of_range("offset outside blob"));
    }
    if r.read_limit < 0 {
        return Err(Status::invalid_argument("negative read limit"));
    }
    let start = r.read_offset as u64;
    let end = if r.read_limit == 0 {
        size
    } else {
        (start + r.read_limit as u64).min(size)
    };
    Ok(ReadRange {
        key,
        size,
        start,
        end,
    })
}

/// Owns the first frame and its original name without consuming the fallible tail.
struct FirstFrame {
    input: Streaming<WriteRequest>,
    first: WriteRequest,
    name: String,
}

impl FirstFrame {
    async fn open(mut input: Streaming<WriteRequest>) -> Result<Self, Status> {
        let mut first = input
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty stream"))?;
        let name = std::mem::take(&mut first.resource_name);
        Ok(Self { input, first, name })
    }
}

/// A validated downstream resource, independent of the original wire name.
pub(crate) struct CanonicalUpload {
    name: String,
    key: [u8; 32],
    size: u64,
}

#[cfg(all(test, target_os = "linux"))]
impl CanonicalUpload {
    pub(crate) fn parse(name: &str) -> Result<Self, Status> {
        let (key, size) = resource(name, true)?;
        Ok(Self {
            name: name.to_owned(),
            key,
            size,
        })
    }
}

/// Standard Cluster intake owns its transfer charge before polling any frame.
pub(crate) struct WriteIntake {
    frame: FirstFrame,
    permit: OwnedSemaphorePermit,
}

impl WriteIntake {
    pub(crate) async fn open(
        input: Streaming<WriteRequest>,
        permit: OwnedSemaphorePermit,
    ) -> Result<Self, Status> {
        let frame = FirstFrame::open(input).await?;
        Ok(Self { frame, permit })
    }

    pub(crate) async fn buffered(
        self,
    ) -> Result<(([u8; 32], String, Vec<u8>), OwnedSemaphorePermit), Status> {
        let upload = buffered(self.frame, None, |_| Ok(())).await?;
        Ok((upload, self.permit))
    }
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn original_name(&self) -> &str {
        &self.frame.name
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) async fn buffered_as(
        self,
        canonical: CanonicalUpload,
    ) -> Result<(([u8; 32], String, Vec<u8>), OwnedSemaphorePermit), Status> {
        let upload = buffered(self.frame, Some(canonical), |_| Ok(())).await?;
        Ok((upload, self.permit))
    }
}

pub(crate) async fn upload(
    input: Streaming<WriteRequest>,
) -> Result<([u8; 32], String, Vec<u8>), Status> {
    upload_checked(input, |_| Ok(())).await
}

/// Check the first frame's destination before reserving the buffered body.
pub(crate) async fn upload_checked(
    input: Streaming<WriteRequest>,
    admit: impl FnOnce(&[u8; 32]) -> Result<(), Status>,
) -> Result<([u8; 32], String, Vec<u8>), Status> {
    buffered(FirstFrame::open(input).await?, None, admit).await
}

async fn buffered(
    intake: FirstFrame,
    canonical: Option<CanonicalUpload>,
    admit: impl FnOnce(&[u8; 32]) -> Result<(), Status>,
) -> Result<([u8; 32], String, Vec<u8>), Status> {
    match receive_started(intake, None, canonical, admit).await? {
        Upload::Routed(RouterUpload::Buffered(key, name, bytes)) => Ok((key, name, bytes)),
        _ => Err(Status::internal("unexpected staged upload")),
    }
}

pub(crate) enum RouterUpload {
    Buffered([u8; 32], String, Vec<u8>),
    Sealed([u8; 32], String, Arc<SpoolFile>),
}

/// Validate a complete routed upload before exposing either backing to the caller.
pub(crate) async fn router_upload(
    input: Streaming<WriteRequest>,
    lease: &SpoolLease,
    permit: &mut Option<OwnedSemaphorePermit>,
    admit: impl FnOnce(&[u8; 32]) -> Result<(), Status>,
) -> Result<RouterUpload, Status> {
    let Upload::Routed(upload) =
        receive(input, Some(ScratchTarget::Router(lease, permit)), admit).await?
    else {
        return Err(Status::internal("unexpected owner upload"));
    };
    Ok(upload)
}

enum Upload {
    Routed(RouterUpload),
    Staged(staging::Prepared),
    #[cfg(target_os = "linux")]
    Cycle(staging::PreparedCycle),
}

enum ScratchTarget<'a> {
    Owner(&'a Cache, &'a Budget, &'a mut Option<OwnedSemaphorePermit>),
    #[cfg(target_os = "linux")]
    Cycle(&'a Budget, &'a mut Option<OwnedSemaphorePermit>),
    Router(&'a SpoolLease, &'a mut Option<OwnedSemaphorePermit>),
}

enum ScratchWriter {
    Owner(staging::Writer),
    Repeat(staging::RepeatWriter),
    #[cfg(target_os = "linux")]
    Cycle(staging::Writer),
    Router(SpoolWriter),
}

// Use the same resource, offset, length and clean-EOF rules for memory
// and scratch uploads.
async fn receive(
    input: Streaming<WriteRequest>,
    target: Option<ScratchTarget<'_>>,
    admit: impl FnOnce(&[u8; 32]) -> Result<(), Status>,
) -> Result<Upload, Status> {
    receive_started(FirstFrame::open(input).await?, target, None, admit).await
}

async fn receive_started(
    intake: FirstFrame,
    target: Option<ScratchTarget<'_>>,
    canonical: Option<CanonicalUpload>,
    admit: impl FnOnce(&[u8; 32]) -> Result<(), Status>,
) -> Result<Upload, Status> {
    let FirstFrame {
        mut input,
        first: mut frame,
        name,
    } = intake;
    let (key, size) = match canonical.as_ref() {
        Some(resource) => (resource.key, resource.size),
        None => resource(&name, true)?,
    };
    let mut bytes = Vec::new();
    let mut scratch = if size > OBJECT_LIMIT as u64 {
        let scratch = match target {
            Some(ScratchTarget::Owner(cache, budget, permit)) => {
                let reserved = budget.reserve(key, size).map_err(large::scratch_error)?;
                let store = Arc::clone(&cache.store);
                let writer = large::blocking(permit, move || {
                    // This hint only selects a backing. Never queue behind an
                    // active writer, or hold a store guard across client I/O.
                    let resident = store.try_read().ok().is_some_and(|db| {
                        matches!(&*db, crate::Backend::Standard(owner)
                            if owner.contains(key, size).unwrap_or(false))
                    });
                    if resident {
                        reserved.repeat().map(ScratchWriter::Repeat)
                    } else {
                        reserved.open().map(ScratchWriter::Owner)
                    }
                })
                .await?;
                (writer, permit)
            }
            #[cfg(target_os = "linux")]
            Some(ScratchTarget::Cycle(budget, permit)) => {
                let reserved = budget.reserve(key, size).map_err(large::scratch_error)?;
                let writer = large::blocking(permit, move || reserved.open()).await?;
                (ScratchWriter::Cycle(writer), permit)
            }
            Some(ScratchTarget::Router(lease, permit)) => {
                if size > LARGE_OBJECT_LIMIT as u64 {
                    return Err(Status::invalid_argument("blob exceeds 128 MiB"));
                }
                admit(&key)?;
                let lease = lease.clone();
                let writer = large::blocking(permit, move || lease.create(size)).await?;
                (ScratchWriter::Router(writer), permit)
            }
            None => return Err(Status::invalid_argument("blob exceeds 16 MiB")),
        };
        Some(scratch)
    } else {
        admit(&key)?;
        bytes.reserve_exact(size as usize);
        None
    };
    let mut offset = 0;
    let mut frames = 0;
    loop {
        frames += 1;
        if frames > 16384 || frame.resource_name.len() > 4096 {
            return Err(Status::resource_exhausted("upload frame limit exceeded"));
        }
        if !frame.resource_name.is_empty() && frame.resource_name != name {
            return Err(Status::invalid_argument("upload resource changed"));
        }
        if frame.write_offset != offset as i64 {
            return Err(Status::out_of_range("unexpected write offset"));
        }
        let len = frame.data.len() as u64;
        if len > size - offset {
            return Err(Status::invalid_argument("excess upload data"));
        }
        if let Some((writer, permit)) = scratch.take() {
            let data = frame.data;
            let writer = large::blocking(permit, move || match writer {
                ScratchWriter::Owner(writer) => {
                    writer.append(offset, &data).map(ScratchWriter::Owner)
                }
                ScratchWriter::Repeat(writer) => {
                    writer.append(offset, &data).map(ScratchWriter::Repeat)
                }
                #[cfg(target_os = "linux")]
                ScratchWriter::Cycle(writer) => {
                    writer.append(offset, &data).map(ScratchWriter::Cycle)
                }
                ScratchWriter::Router(writer) => {
                    writer.append(offset, &data).map(ScratchWriter::Router)
                }
            })
            .await?;
            scratch = Some((writer, permit));
        } else {
            bytes.extend_from_slice(&frame.data);
        }
        offset += len;
        if frame.finish_write {
            if offset != size || input.message().await?.is_some() {
                return Err(Status::invalid_argument("incorrect upload termination"));
            }
            break;
        }
        frame = input
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("unfinished upload"))?;
    }
    let name = canonical.map_or(name, |resource| resource.name);
    match scratch {
        Some((ScratchWriter::Owner(writer), permit)) => Ok(Upload::Staged(
            large::blocking(permit, move || writer.prepare()).await?,
        )),
        Some((ScratchWriter::Repeat(writer), permit)) => Ok(Upload::Staged(
            large::blocking(permit, move || writer.prepare()).await?,
        )),
        #[cfg(target_os = "linux")]
        Some((ScratchWriter::Cycle(writer), permit)) => Ok(Upload::Cycle(
            large::blocking(permit, move || writer.prepare_cycle()).await?,
        )),
        Some((ScratchWriter::Router(writer), permit)) => {
            let file = large::blocking(permit, move || writer.seal(key)).await?;
            Ok(Upload::Routed(RouterUpload::Sealed(key, name, file)))
        }
        None => Ok(Upload::Routed(RouterUpload::Buffered(key, name, bytes))),
    }
}

#[cfg(target_os = "linux")]
pub(crate) enum CycleUpload {
    Buffered([u8; 32], Vec<u8>),
    Sealed(staging::PreparedCycle),
}

#[cfg(target_os = "linux")]
pub(crate) async fn cycle_upload(
    input: Streaming<WriteRequest>,
    budget: &Budget,
    permit: &mut Option<OwnedSemaphorePermit>,
) -> Result<CycleUpload, Status> {
    match receive(
        input,
        Some(ScratchTarget::Cycle(budget, permit)),
        |_| Ok(()),
    )
    .await?
    {
        Upload::Routed(RouterUpload::Buffered(key, _, bytes)) => {
            Ok(CycleUpload::Buffered(key, bytes))
        }
        Upload::Cycle(prepared) => Ok(CycleUpload::Sealed(prepared)),
        _ => Err(Status::internal("unexpected upload backing")),
    }
}

#[tonic::async_trait]
impl ByteStream for Cache {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let r = request.into_inner();
        let ReadRange {
            key,
            size,
            start,
            end,
        } = validate_read(&r)?;
        let permit = transfer(&self.transfers, &self.transfer_waiters).await?;
        if size > OBJECT_LIMIT as u64 {
            if self.staging.is_none() || size > staging::MAX_BYTES {
                return Err(Status::not_found("missing blob"));
            }
            return large::read(self, key, size, start as usize..end as usize, permit).await;
        }
        let budget = self.staging.clone();
        let flights = self.flights.clone();
        let (mut data, permit) = self
            .run(move |store| {
                let db = view::read(store, budget.as_ref())?;
                let missing = || Status::not_found("missing blob");
                let data = if start == 0 && end == size && !db.frozen() {
                    flights.read(key, size, || {
                        db.get(key, size)
                            .map_err(storage_error)?
                            .map(Bytes::from)
                            .ok_or_else(missing)
                    })?
                } else {
                    // Never share range bytes or a pre-write result with a later revision.
                    flights.record_origin();
                    db.get_range(key, size, start as usize..end as usize)
                        .map_err(storage_error)?
                        .map(Bytes::from)
                        .ok_or_else(missing)?
                };
                Ok((data, permit))
            })
            .await?
            .into_inner();
        let stream = tokio_stream::iter(std::iter::from_fn(move || {
            if data.is_empty() {
                return None;
            }
            Some(Ok(ReadResponse {
                data: data.split_to(data.len().min(FRAME)),
            }))
        }));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        Ok(Response::new(timed(Box::pin(stream), permit, deadline)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let mut permit = Some(transfer(&self.transfers, &self.transfer_waiters).await?);
        let staging = self
            .staging
            .as_ref()
            .map(|budget| ScratchTarget::Owner(self, budget, &mut permit));
        let upload = receive(request.into_inner(), staging, |_| Ok(())).await?;
        let budget = self.staging.clone();
        let standard = self.standard_store;
        let updates = self.updates.clone();
        let (cancel, _alive) = tokio::sync::oneshot::channel::<()>();
        self.run(move |store| {
            let _hold = permit;
            let lock = || {
                store
                    .write()
                    .map_err(|_| Status::internal("store unavailable"))
            };
            let size = match upload {
                Upload::Routed(RouterUpload::Buffered(key, _, bytes)) => {
                    let size = bytes.len() as u64;
                    let mut input = BatchInput::new(key, bytes);
                    if standard {
                        // Hash in the bounded worker before acquiring the writer.
                        // Admission keeps reserve and stored-data error precedence.
                        input.prevalidate();
                    }
                    if standard && size <= crate::BATCH {
                        updates.submit_stream(store, input, cancel)?;
                    } else {
                        let mut db = lock()?;
                        if let crate::Backend::Standard(owner) = &mut *db {
                            owner.put_input(&input).map_err(storage_error)?;
                        } else {
                            let (key, bytes) = input.as_pair();
                            db.put(key, bytes).map_err(storage_error)?;
                        }
                    }
                    size
                }
                Upload::Staged(prepared) => budget
                    .as_ref()
                    .ok_or_else(|| Status::internal("missing staging budget"))?
                    .admit(store, |owner| prepared.admit(owner).map_err(storage_error))?,
                #[cfg(target_os = "linux")]
                Upload::Cycle(_) => return Err(Status::internal("unexpected cycle upload")),
                Upload::Routed(RouterUpload::Sealed(..)) => {
                    return Err(Status::internal("unexpected router upload"));
                }
            };
            Ok(WriteResponse {
                committed_size: size as i64,
            })
        })
        .await
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let (key, size) = resource(&request.get_ref().resource_name, true)?;
        let budget = self.staging.clone();
        self.run(move |store| {
            let db = view::read(store, budget.as_ref())?;
            if !db.contains(key, size).map_err(storage_error)? {
                return Err(Status::not_found("no committed upload"));
            }
            Ok(QueryWriteStatusResponse {
                committed_size: size as i64,
                complete: true,
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Store, cas_dir::Dir};
    use sha2::{Digest, Sha256};
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn owner_range_bypasses_whole_flight_and_checks_eof_presence() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 4096, 4, 8).unwrap();
        let data = b"resident";
        let key = Sha256::digest(data).into();
        store.put(key, data).unwrap();
        let cache = Cache::new(store);
        let name = format!("blobs/{:x}/{}", Sha256::digest(data), data.len());
        let request = |offset, limit| {
            Request::new(ReadRequest {
                resource_name: name.clone(),
                read_offset: offset,
                read_limit: limit,
            })
        };

        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let flights = cache.flights.clone();
        let whole = tokio::task::spawn_blocking(move || {
            flights.read(key, data.len() as u64, || {
                started.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(Bytes::from_static(data))
            })
        });
        ready.await.unwrap();
        let range = tokio::time::timeout(Duration::from_secs(2), cache.read(request(1, 2))).await;
        release.send(()).unwrap();
        assert_eq!(whole.await.unwrap().unwrap().as_ref(), data);
        let mut range = range.unwrap().unwrap().into_inner();
        assert_eq!(
            range.next().await.unwrap().unwrap().data.as_ref(),
            &data[1..3]
        );
        assert!(range.next().await.is_none());

        let mut full = cache.read(request(0, 0)).await.unwrap().into_inner();
        assert_eq!(full.next().await.unwrap().unwrap().data.as_ref(), data);
        assert!(full.next().await.is_none());
        let mut eof = cache
            .read(request(data.len() as i64, 0))
            .await
            .unwrap()
            .into_inner();
        assert!(eof.next().await.is_none());
        let missing = cache
            .read(Request::new(ReadRequest {
                resource_name: format!("blobs/{:x}/{}", Sha256::digest(b"missing!"), data.len()),
                read_offset: data.len() as i64,
                read_limit: 0,
            }))
            .await;
        assert!(matches!(missing, Err(status) if status.code() == tonic::Code::NotFound));
        assert_eq!(cache.flights.counts(), (5, 0));
    }

    #[tokio::test]
    async fn saturated_transfers_bound_and_release_waiters() {
        let slots = Arc::new(Semaphore::new(1));
        let waiting = Semaphore::new(1);
        let active = transfer(&slots, &waiting).await.unwrap();
        {
            let pending = transfer(&slots, &waiting);
            tokio::pin!(pending);
            tokio::select! {
                biased;
                _ = &mut pending => panic!("busy request did not queue"),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(waiting.available_permits(), 0);
            assert_eq!(
                transfer(&slots, &waiting).await.unwrap_err().code(),
                tonic::Code::ResourceExhausted
            );
        }
        assert_eq!(waiting.available_permits(), 1);
        let (next, ()) = tokio::join!(biased; transfer(&slots, &waiting), async { drop(active) });
        drop(next.unwrap());
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(waiting.available_permits(), 1);
    }
}

#[cfg(test)]
mod reuse;
