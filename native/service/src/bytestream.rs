use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse, byte_stream_server::ByteStream,
};
use crate::{Cache, api, parse, storage_error};
use forge_service::store::OBJECT_LIMIT;
use prost::bytes::Bytes;
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};

mod timed;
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

pub(crate) async fn upload(
    mut input: Streaming<WriteRequest>,
) -> Result<([u8; 32], String, Vec<u8>), Status> {
    let mut frame = input
        .message()
        .await?
        .ok_or_else(|| Status::invalid_argument("empty stream"))?;
    let name = std::mem::take(&mut frame.resource_name);
    let (key, size) = resource(&name, true)?;
    if size > OBJECT_LIMIT as u64 {
        return Err(Status::invalid_argument("blob exceeds 16 MiB"));
    }
    let mut bytes = Vec::with_capacity(size as usize);
    let mut frames = 0;
    loop {
        frames += 1;
        if frames > 16384 || frame.resource_name.len() > 4096 {
            return Err(Status::resource_exhausted("upload frame limit exceeded"));
        }
        if !frame.resource_name.is_empty() && frame.resource_name != name {
            return Err(Status::invalid_argument("upload resource changed"));
        }
        if frame.write_offset != bytes.len() as i64 {
            return Err(Status::out_of_range("unexpected write offset"));
        }
        if frame.data.len() > size as usize - bytes.len() {
            return Err(Status::invalid_argument("excess upload data"));
        }
        bytes.extend_from_slice(&frame.data);
        if frame.finish_write {
            if bytes.len() as u64 != size || input.message().await?.is_some() {
                return Err(Status::invalid_argument("incorrect upload termination"));
            }
            break;
        }
        frame = input
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("unfinished upload"))?;
    }
    Ok((key, name, bytes))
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
        let flights = self.flights.clone();
        let (data, permit) = self
            .run(move |store| {
                let db = store
                    .read()
                    .map_err(|_| Status::internal("store unavailable"))?;
                let data = flights.read(key, size, || {
                    db.get(key, size)
                        .map_err(storage_error)?
                        .map(Bytes::from)
                        .ok_or_else(|| Status::not_found("missing blob"))
                })?;
                Ok((data, permit))
            })
            .await?
            .into_inner();
        // Verify the complete blob before returning any bytes, even for a range.
        let mut data = data.slice(start as usize..end as usize);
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
        let permit = transfer(&self.transfers, &self.transfer_waiters).await?;
        let (key, _, bytes) = upload(request.into_inner()).await?;
        let size = bytes.len();
        self.run(move |store| {
            let _hold = permit;
            store
                .write()
                .map_err(|_| Status::internal("store unavailable"))?
                .put(key, &bytes)
                .map_err(storage_error)?;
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
        self.run(move |store| {
            let db = store
                .read()
                .map_err(|_| Status::internal("store unavailable"))?;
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
