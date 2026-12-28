//! Dedicated mixed-size disposable CAS. No raw Store access or action state.
use crate::{
    api, batch, bytestream,
    incoming::{self, AdmissionLayer},
    migration::{self, LARGE_INVENTORY, LARGE_INVENTORY_VERSION},
    owner_routes, parse, scope, serve_routes, shutdown, status, storage_error,
    wire::{
        build::bazel::remote::execution::v2::{
            capabilities_server::Capabilities,
            content_addressable_storage_server::ContentAddressableStorage,
        },
        forge::migration::v1::{
            CapacityRequest, CapacityResponse, Entry, ListRequest, ListResponse,
            content_verifier_server::{ContentVerifier, ContentVerifierServer},
            migration_server::{Migration, MigrationServer},
        },
        google::bytestream::{
            QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse,
            WriteRequest, WriteResponse, byte_stream_server::ByteStream,
        },
    },
};
use forge_service::store::{CycleRead, LARGE_OBJECT_LIMIT, LargeCycle, OBJECT_LIMIT};
use sha2::{Sha256, digest::Output};
use std::{
    ffi::OsStr,
    fs::{File, Metadata},
    io::{self, Write as _},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, RwLock, TryLockError},
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, oneshot},
};
use tonic::{
    Request, Response, Status, Streaming, codegen::BoxStream, metadata::AsciiMetadataValue,
};

pub(super) mod pod;

const PIN_ENV: &str = "FORGE_LARGE_CYCLE_PIN";
const LIMITS: [&str; 3] = ["FORGE_MAX_BYTES", "FORGE_MAX_OBJECTS", "FORGE_MAX_PARTS"];
type Startup<T> = Result<T, Box<dyn std::error::Error>>;

fn validate_settings(serving: bool) -> Startup<[u64; 3]> {
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"FORGE_")
            && !LIMITS.iter().any(|limit| name == *limit)
            && !(serving
                && matches!(
                    name.to_str(),
                    Some(PIN_ENV | "FORGE_MIN_FREE_BYTES" | "FORGE_LOCAL_VERIFY")
                ))
        {
            return Err("incompatible setting for a dedicated large cycle owner".into());
        }
    }
    let mut limits = [0; 3];
    for (index, setting) in LIMITS.into_iter().enumerate() {
        let text = std::env::var(setting)?;
        let n: u64 = text.parse()?;
        if n == 0 || n.to_string() != text {
            return Err("large cycle owner quotas must be canonical positive integers".into());
        }
        limits[index] = n;
    }
    Ok(limits)
}

fn pinned_directory(file: &File) -> PathBuf {
    Path::new(&crate::prepare_member::fd_path(file)).join(".")
}

fn check_directory(path: &Path, original: &Metadata) -> io::Result<()> {
    let named = path.symlink_metadata()?;
    if !named.is_dir() || (named.dev(), named.ino()) != (original.dev(), original.ino()) {
        return Err(io::Error::other("large cycle directory changed"));
    }
    Ok(())
}

pub(super) fn prepare(path: &Path) -> Startup<()> {
    let [bytes, objects, parts] = validate_settings(false)?;
    let (directory, metadata) = crate::prepare_member::private_directory(path)?;
    let store = provision(&directory, [bytes, objects, parts])?;
    check_directory(path, &metadata)?;
    let pin = store.member_id();
    drop(store);
    print_pin(pin)
}

fn provision(directory: &File, [bytes, objects, parts]: [u64; 3]) -> Startup<LargeCycle> {
    let pinned = pinned_directory(directory);
    drop(bytestream::Budget::open_with_floor(&pinned, 0)?);
    Ok(LargeCycle::create(&pinned, bytes, objects, parts)?)
}

fn print_pin(pin: [u8; 32]) -> Startup<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{:x}", Output::<Sha256>::from(pin))?;
    stdout.flush()?;
    Ok(())
}

pub(super) async fn serve(args: &[String], pin: &OsStr) -> Startup<()> {
    let [_, dir, port] = args else {
        return Err("FORGE_LARGE_CYCLE_PIN requires a dedicated DIR PORT owner".into());
    };
    let port: u16 = port.parse()?;
    let pin = crate::parse_hash(
        pin.to_str()
            .ok_or("expected a lowercase cycle member pin")?,
    )?;
    if pin == [0; 32] {
        return Err("expected a nonzero cycle member pin".into());
    }
    let limits = validate_settings(true)?;
    let path = Path::new(dir);
    let (directory, metadata) = crate::prepare_member::private_directory(path)?;
    serve_locked(directory, pin, port, limits, |_| {
        check_directory(path, &metadata)
    })
    .await
}

async fn serve_locked(
    directory: File,
    pin: [u8; 32],
    port: u16,
    limits: [u64; 3],
    check_identity: impl FnOnce(&File) -> io::Result<()>,
) -> Startup<()> {
    let floor = crate::limit("FORGE_MIN_FREE_BYTES", 0)?;
    let verify = crate::local_verification()?;
    serve_configured(
        directory,
        pin,
        limits,
        check_identity,
        (floor, verify),
        async { TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await },
    )
    .await
}

async fn serve_configured(
    directory: File,
    pin: [u8; 32],
    [bytes, objects, parts]: [u64; 3],
    check_identity: impl FnOnce(&File) -> io::Result<()>,
    (floor, verify): (u64, bool),
    bind: impl Future<Output = io::Result<TcpListener>>,
) -> Startup<()> {
    let mut shutdown = shutdown::Shutdown::install()?;
    let pinned = pinned_directory(&directory);
    let staging = bytestream::Budget::open_with_floor(&pinned, floor)?;
    let mut store = LargeCycle::open(&pinned, pin, bytes, objects, parts)?;
    store.set_min_free_bytes(floor);
    let (failed, failure) = oneshot::channel();
    store.on_commit_failure(move || {
        let _ = failed.send(());
    });
    check_identity(&directory)?;
    if shutdown.requested().await {
        return Ok(());
    }

    let listener = bind.await?;
    let identity = incoming::member_header(&pin);
    let admission = AdmissionLayer::new(Some(identity.clone())).for_cycle_owner();
    let owner = CycleOwner {
        state: Arc::new(State {
            store: RwLock::new(store),
            _directory: directory,
            workers: Arc::new(Semaphore::new(8)),
            transfers: Arc::new(Semaphore::new(4)),
            waiters: Semaphore::new(16),
            capacity: Arc::new(Semaphore::new(1)),
            staging,
        }),
    };
    let mut routes = owner_routes(owner.clone());
    routes.add_service(
        MigrationServer::new(owner.clone())
            .max_decoding_message_size(64)
            .max_encoding_message_size(8192),
    );
    if verify {
        routes.add_service(
            ContentVerifierServer::new(owner)
                .max_decoding_message_size(64)
                .max_encoding_message_size(64),
        );
    }
    println!("{}", listener.local_addr()?);
    tokio::select! {
        result = serve_routes(shutdown, listener, routes.routes(), admission) => result,
        Ok(()) = failure => Err("uncertain cycle commit, strict reopen required".into()),
    }
}

/// Prepare isolated fixture media, then serve by strictly reopening its pin
/// through the ordinary Cycle dispatcher on an already reserved socket.
#[cfg(test)]
pub(crate) fn fixture_owner(
    path: PathBuf,
    listener: TcpListener,
    seed: Option<&[u8]>,
) -> Startup<(
    [u8; 32],
    impl Future<Output = Startup<()>> + Send + 'static + use<>,
)> {
    use sha2::Digest as _;

    let limits = [4096, 16, 32];
    let (directory, metadata) = crate::prepare_member::private_directory(&path)?;
    let mut store = provision(&directory, limits)?;
    if let Some(bytes) = seed {
        store.put(Sha256::digest(bytes).into(), bytes)?;
    }
    let pin = store.member_id();
    drop(store);
    Ok((
        pin,
        serve_configured(
            directory,
            pin,
            limits,
            move |_| check_directory(&path, &metadata),
            (0, false),
            std::future::ready(Ok(listener)),
        ),
    ))
}

struct State {
    store: RwLock<LargeCycle>,
    // Keeps the filesystem, capacity observation paths and initialization lock pinned.
    _directory: File,
    workers: Arc<Semaphore>,
    transfers: Arc<Semaphore>,
    waiters: Semaphore,
    capacity: Arc<Semaphore>,
    staging: bytestream::Budget,
}

#[derive(Clone)]
struct CycleOwner {
    state: Arc<State>,
}

impl CycleOwner {
    async fn work<T: Send + 'static>(
        &self,
        job: impl FnOnce(&RwLock<LargeCycle>, &oneshot::Sender<()>) -> Result<T, Status>
        + Send
        + 'static,
    ) -> Result<T, Status> {
        let permit = self
            .state
            .workers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage busy"))?;
        let state = self.state.clone();
        let (caller, interest) = oneshot::channel();
        let mut worker = bytestream::AbortQueued(tokio::task::spawn_blocking(move || {
            let _permit = permit;
            check_live(&caller)?;
            job(&state.store, &caller)
        }));
        // Notify the worker before attempting to abort the queued job. An
        // admitted mutation keeps its permits until durable completion.
        let _interest = interest;
        (&mut worker.0)
            .await
            .map_err(|_| Status::internal("storage worker failed"))?
    }
}

fn check_live(caller: &oneshot::Sender<()>) -> Result<(), Status> {
    if caller.is_closed() {
        Err(Status::cancelled("cycle owner request abandoned"))
    } else {
        Ok(())
    }
}

fn unavailable<T>(_: std::sync::PoisonError<T>) -> Status {
    Status::internal("store unavailable")
}

fn read_error(error: io::Error) -> Status {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        Status::data_loss("corrupt blob")
    } else {
        storage_error(error)
    }
}

#[tonic::async_trait]
impl Capabilities for CycleOwner {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        scope(&request.get_ref().instance_name, 0, 0)?;
        let mut reply = crate::capabilities();
        if let Some(cache) = &mut reply.cache_capabilities {
            cache.max_cas_blob_size_bytes = LARGE_OBJECT_LIMIT as i64;
            if let Some(update) = &mut cache.action_cache_update_capabilities {
                update.update_enabled = false;
            }
        }
        Ok(Response::new(reply))
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for CycleOwner {
    async fn get_chunk_mapping(
        &self,
        _: Request<api::GetChunkMappingRequest>,
    ) -> Result<Response<BoxStream<api::GetChunkMappingResponse>>, Status> {
        Err(Status::unimplemented(
            "chunk mapping unavailable on cycle owner",
        ))
    }

    async fn register_chunk_mapping(
        &self,
        _: Request<Streaming<api::RegisterChunkMappingRequest>>,
    ) -> Result<Response<api::RegisterChunkMappingResponse>, Status> {
        Err(Status::unimplemented(
            "chunk mapping unavailable on cycle owner",
        ))
    }

    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        let request = request.into_inner();
        scope(
            &request.instance_name,
            request.digest_function,
            request.blob_digests.len(),
        )?;
        let missing_blob_digests = self
            .work(move |store, live| {
                let db = store.read().map_err(unavailable)?;
                let mut presence = db.presence();
                let mut misses = Vec::new();
                for digest in request.blob_digests {
                    check_live(live)?;
                    let (key, size) = parse(&digest)?;
                    if !presence(key, size).map_err(storage_error)? {
                        misses.push(digest);
                    }
                }
                Ok(misses)
            })
            .await?;
        Ok(Response::new(api::FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let request = request.into_inner();
        scope(
            &request.instance_name,
            request.digest_function,
            request.digests.len(),
        )?;
        batch(request.digests.iter())?;
        let responses = self
            .work(move |store, live| {
                let db = store.read().map_err(unavailable)?;
                request
                    .digests
                    .into_iter()
                    .map(|digest| {
                        check_live(live)?;
                        let result = parse(&digest).and_then(|(key, size)| {
                            db.get(key, size)
                                .map_err(read_error)?
                                .ok_or_else(|| Status::not_found("missing blob"))
                        });
                        let (bytes, err) = result
                            .map_or_else(|error| (Vec::new(), Some(error)), |bytes| (bytes, None));
                        Ok(api::batch_read_blobs_response::Response {
                            digest: Some(digest),
                            data: bytes.into(),
                            compressor: 0,
                            status: status(err),
                        })
                    })
                    .collect()
            })
            .await?;
        Ok(Response::new(api::BatchReadBlobsResponse { responses }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let request = request.into_inner();
        scope(
            &request.instance_name,
            request.digest_function,
            request.requests.len(),
        )?;
        batch(
            request
                .requests
                .iter()
                .filter_map(|item| item.digest.as_ref()),
        )?;
        let responses = self
            .work(move |store, live| {
                let mut items = Vec::new();
                let mut positions = Vec::new();
                let mut responses = Vec::with_capacity(request.requests.len());
                for (position, item) in request.requests.iter().enumerate() {
                    let digest = item.digest.clone().unwrap_or_default();
                    let result = parse(&digest).and_then(|(key, size)| {
                        if item.compressor != 0 || size != item.data.len() as u64 {
                            return Err(Status::invalid_argument(
                                "expected uncompressed blob of declared size",
                            ));
                        }
                        items.push((key, item.data.as_ref()));
                        positions.push(position);
                        Ok(())
                    });
                    responses.push(api::batch_update_blobs_response::Response {
                        digest: Some(digest),
                        status: status(result.err()),
                    });
                }
                if !items.is_empty() {
                    let mut owner = store.write().map_err(unavailable)?;
                    check_live(live)?;
                    let outcomes = owner.put_batch(&items).map_err(storage_error)?;
                    for (i, outcome) in positions.into_iter().zip(outcomes) {
                        responses[i].status = status(outcome.err().map(storage_error));
                    }
                }
                Ok(responses)
            })
            .await?;
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }
}

enum Read {
    Small(Vec<u8>),
    Large(CycleRead),
}

#[tonic::async_trait]
impl ByteStream for CycleOwner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let bytestream::ReadRange {
            key,
            size,
            start,
            end,
        } = bytestream::validate_read(request.get_ref())?;
        if size > LARGE_OBJECT_LIMIT as u64 {
            return Err(Status::not_found("missing blob"));
        }
        let permit = bytestream::transfer(&self.state.transfers, &self.state.waiters).await?;
        let (data, permit) = self
            .work(move |store, caller| {
                let db = store.read().map_err(unavailable)?;
                check_live(caller)?;
                let range = start as usize..end as usize;
                let data = if size > OBJECT_LIMIT as u64 {
                    db.large_read_while(key, size, range, || !caller.is_closed())
                        .map(|reader| reader.map(Read::Large))
                } else {
                    db.get(key, size).map(|data| {
                        data.map(|mut bytes| {
                            bytes.copy_within(range.clone(), 0);
                            bytes.truncate(range.len());
                            Read::Small(bytes)
                        })
                    })
                };
                check_live(caller)?;
                Ok((
                    data.map_err(read_error)?
                        .ok_or_else(|| Status::not_found("missing blob"))?,
                    permit,
                ))
            })
            .await?;
        let frames = match data {
            Read::Small(bytes) => bytestream::cycle_small_frames(bytes, permit),
            Read::Large(reader) => bytestream::cycle_frames(reader, permit),
        };
        Ok(Response::new(frames))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let mut permit =
            Some(bytestream::transfer(&self.state.transfers, &self.state.waiters).await?);
        let upload =
            bytestream::cycle_upload(request.into_inner(), &self.state.staging, &mut permit)
                .await?;
        let committed_size = self
            .work(move |store, caller| {
                let _permit = permit;
                let mut db = store.write().map_err(unavailable)?;
                check_live(caller)?;
                match upload {
                    bytestream::CycleUpload::Buffered(key, bytes) => {
                        db.put(key, &bytes).map_err(storage_error)?;
                        Ok(bytes.len() as i64)
                    }
                    bytestream::CycleUpload::Sealed(prepared) => {
                        Ok(prepared.admit(&mut db).map_err(storage_error)? as i64)
                    }
                }
            })
            .await?;
        Ok(Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let (key, size) = bytestream::resource(&request.get_ref().resource_name, true)?;
        let present = self
            .work(move |store, caller| {
                let db = store.read().map_err(unavailable)?;
                check_live(caller)?;
                db.contains(key, size).map_err(storage_error)
            })
            .await?;
        if !present {
            return Err(Status::not_found("no committed upload"));
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: size as i64,
            complete: true,
        }))
    }
}

#[tonic::async_trait]
impl ContentVerifier for CycleOwner {
    async fn verify(&self, request: Request<Entry>) -> Result<Response<Entry>, Status> {
        let entry = request.into_inner();
        let key = entry
            .digest
            .as_slice()
            .try_into()
            .map_err(|_| Status::invalid_argument("expected SHA-256 digest"))?;
        if entry.size > LARGE_OBJECT_LIMIT as u64 {
            return Err(Status::not_found("blob exceeds owner limit"));
        }
        let permit = bytestream::transfer(&self.state.transfers, &self.state.waiters).await?;
        let entry = self
            .work(move |store, caller| {
                let _permit = permit;
                let db = store.read().map_err(unavailable)?;
                check_live(caller)?;
                let verified = if entry.size > OBJECT_LIMIT as u64 {
                    // The empty range still authenticates every byte and the exact digest.
                    db.large_read_while(key, entry.size, 0..0, || !caller.is_closed())
                        .map(|found| found.is_some())
                } else {
                    db.get(key, entry.size).map(|found| found.is_some())
                };
                check_live(caller)?;
                if !verified.map_err(read_error)? {
                    return Err(Status::not_found("missing blob"));
                }
                Ok(entry)
            })
            .await?;
        Ok(Response::new(entry))
    }
}

#[tonic::async_trait]
impl Migration for CycleOwner {
    async fn list_cas(&self, _: Request<ListRequest>) -> Result<Response<ListResponse>, Status> {
        Err(Status::unimplemented(
            "inventory cursors unavailable on cycle owner",
        ))
    }

    async fn get_capacity(
        &self,
        request: Request<CapacityRequest>,
    ) -> Result<Response<CapacityResponse>, Status> {
        if !migration::Profile::Large.accepts(request.metadata()) {
            return Err(Status::failed_precondition("capacity profile mismatch"));
        }
        let slot = self
            .state
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("inventory busy"))?;
        let report = self
            .work(move |store, caller| {
                let _slot = slot;
                let (summary, files) = {
                    let db = store.try_read().map_err(|error| match error {
                        TryLockError::WouldBlock => Status::unavailable(migration::STORE_BUSY),
                        TryLockError::Poisoned(error) => unavailable(error),
                    })?;
                    check_live(caller)?;
                    (
                        db.inventory_summary().map_err(storage_error)?,
                        db.inventory_files().clone(),
                    )
                };
                Ok(migration::capacity::report(summary, files.observe()))
            })
            .await?;
        let mut reply = Response::new(report);
        reply.metadata_mut().insert(
            LARGE_INVENTORY,
            AsciiMetadataValue::from_static(LARGE_INVENTORY_VERSION),
        );
        Ok(reply)
    }
}

#[cfg(test)]
mod tests;
