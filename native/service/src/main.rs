#![forbid(unsafe_code)]

use forge_service::action_record;
use forge_service::store::{BatchInput, Store};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
mod actions;
mod backend;
mod tree;
mod tree_budget;
mod tree_paths;
use backend::Backend;
#[path = "codec.rs"]
mod batch_codec;
mod bytestream;
mod chunk_mapping;
#[cfg(target_os = "linux")]
mod cycle_owner;
mod codec {
    pub(crate) use crate::{batch_codec::preflight, chunk_mapping::codec::BatchCodec};
}
mod economics;
mod explain;
mod flights;
mod frontend;
#[cfg(feature = "guest-lab")]
mod guest;
#[cfg(all(feature = "guest-lab", target_os = "linux"))]
#[path = "guest/large.rs"]
mod guest_large;
mod incoming;
mod inventory;
mod json_fields;
#[cfg(target_os = "linux")]
mod local_cluster;
mod local_verify;
mod metrics;
mod migration;
#[cfg(target_os = "linux")]
mod prepare_member;
mod probe;
mod shutdown;
mod startup;
#[cfg(target_os = "linux")]
mod team_copy;
mod updates;
use tonic::{Request, Response, Status, transport::Server};

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use api::capabilities_server::{Capabilities, CapabilitiesServer};
use api::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use wire::build::bazel::{remote::execution::v2 as api, semver::SemVer};
use wire::google::rpc;

const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const BATCH: u64 = 3 * 1024 * 1024;
const ITEMS: usize = 4096;

#[derive(Clone)]
struct Cache {
    staging: Option<bytestream::Budget>,
    standard_store: bool,
    cas_only: bool,
    chunk_mapping: bool,
    flights: Arc<flights::Flights>,
    transfers: Arc<Semaphore>,
    transfer_waiters: Arc<Semaphore>,
    store: Arc<RwLock<Backend>>,
    slots: Arc<Semaphore>,
    updates: Arc<updates::Queue>,
    metrics: Option<Arc<metrics::BatchReads>>,
}

#[cfg(test)]
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

impl Cache {
    fn new(store: impl Into<Backend>) -> Self {
        let store = store.into();
        Self {
            staging: None,
            chunk_mapping: false,
            standard_store: matches!(&store, Backend::Standard(_)),
            cas_only: false,
            flights: Arc::default(),
            transfers: Arc::new(Semaphore::new(4)),
            transfer_waiters: Arc::new(Semaphore::new(16)),
            store: Arc::new(RwLock::new(store)),
            slots: Arc::new(Semaphore::new(8)),
            updates: Arc::default(),
            metrics: None,
        }
    }

    async fn read_batch(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, r.digests.len())?;
        batch(r.digests.iter())?;
        let budget = self.staging.clone();
        self.run(move |db| {
            let db = bytestream::view::read(db, budget.as_ref())?;
            let responses = r
                .digests
                .into_iter()
                .map(|d| {
                    let result = parse(&d).and_then(|(key, n)| {
                        db.get(key, n)
                            .map_err(storage_error)?
                            .ok_or_else(|| Status::not_found("missing blob"))
                    });
                    let (data, err) = match result {
                        Ok(data) => (data, None),
                        Err(e) => (vec![], Some(e)),
                    };
                    api::batch_read_blobs_response::Response {
                        digest: Some(d),
                        data: data.into(),
                        compressor: 0,
                        status: status(err),
                    }
                })
                .collect();
            Ok(api::BatchReadBlobsResponse { responses })
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&RwLock<Backend>) -> Result<T, Status> + Send + 'static,
    ) -> Result<Response<T>, Status> {
        self.start_work(work)?
            .await
            .map_err(|_| Status::internal("storage worker failed"))?
            .map(Response::new)
    }

    fn start_work<T: Send + 'static>(
        &self,
        work: impl FnOnce(&RwLock<Backend>) -> Result<T, Status> + Send + 'static,
    ) -> Result<tokio::task::JoinHandle<Result<T, Status>>, Status> {
        // Cancellation of the RPC must not free a slot while sync I/O is in progress.
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage busy"))?;
        let store = self.store.clone();
        Ok(tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work(&store)
        }))
    }
}

fn scope(instance: &str, function: i32, count: usize) -> Result<(), Status> {
    if !instance.is_empty() || !matches!(function, 0 | 1) {
        return Err(Status::invalid_argument(
            "expected default instance and SHA-256",
        ));
    }
    if count > ITEMS {
        return Err(Status::resource_exhausted("too many entries"));
    }
    Ok(())
}

fn parse(d: &api::Digest) -> Result<([u8; 32], u64), Status> {
    let size =
        u64::try_from(d.size_bytes).map_err(|_| Status::invalid_argument("invalid digest size"))?;
    Ok((parse_hash(&d.hash)?, size))
}

fn parse_hash(hash: &str) -> Result<[u8; 32], Status> {
    let bad = || Status::invalid_argument("invalid SHA-256 digest");
    let mut key = [0; 32];
    if hash.len() != 64 {
        return Err(bad());
    }
    for (byte, pair) in key.iter_mut().zip(hash.as_bytes().as_chunks::<2>().0) {
        let digit = |c| match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            _ => Err(bad()),
        };
        *byte = digit(pair[0])? * 16 + digit(pair[1])?;
    }
    Ok(key)
}

fn batch<'a>(digests: impl Iterator<Item = &'a api::Digest>) -> Result<(), Status> {
    let mut remaining = BATCH;
    for d in digests {
        if let Ok(n) = u64::try_from(d.size_bytes) {
            remaining = remaining
                .checked_sub(n)
                .ok_or_else(|| Status::invalid_argument("batch exceeds 3 MiB"))?;
        }
    }
    Ok(())
}

fn storage_error(e: std::io::Error) -> Status {
    use std::io::ErrorKind;
    match e.kind() {
        ErrorKind::StorageFull => Status::resource_exhausted("cache full"),
        ErrorKind::InvalidInput => Status::invalid_argument("invalid blob"),
        ErrorKind::InvalidData => Status::data_loss("corrupt blob"),
        _ => Status::internal("storage error"),
    }
}

fn status(err: Option<Status>) -> Option<rpc::Status> {
    err.map(|e| rpc::Status {
        code: e.code() as i32,
        message: e.message().to_owned(),
        details: vec![],
    })
}

#[tonic::async_trait]
impl ContentAddressableStorage for Cache {
    async fn get_chunk_mapping(
        &self,
        request: Request<api::GetChunkMappingRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<api::GetChunkMappingResponse>>, Status> {
        chunk_mapping::serve(self, request.into_inner()).await
    }

    async fn register_chunk_mapping(
        &self,
        request: Request<tonic::Streaming<api::RegisterChunkMappingRequest>>,
    ) -> Result<Response<api::RegisterChunkMappingResponse>, Status> {
        chunk_mapping::register(self, request.into_inner()).await
    }

    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, r.blob_digests.len())?;
        let budget = self.staging.clone();
        self.run(move |db| {
            let db = bytestream::view::read(db, budget.as_ref())?;
            // Keep singleton lookups on Store::contains. Open a shared view
            // only when a multi-item request reaches its first indexed digest.
            let indexed_limit = if r.blob_digests.len() > 1 {
                db.object_limit() as u64
            } else {
                0
            };
            let mut index: Option<forge_service::store::PresenceIndex<'_>> = None;
            let mut missing_blob_digests = vec![];
            for d in r.blob_digests {
                let (key, n) = parse(&d)?;
                let present = match &mut index {
                    Some(view) => view.contains(key, n),
                    slot if n != 0 && n <= indexed_limit => slot
                        .insert(db.presence_index().map_err(storage_error)?)
                        .contains(key, n),
                    _ => db.contains(key, n),
                }
                .map_err(storage_error)?;
                if !present {
                    missing_blob_digests.push(d);
                }
            }
            Ok(api::FindMissingBlobsResponse {
                missing_blob_digests,
            })
        })
        .await
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let result = self.read_batch(request).await;
        if let Some(metrics) = &self.metrics {
            metrics.observe(&result);
        }
        result
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, r.requests.len())?;
        batch(r.requests.iter().filter_map(|item| item.digest.as_ref()))?;
        let updates = self.updates.clone();
        // A multi-item call stays on its ordered batch path even if only
        // one item survives protocol validation.
        let singleton = r.requests.len() == 1;
        let standard_store = self.standard_store;
        // Cancellation can prevent admission until the durable group starts.
        let (cancelled, _guard) = tokio::sync::oneshot::channel::<()>();
        self.run(move |db| {
            let mut responses = Vec::with_capacity(r.requests.len());
            let mut positions = Vec::new();
            let mut items = Vec::new();
            for (index, item) in r.requests.into_iter().enumerate() {
                let d = item.digest.unwrap_or_default();
                let result = parse(&d).and_then(|(key, n)| {
                    if item.compressor != 0 || n != item.data.len() as u64 {
                        return Err(Status::invalid_argument(
                            "expected uncompressed blob of declared size",
                        ));
                    }
                    items.push(BatchInput::new(key, item.data));
                    positions.push(index);
                    Ok(())
                });
                responses.push(api::batch_update_blobs_response::Response {
                    digest: Some(d),
                    status: status(result.err()),
                });
            }
            if !items.is_empty() {
                if standard_store && !cancelled.is_closed() {
                    for item in &mut items {
                        item.prevalidate();
                    }
                }
                let outcomes = if singleton {
                    updates.submit_singleton_batch(db, items, cancelled)?
                } else {
                    updates.submit(db, items, cancelled)?
                };
                for (position, result) in positions.into_iter().zip(outcomes) {
                    responses[position].status = status(result.err().map(storage_error));
                }
            }
            Ok(api::BatchUpdateBlobsResponse { responses })
        })
        .await
    }
}

#[tonic::async_trait]
impl Capabilities for Cache {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        scope(&request.get_ref().instance_name, 0, 0)?;
        let mut reply = capabilities();
        if self.cas_only
            && let Some(updates) = reply
                .cache_capabilities
                .as_mut()
                .and_then(|cas| cas.action_cache_update_capabilities.as_mut())
        {
            updates.update_enabled = false;
        }
        if self.chunk_mapping {
            reply.high_api_version = Some(SemVer {
                major: 2,
                minor: 13,
                ..Default::default()
            });
            // In v2.12 the same bit promises the obsolete SplitBlob RPC.
            reply.low_api_version.clone_from(&reply.high_api_version);
            if let Some(cas) = reply.cache_capabilities.as_mut() {
                cas.split_blob_support = true;
                cas.splice_blob_support = true;
            }
        }
        if self.staging.is_some()
            && let Some(cas) = reply.cache_capabilities.as_mut()
        {
            cas.max_cas_blob_size_bytes = forge_service::store::LARGE_OBJECT_LIMIT as i64;
        }
        Ok(Response::new(reply))
    }
}

fn capabilities() -> api::ServerCapabilities {
    api::ServerCapabilities {
        low_api_version: Some(SemVer {
            major: 2,
            ..Default::default()
        }),
        high_api_version: Some(SemVer {
            major: 2,
            minor: 2,
            ..Default::default()
        }),
        cache_capabilities: Some(api::CacheCapabilities {
            digest_functions: vec![1],
            action_cache_update_capabilities: Some(api::ActionCacheUpdateCapabilities {
                update_enabled: true,
            }),
            max_batch_total_size_bytes: BATCH as i64,
            max_cas_blob_size_bytes: forge_service::store::OBJECT_LIMIT as i64,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn limit(key: &str, default: u64) -> Result<u64, Box<dyn std::error::Error>> {
    match std::env::var(key) {
        Ok(value) => Ok(value.parse()?),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

fn open_store(dir: &str) -> Result<Store, Box<dyn std::error::Error>> {
    open_owner_store(dir, false, OwnerProfile::Standard, None)
}

fn open_local_store(dir: &str) -> Result<Store, Box<dyn std::error::Error>> {
    open_local_store_mode(dir, false)
}

fn open_local_store_mode(
    dir: &str,
    require_existing: bool,
) -> Result<Store, Box<dyn std::error::Error>> {
    let open = if require_existing {
        Store::open_existing
    } else {
        Store::open
    };
    Ok(open(
        Path::new(dir),
        limit("FORGE_MAX_BYTES", 1 << 30)?,
        limit("FORGE_MAX_OBJECTS", 65536)?,
        limit("FORGE_MAX_PARTS", 262144)?,
    )?)
}

fn require_existing_store() -> Result<bool, Box<dyn std::error::Error>> {
    match std::env::var_os("FORGE_REQUIRE_EXISTING_STORE").as_deref() {
        None => Ok(false),
        Some(value) if value == "0" => Ok(false),
        Some(value) if value == "1" => Ok(true),
        _ => Err("FORGE_REQUIRE_EXISTING_STORE must be 0 or 1".into()),
    }
}

fn cluster_dashboard() -> Result<bool, Box<dyn std::error::Error>> {
    match std::env::var_os("FORGE_CLUSTER_DASHBOARD").as_deref() {
        None => Ok(false),
        Some(value) if value == "0" => Ok(false),
        Some(value) if value == "1" => Ok(true),
        _ => Err("FORGE_CLUSTER_DASHBOARD must be 0 or 1".into()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OwnerProfile {
    Standard,
    Large,
    Mapping,
}

fn open_owner_store(
    dir: &str,
    require_existing: bool,
    profile: OwnerProfile,
    pins: Option<[std::fs::File; 2]>,
) -> Result<Store, Box<dyn std::error::Error>> {
    open_owner_store_with_member(dir, require_existing, profile, pins, None)
}

fn open_owner_store_with_member(
    dir: &str,
    require_existing: bool,
    profile: OwnerProfile,
    pins: Option<[std::fs::File; 2]>,
    expected_member: Option<[u8; 32]>,
) -> Result<Store, Box<dyn std::error::Error>> {
    if pins.is_some() && (!require_existing || profile == OwnerProfile::Mapping) {
        return Err(if profile == OwnerProfile::Large {
            "pinned large owner requires strict recovery"
        } else {
            "pinned owner requires strict standard recovery"
        }
        .into());
    }
    for name in ["placement.v1", "members.v1"] {
        match Path::new(dir).join(name).symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err("use cluster mode for an action directory".into()),
        }
    }
    let store = if let Some(files) = pins {
        #[cfg(target_os = "linux")]
        {
            let max_bytes = limit("FORGE_MAX_BYTES", 1 << 30)?;
            let max_objects = limit("FORGE_MAX_OBJECTS", 65536)?;
            let max_parts = limit("FORGE_MAX_PARTS", 262144)?;
            if profile == OwnerProfile::Large {
                Store::open_large_pinned(
                    Path::new(dir),
                    max_bytes,
                    max_objects,
                    max_parts,
                    files,
                    expected_member.ok_or("pinned large owner requires its existing identity")?,
                )?
            } else {
                Store::open_pinned(Path::new(dir), max_bytes, max_objects, max_parts, files)?
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            drop((files, expected_member));
            return Err("pinned owner requires Linux".into());
        }
    } else if profile != OwnerProfile::Standard {
        let open = if profile == OwnerProfile::Mapping {
            Store::open_mapping
        } else {
            Store::open_large
        };
        open(
            Path::new(dir),
            limit("FORGE_MAX_BYTES", 1 << 30)?,
            limit("FORGE_MAX_OBJECTS", 65536)?,
            limit("FORGE_MAX_PARTS", 262144)?,
            require_existing,
        )?
    } else {
        open_local_store_mode(dir, require_existing)?
    };
    // A partial restore can omit the files checked above. The action
    // database still carries its placement receipt and remains an authority.
    if store.placement_receipt()?.is_some() {
        return Err("use cluster mode for an action directory".into());
    }
    Ok(store)
}

fn chunk_mapping_enabled() -> Result<bool, Box<dyn std::error::Error>> {
    match std::env::var_os("FORGE_CHUNK_MAPPING").as_deref() {
        None => Ok(false),
        Some(v) if v == "0" => Ok(false),
        Some(v) if v == "1" => Ok(true),
        _ => Err("FORGE_CHUNK_MAPPING must be 0 or 1".into()),
    }
}

fn existing_store(dir: &str) -> Result<Store, Box<dyn std::error::Error>> {
    // Maintenance must never initialize a new store or infer the format
    // from the names left on disk after a failed publication.
    let profile = if chunk_mapping_enabled()? {
        if std::env::var_os("FORGE_LARGE_BLOBS").is_some_and(|v| v != "0") {
            return Err("FORGE_CHUNK_MAPPING requires a dedicated standard owner".into());
        }
        OwnerProfile::Mapping
    } else {
        OwnerProfile::Standard
    };
    open_owner_store(dir, true, profile, None)
}

const LARGE_REPAIR_VERIFY: &str = "FORGE_LARGE_REPAIR_VERIFY";

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if matches!(
        args.get(1).map(String::as_str),
        Some("pod-cycle-direct-authorize" | "pod-cycle-direct-init" | "pod-cycle-direct-owner")
    ) {
        #[cfg(target_os = "linux")]
        return cycle_owner::pod::run_direct(&args[1..]).await;
        #[cfg(not(target_os = "linux"))]
        return Err("local first-use owners require Linux".into());
    }
    if matches!(
        args.get(1).map(String::as_str),
        Some("pod-cycle-init" | "pod-cycle-owner")
    ) {
        #[cfg(target_os = "linux")]
        return cycle_owner::pod::run(&args[1..]).await;
        #[cfg(not(target_os = "linux"))]
        return Err("pod cycle owners require Linux".into());
    }
    if let Some(pin) = std::env::var_os("FORGE_LARGE_CYCLE_PIN") {
        #[cfg(target_os = "linux")]
        return cycle_owner::serve(&args, &pin).await;
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pin;
            return Err("large cycle owners require Linux".into());
        }
    }

    if std::env::var_os("FORGE_DISPOSABLE_HANDOFF").is_some()
        && !matches!(
            args.get(1).map(String::as_str),
            Some("disposable-router" | "disposable-edge" | "disposable-live-edge")
        )
    {
        return Err(
            "FORGE_DISPOSABLE_HANDOFF requires disposable-router or a disposable edge".into(),
        );
    }
    if !matches!(args.as_slice(), [_, command, _, _]
            if matches!(command.as_str(), "quorum-router" | "quorum-pool"))
        && !matches!(args.as_slice(), [_, command, _, _, _, _, _] if command == "quorum-pool-worker")
    {
        if std::env::var_os("FORGE_NEAR_OWNER_IDS").is_some() {
            return Err("FORGE_NEAR_OWNER_IDS requires a local quorum router or pool".into());
        }
        if std::env::var_os("FORGE_LARGE_ACTION_ACKS").is_some() {
            return Err("FORGE_LARGE_ACTION_ACKS requires a local quorum router or pool".into());
        }
        if std::env::var_os(LARGE_REPAIR_VERIFY).is_some() {
            return Err("FORGE_LARGE_REPAIR_VERIFY requires a local quorum router or pool".into());
        }
    }
    if args.get(1).is_some_and(|command| command == "team-copy") {
        #[cfg(target_os = "linux")]
        return team_copy::run(&args[2..]);
        #[cfg(not(target_os = "linux"))]
        return Err("team-copy requires Linux".into());
    }
    if matches!(args.as_slice(), [_, cmd, ..] if cmd == "prepare-member") {
        let (dir, mode) = match args.as_slice() {
            [_, _, dir] if !dir.starts_with("--") => (dir, None),
            [_, _, flag, dir]
                if matches!(flag.as_str(), "--large" | "--disposable" | "--large-cycle")
                    && !dir.starts_with("--") =>
            {
                (dir, Some(flag.as_str()))
            }
            _ => {
                return Err(
                    "usage: forge-service prepare-member [--large|--disposable|--large-cycle] DIR"
                        .into(),
                );
            }
        };
        #[cfg(target_os = "linux")]
        {
            if mode == Some("--large-cycle") {
                return cycle_owner::prepare(Path::new(dir));
            }
            if mode == Some("--large") {
                return prepare_member::run_large(dir);
            }
            if mode == Some("--disposable") {
                return prepare_member::run_disposable(dir);
            }
            return prepare_member::run(dir);
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (dir, mode);
            return Err("prepare-member requires Linux".into());
        }
    }
    if args.get(1).is_some_and(|value| value == "explain") {
        let report = explain::run(&args[2..])?;
        std::io::Write::write_all(&mut std::io::stdout().lock(), report.as_bytes())?;
        return Ok(());
    }
    if args.get(1).is_some_and(|command| command == "economics") {
        let runtime_settings = std::env::vars_os().any(|(name, _)| {
            name.as_encoded_bytes()
                .get(..b"FORGE_".len())
                .is_some_and(|prefix| {
                    if cfg!(windows) {
                        prefix.eq_ignore_ascii_case(b"FORGE_")
                    } else {
                        prefix == b"FORGE_"
                    }
                })
        });
        if runtime_settings {
            return Err("economics requires all FORGE_ settings to be unset".into());
        }
        return economics::run(&args[2..]).map_err(Into::into);
    }
    if std::env::var_os("FORGE_CLUSTER_SPOOL_DIR").is_some() {
        let accepts_spool = match args.as_slice() {
            #[cfg(all(feature = "guest-lab", target_os = "linux"))]
            [_, cmd, flag, ..] if flag == "--large" && guest_large::coordinator_spool(cmd) => true,
            [_, cmd, _, _, _, ..] if cmd == "cluster" => true,
            [_, cmd, _, _] if matches!(cmd.as_str(), "quorum-router" | "quorum-pool") => true,
            [_, cmd, _, _, _, _] if cmd == "quorum-grow" => true,
            [_, cmd, _, _, _, _, _]
                if matches!(
                    cmd.as_str(),
                    "quorum-pool-worker" | "quorum-resume" | "quorum-replace" | "quorum-rebuild"
                ) =>
            {
                true
            }
            [_, cmd, _, _, _, _, _] if cmd == "local-cluster" => true,
            [_, cmd, _, role, _, _, _] if cmd == "local-cluster-child" && role == "router" => true,
            _ => false,
        };
        if !accepts_spool {
            return Err("FORGE_CLUSTER_SPOOL_DIR requires cluster, local-cluster, a large quorum router or a large quorum copy worker".into());
        }
    }
    let directory_outputs = match std::env::var_os("FORGE_DIRECTORY_OUTPUTS").as_deref() {
        None => false,
        Some(value) if value == "0" => false,
        Some(value) if value == "1" => true,
        _ => return Err("FORGE_DIRECTORY_OUTPUTS must be 0 or 1".into()),
    };
    if directory_outputs
        && std::env::var_os("FORGE_CHUNK_MAPPING").as_deref() == Some(std::ffi::OsStr::new("1"))
    {
        return Err(
            "FORGE_CHUNK_MAPPING and FORGE_DIRECTORY_OUTPUTS require separate owners".into(),
        );
    }
    actions::configure_directory_outputs(directory_outputs);
    #[cfg(target_os = "linux")]
    match args.as_slice() {
        [_, cmd, dir, port, a, b, c] if cmd == "local-cluster" => {
            return match local_cluster::run(dir, [port, a, b, c]).await {
                Ok(()) => Ok(()),
                Err(error) => local_cluster::fail(error),
            };
        }
        [_, cmd, ..] if cmd == "local-cluster" => {
            return Err(
                "usage: forge-service local-cluster DIR PORT OWNER_PORT1 OWNER_PORT2 OWNER_PORT3"
                    .into(),
            );
        }
        [_, cmd, parent, rest @ ..] if cmd == "local-cluster-child" => {
            return local_cluster::child(parent, rest).await;
        }
        [_, cmd] if cmd == "local-cluster-child" => {
            return Err("invalid internal local-cluster role".into());
        }
        _ => {}
    }
    if cluster_dashboard()? {
        if !(matches!(args.as_slice(), [_, cmd, _, _, ..] if cmd == "cluster")
            || matches!(args.as_slice(), [_, cmd, _, _] if cmd == "cluster-current"))
        {
            return Err("FORGE_CLUSTER_DASHBOARD=1 requires cluster or cluster-current".into());
        }
        if !std::env::var("FORGE_INVENTORY_PORT").is_ok_and(|port| port.parse::<u16>().is_ok()) {
            return Err("FORGE_CLUSTER_DASHBOARD=1 requires FORGE_INVENTORY_PORT (0–65535)".into());
        }
    }
    #[cfg(feature = "guest-lab")]
    let args = {
        let mut args = args;
        if args.get(1).is_some_and(|verb| {
            matches!(
                verb.as_str(),
                "guest-quorum-status"
                    | "guest-quorum-health"
                    | "guest-quorum-prepare"
                    | "guest-quorum-grow"
                    | "guest-quorum-abort"
                    | "guest-quorum-resume"
            )
        }) {
            // Use the same mutation parser and catalog fences as loopback.
            if args.get(2).is_some_and(|flag| flag == "--large") {
                #[cfg(not(target_os = "linux"))]
                return Err("the large guest lab requires Linux".into());
                #[cfg(target_os = "linux")]
                {
                    guest_large::large_catalog(&args[1], &args[3..])?;
                    args.remove(2);
                }
            } else {
                if args[2..].iter().any(|arg| arg == "--large") {
                    return Err("invalid guest command".into());
                }
                guest::router(false);
            }
            args[1].drain(.."guest-".len());
        }
        args
    };
    #[cfg(feature = "guest-lab")]
    match args.as_slice() {
        #[cfg(target_os = "linux")]
        [_, cmd, flag, file] if cmd == "guest-quorum-init" && flag == "--large" => {
            guest_large::large_catalog(cmd, &args[3..])?;
            return frontend::cluster::quorum_init(
                file,
                "19201,19202,19203",
                &guest::layout(&[])?,
                frontend::cluster::CatalogProfile::Large,
            )
            .await;
        }
        #[cfg(target_os = "linux")]
        [_, cmd, flag, dir, port] if cmd == "guest-owner" && flag == "--large" => {
            guest_large::large_owner(dir, port)?;
            return serve_owner_profile(dir, port, true, true, None).await;
        }
        // The explicit large forms above own this selector. In particular,
        // a missing argument must not reinterpret it as a standard store path.
        [_, cmd, rest @ ..]
            if cmd.starts_with("guest-") && rest.iter().any(|arg| arg == "--large") =>
        {
            return Err("invalid guest command".into());
        }
        [_, cmd, file] if cmd == "guest-quorum-init" => {
            guest::router(false);
            return frontend::cluster::quorum_init(
                file,
                "19201,19202,19203",
                &guest::layout(&[])?,
                frontend::cluster::CatalogProfile::Standard,
            )
            .await;
        }
        [_, cmd, file, port] if cmd == "guest-quorum-router" => {
            guest::router(false);
            return frontend::cluster::quorum_router(file, port.parse()?).await;
        }
        #[cfg(target_os = "linux")]
        [_, cmd, file, port] if cmd == "guest-quorum-pool" && port == "19000" => {
            guest::router(false);
            return match frontend::cluster::quorum_pool(file, port).await {
                Ok(()) => Ok(()),
                Err(error) => frontend::cluster::quorum_pool_fail(error),
            };
        }
        #[cfg(target_os = "linux")]
        [_, cmd, parent, file, port, inode, pin]
            if cmd == "guest-quorum-pool-worker" && port == "19000" =>
        {
            guest::router(false);
            return frontend::cluster::quorum_pool_worker(parent, file, port, inode, pin).await;
        }
        [_, cmd, dir, port] if cmd == "guest-owner" => {
            return serve_owner(dir, port, true, None).await;
        }
        [_, cmd, dir] if cmd == "guest-health" => {
            guest::router(false);
            return frontend::cluster::health(dir).await;
        }
        [_, cmd, dir, count @ ..] if cmd == "guest-router" => {
            let groups = guest::layout(count)?;
            guest::router(false);
            return frontend::cluster::run(dir, 19000, &groups).await;
        }
        [_, cmd, ..] if cmd.starts_with("guest-") => return Err("invalid guest command".into()),
        _ => {}
    };
    if matches!(args.as_slice(), [_, command] if command == "check") {
        return probe::check((std::net::Ipv4Addr::LOCALHOST, 9092).into()).await;
    }
    match args.as_slice() {
        [_, cmd, dir, weight, triple, budget, a, b, c] if cmd == "prefill" => {
            return frontend::cluster::prefill(
                dir,
                weight.parse()?,
                triple,
                budget.parse()?,
                [a, b, c],
            )
            .await;
        }
        [_, cmd, dir, operation, generation, attempt, port, candidate] if cmd == "replace-live" => {
            return frontend::cluster::replace_live(
                dir,
                operation,
                generation.parse()?,
                attempt.parse()?,
                port.parse()?,
                candidate,
            )
            .await;
        }
        [_, cmd, dir, generation, weight, triple] if cmd == "grow-live" => {
            return frontend::cluster::grow_live(dir, generation.parse()?, weight.parse()?, triple)
                .await;
        }
        [_, cmd, dir, weight, triple, paths @ ..] if cmd == "grow" || cmd == "finish-growth" => {
            return frontend::cluster::grow(
                dir,
                weight.parse()?,
                triple,
                paths,
                cmd == "finish-growth",
            );
        }
        [_, cmd, dir, generation, group, budget, cursor] if cmd == "reconcile" => {
            return frontend::cluster::reconcile(
                dir,
                generation.parse()?,
                group.parse()?,
                budget.parse()?,
                cursor,
            )
            .await;
        }
        [_, cmd, dir, generation, group, budget, cursor] if cmd == "scrub" => {
            return frontend::cluster::scrub(
                dir,
                generation.parse()?,
                group.parse()?,
                budget.parse()?,
                cursor,
            )
            .await;
        }
        [_, cmd, dir] if cmd == "inspect-cluster" => return frontend::cluster::inspect(dir),
        [
            _,
            cmd,
            mode,
            dir,
            generation,
            port,
            budget,
            cursor,
            paths @ ..,
        ] if cmd == "reclaim" && matches!(mode.as_str(), "preview" | "apply") => {
            return frontend::cluster::reclaim(
                dir,
                generation.parse()?,
                port.parse()?,
                (budget.parse()?, None),
                cursor,
                paths,
                mode == "apply",
            );
        }
        [
            _,
            cmd,
            mode,
            dir,
            generation,
            port,
            budget,
            pages,
            cursor,
            paths @ ..,
        ] if cmd == "reclaim-batch" && matches!(mode.as_str(), "preview" | "apply") => {
            return frontend::cluster::reclaim(
                dir,
                generation.parse()?,
                port.parse()?,
                (budget.parse()?, Some(pages.parse()?)),
                cursor,
                paths,
                mode == "apply",
            );
        }
        [_, cmd, rest @ ..]
            if matches!(
                cmd.as_str(),
                "disposable-init"
                    | "disposable-router"
                    | "disposable-capacity"
                    | "disposable-replace"
                    | "disposable-layout"
                    | "disposable-large-layout"
                    | "disposable-turnover-layout"
                    | "disposable-owner"
                    | "disposable-bind"
                    | "disposable-actions"
                    | "disposable-edge"
                    | "disposable-edge-capacity"
                    | "disposable-live-init"
                    | "disposable-live-id"
                    | "disposable-live-bind"
                    | "disposable-live-verify"
                    | "disposable-live-edge"
                    | "disposable-live-replace"
                    | "disposable-live-prepare"
                    | "disposable-live-activate"
                    | "disposable-live-status"
                    | "disposable-live-forecast"
                    | "disposable-live-check-destinations"
                    | "disposable-live-capacity"
            ) =>
        {
            return frontend::cluster::disposable::command(cmd, rest).await;
        }
        [_, cmd, dir] if cmd == "cluster-health" => return frontend::cluster::health(dir).await,
        [_, cmd, dir] if cmd == "cluster-capacity" => {
            return frontend::cluster::capacity(dir).await;
        }
        [_, cmd, ..] if cmd == "cluster-capacity" => {
            return Err("usage: forge-service cluster-capacity ACTION_DIR".into());
        }
        [_, cmd, dir] if cmd == "repair-status" => {
            return frontend::cluster::repair_status(dir).await;
        }
        [_, cmd, dir, weight] if cmd == "plan-growth" => {
            return frontend::cluster::plan(dir, weight.parse()?);
        }
        [_, cmd, dir, weight, group, max_rows, cursor] if cmd == "estimate-growth" => {
            return frontend::cluster::estimate(
                dir,
                weight.parse()?,
                group.parse()?,
                max_rows.parse()?,
                cursor,
            )
            .await;
        }
        [
            _,
            cmd,
            dir,
            authority,
            generation,
            missing,
            max_rows,
            cursor,
        ] if cmd == "replacement-preflight" => {
            return frontend::cluster::replacement_preflight(
                dir,
                authority.parse()?,
                generation.parse()?,
                missing.parse()?,
                max_rows.parse()?,
                cursor,
            )
            .await;
        }
        [_, cmd, ..] if cmd == "replacement-preflight" => {
            return Err("usage: forge-service replacement-preflight ACTION_DIR AUTHORITY_PORT GENERATION MISSING_PORT MAX_ROWS CURSOR".into());
        }
        [_, cmd, dir] if cmd == "enroll" => return frontend::cluster::enroll(dir).await,
        [_, cmd, dir, port, a, b, target] if cmd == "rebuild" => {
            return frontend::cluster::rebuild(dir, port.parse()?, [a, b], target);
        }
        [_, cmd, dir, hash, size] if cmd == "repair" => {
            let count =
                frontend::cluster::repair_one(dir, parse_hash(hash)?, size.parse()?).await?;
            println!("repaired={count}");
            return Ok(());
        }
        [_, cmd, dir, port, authority] if cmd == "cluster-live-edge" => {
            return frontend::cluster::follow(dir, port.parse()?, authority.parse()?).await;
        }
        [_, cmd, dir, port, authority] if cmd == "cluster-edge" => {
            return frontend::cluster::edge(dir, port.parse()?, authority.parse()?).await;
        }
        [_, cmd, file, endpoints, groups @ ..]
            if matches!(
                cmd.as_str(),
                "quorum-init" | "quorum-init-large" | "quorum-init-striped"
            ) =>
        {
            return frontend::cluster::quorum_init(
                file,
                endpoints,
                groups,
                match cmd.as_str() {
                    "quorum-init-large" => frontend::cluster::CatalogProfile::Large,
                    "quorum-init-striped" => frontend::cluster::CatalogProfile::Striped,
                    _ => frontend::cluster::CatalogProfile::Standard,
                },
            )
            .await;
        }
        [_, cmd, file, generation, weight, triple]
            if matches!(cmd.as_str(), "quorum-prepare" | "quorum-grow") =>
        {
            return frontend::cluster::quorum_grow(
                file,
                generation.parse()?,
                weight.parse()?,
                triple,
                if cmd == "quorum-prepare" {
                    frontend::cluster::QuorumOperation::Prepare
                } else {
                    frontend::cluster::QuorumOperation::Grow
                },
            )
            .await;
        }
        [_, cmd, tail @ ..] if cmd == "quorum-action-pressure" => {
            return frontend::cluster::quorum_action_pressure(tail).await;
        }
        [_, cmd, tail @ ..] if cmd == "quorum-large-turnover" => {
            return frontend::cluster::quorum_large_turnover(tail).await;
        }
        [_, cmd, tail @ ..] if cmd == "quorum-large-sweep" => {
            return frontend::cluster::quorum_large_sweep(tail).await;
        }
        [_, cmd, tail @ ..] if cmd == "quorum-turnover" || cmd == "quorum-sweep" => {
            return frontend::cluster::quorum_turnover(cmd == "quorum-sweep", tail).await;
        }
        [_, cmd, tail @ ..] if cmd == "quorum-reclaim" => {
            return frontend::cluster::quorum_reclaim(tail).await;
        }
        [_, cmd, file, generation, port, old, new] if cmd == "quorum-replace" => {
            return frontend::cluster::quorum_replace(
                file,
                generation.parse()?,
                port.parse()?,
                parse_hash(old)?,
                parse_hash(new)?,
            )
            .await;
        }
        [_, cmd, file, generation, port, new, revision] if cmd == "quorum-rebuild" => {
            return frontend::cluster::quorum_rebuild(
                file,
                generation.parse()?,
                port.parse()?,
                parse_hash(new)?,
                revision.parse()?,
            )
            .await;
        }
        [_, cmd, file] if cmd == "quorum-status" => {
            return frontend::cluster::quorum_status(file).await;
        }
        [_, cmd, file] if cmd == "quorum-health" => {
            return frontend::cluster::quorum_health(file).await;
        }
        [_, cmd, file] if cmd == "quorum-capacity" => {
            return frontend::cluster::quorum_capacity(file).await;
        }
        [_, cmd, file] if cmd == "quorum-summary" => {
            return frontend::cluster::quorum_summary(file).await;
        }
        [_, cmd, file, hash, size, revision] if cmd == "quorum-retire-action" => {
            let key = parse_hash(hash)?;
            let size = size
                .parse::<i64>()
                .ok()
                .and_then(|v| u64::try_from(v).ok())
                .ok_or("expected a nonnegative action digest size")?;
            let revision = revision
                .parse::<i64>()
                .ok()
                .filter(|&v| v > 0)
                .ok_or("expected a positive action revision")?;
            return frontend::cluster::quorum_retire_action(file, key, size, revision).await;
        }
        [_, cmd, file, kind, limit, cursor] if cmd == "quorum-inventory" => {
            return frontend::cluster::quorum_inventory(file, kind, limit, cursor).await;
        }
        [_, cmd, file, generation, weight, triple, revision]
            if matches!(cmd.as_str(), "quorum-abort" | "quorum-resume") =>
        {
            let revision = revision.parse::<i64>().ok().filter(|&v| v > 0).ok_or(
                if cmd == "quorum-abort" {
                    "expected a positive prepare revision"
                } else {
                    "expected a positive worker revision"
                },
            )?;
            let operation = if cmd == "quorum-abort" {
                frontend::cluster::QuorumOperation::Abort(revision)
            } else {
                frontend::cluster::QuorumOperation::Resume(revision)
            };
            return frontend::cluster::quorum_grow(
                file,
                generation.parse()?,
                weight.parse()?,
                triple,
                operation,
            )
            .await;
        }
        #[cfg(target_os = "linux")]
        [_, cmd, file, port] if cmd == "quorum-pool" => {
            let result = frontend::cluster::quorum_pool(file, port).await;
            return match result {
                Ok(()) => Ok(()),
                Err(error) => frontend::cluster::quorum_pool_fail(error),
            };
        }
        #[cfg(target_os = "linux")]
        [_, cmd, parent, file, port, inode, pin] if cmd == "quorum-pool-worker" => {
            return frontend::cluster::quorum_pool_worker(parent, file, port, inode, pin).await;
        }
        [_, cmd, ..] if matches!(cmd.as_str(), "quorum-pool" | "quorum-pool-worker") => {
            return Err("usage on Linux: forge-service quorum-pool CONFIG PORT".into());
        }
        [_, cmd, file, port] if cmd == "quorum-router" => {
            return frontend::cluster::quorum_router(file, port.parse()?).await;
        }
        // Reserve quorum verbs before the standalone DIR PORT fallback.
        // An omitted configuration must never start a different kind of node.
        [_, cmd, ..]
            if matches!(
                cmd.as_str(),
                "quorum-router"
                    | "quorum-init"
                    | "quorum-init-large"
                    | "quorum-init-striped"
                    | "quorum-prepare"
                    | "quorum-grow"
                    | "quorum-replace"
                    | "quorum-rebuild"
                    | "quorum-status"
                    | "quorum-health"
                    | "quorum-capacity"
                    | "quorum-summary"
                    | "quorum-inventory"
                    | "quorum-retire-action"
                    | "quorum-abort"
                    | "quorum-resume"
            ) =>
        {
            return Err(format!("missing or invalid {cmd} arguments").into());
        }
        #[cfg(not(feature = "guest-lab"))]
        [_, cmd, ..]
            if matches!(
                cmd.as_str(),
                "guest-quorum-pool" | "guest-quorum-pool-worker"
            ) =>
        {
            return Err("guest-quorum-pool requires the Linux guest-lab build".into());
        }
        #[cfg(not(feature = "guest-lab"))]
        [_, cmd, ..] if cmd == "guest-quorum-health" => {
            return Err("guest-quorum-health requires the guest-lab feature".into());
        }
        [_, cmd, dir, port] if cmd == "cluster-current" => {
            return frontend::cluster::current(dir, port.parse()?).await;
        }
        [_, cmd, dir, port, shards @ ..] if cmd == "cluster" => {
            return frontend::cluster::run(dir, port.parse()?, shards).await;
        }
        [_, cmd, owner, port] if cmd == "frontend" => {
            return frontend::run(owner.parse()?, port.parse()?).await;
        }
        [_, cmd, op, dir] if cmd == "maintenance" && op == "compact" => {
            let (moved, reclaimed) = existing_store(dir)?.compact()?;
            println!("moved_bytes={moved} reclaimed_bytes={reclaimed}");
            return Ok(());
        }
        [_, cmd, op, dir] if cmd == "maintenance" && op == "trim" => {
            let reclaimed = existing_store(dir)?.trim()?;
            println!("reclaimed_bytes={reclaimed}");
            return Ok(());
        }
        [_, cmd, op, dir, hash]
            if cmd == "maintenance" && matches!(op.as_str(), "preview" | "evict") =>
        {
            let key = parse_hash(hash)?;
            let mut store = existing_store(dir)?;
            if op == "preview" {
                match store.preview_eviction(key, actions::stored_dependencies)? {
                    None => println!("found=0"),
                    Some(plan) => println!(
                        concat!(
                            "found=1 parts={} exclusive_chunks={} exclusive_bytes={} ",
                            "invalidations={} action_bytes={} reclaimable_bytes={}"
                        ),
                        plan.parts,
                        plan.exclusive_chunks,
                        plan.exclusive_bytes,
                        plan.invalidations,
                        plan.action_bytes,
                        plan.reclaimable_bytes,
                    ),
                }
                return Ok(());
            }
            match store.evict(key, actions::stored_dependencies)? {
                Some((invalidations, reclaimed)) => println!(
                    "evicted=1 invalidations={} reclaimed_bytes={}",
                    invalidations, reclaimed
                ),
                None => println!("evicted=0 invalidations=0 reclaimed_bytes=0"),
            }
            return Ok(());
        }
        _ => {}
    }
    let [_, dir, port] = args.as_slice() else {
        let guest_health = if cfg!(feature = "guest-lab") {
            " | guest-quorum-health CONFIG"
        } else {
            ""
        };
        return Err(format!("usage: forge-service DIR PORT | explain BEFORE.json AFTER.json | explain --output SHA256 SIZE BEFORE.json AFTER.json | explain --weighted REFERENCE.json CANDIDATE.json | explain --weighted-compare REFERENCE.json BASELINE.json CANDIDATE.json [--html] | economics PATH [--json|--html] | economics compare BASELINE CANDIDATE [--json|--html] | team-copy capture SOURCE NEW_COPY | team-copy verify SOURCE EXPECTED | team-copy restore SOURCE EXPECTED NEW_ROOT | local-cluster DIR PORT OWNER_PORT1 OWNER_PORT2 OWNER_PORT3 | frontend OWNER_PORT PORT | disposable-init ACTION_DIR OWNER_PORT... | disposable-router ACTION_DIR PORT | disposable-capacity ACTION_DIR [--require-writable] | disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN | disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS | disposable-bind FILE PORT ACTION_DIR | disposable-actions FILE PORT ACTION_DIR [--turnover MAX_ACTIONS MAX_BYTES] | disposable-edge FILE PORT [--spool DIR] | disposable-edge-capacity FILE [--require-writable] | disposable-live-init FILE ROOT | disposable-live-init FILE ROOT --fleet COUNT | disposable-live-init FILE ROOT --rolling COUNT | disposable-live-replace FILE ROOT HEAD SLOT OLD_PIN PORT=PIN REPORT... | disposable-live-prepare FILE ROOT HEAD ADDITIONS REPORT... | disposable-live-id FILE ROOT | disposable-live-bind FILE ROOT ROOT_IDS | disposable-live-edge FILE ROOT PORT [--fleet FLEET_SHA256] [--spool DIR] | disposable-live-prepare FILE ROOT PORT=PIN[,PORT=PIN...] | disposable-live-activate FILE ROOT STAGE_SHA256 | disposable-live-activate FILE ROOT STAGE_SHA256 RECEIPT... | disposable-live-verify FILE ROOT STAGE_SHA256 RECEIPT... | disposable-live-status FILE ROOT [--roster] | disposable-live-check-destinations FILE ROOT HEAD ADDITIONS | disposable-live-forecast FILE HEAD WIDTHS ROOT ROOT [ROOT ...] | disposable-live-capacity FILE ROOT [--require-writable] | disposable-live-capacity FILE ROOT --page HEAD START_SLOT | cluster ACTION_DIR PORT P1,P2,P3 ... | quorum-init CONFIG E1,E2,E3 P1,P2,P3 ... | quorum-init-striped CONFIG E1,E2,E3 P1,P2,P3 ... | quorum-init-large CONFIG E1,E2,E3 P1,P2,P3 ... | quorum-router CONFIG PORT | quorum-pool CONFIG PORT | quorum-prepare CONFIG GENERATION WEIGHT P1,P2,P3 | quorum-grow CONFIG GENERATION WEIGHT P1,P2,P3 | quorum-replace CONFIG GENERATION PORT OLD_PIN NEW_PIN | quorum-rebuild CONFIG GENERATION PORT NEW_PIN WORKER_REVISION | quorum-reclaim preview/apply CONFIG GENERATION SOURCE_PORT SOURCE_PIN MAX_VICTIMS MAX_PAGES CURSOR OWNER_DIR | quorum-turnover candidates CONFIG LIMIT | quorum-turnover plan CONFIG LIMIT | quorum-turnover enable/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...] | quorum-turnover protect CONFIG GENERATION REVISION | quorum-large-turnover candidates/plan CONFIG LIMIT | quorum-large-turnover protect/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...] | quorum-sweep CONFIG GENERATION REVISION PORT DIRECTORY HASH SIZE ... | quorum-large-sweep CONFIG GENERATION REVISION PORT DIRECTORY HASH SIZE ... | quorum-status CONFIG | quorum-health CONFIG | quorum-capacity CONFIG | quorum-summary CONFIG | quorum-inventory CONFIG KIND LIMIT CURSOR | quorum-retire-action CONFIG HASH SIZE REVISION | quorum-action-pressure preview/once/watch CONFIG GENERATION PLACEMENT_REVISION | quorum-abort CONFIG GENERATION WEIGHT P1,P2,P3 REVISION | quorum-resume CONFIG GENERATION WEIGHT P1,P2,P3 WORKER_REVISION | cluster-current ACTION_DIR PORT | cluster-edge ACTION_DIR PORT AUTHORITY_PORT | cluster-live-edge ACTION_DIR PORT AUTHORITY_PORT | inspect-cluster ACTION_DIR | cluster-health ACTION_DIR | cluster-capacity ACTION_DIR | repair-status ACTION_DIR | plan-growth ACTION_DIR WEIGHT | estimate-growth ACTION_DIR WEIGHT GROUP MAX_ROWS CURSOR | prepare-member [--large|--disposable|--large-cycle] DIR | pod-cycle-direct-authorize CONTROL MEDIA POD_UID | pod-cycle-direct-init CONTROL MEDIA POD_UID | pod-cycle-direct-owner CONTROL MEDIA POD_UID PORT [--consume-authorized] | pod-cycle-init ROOT POD_UID | pod-cycle-owner ROOT POD_UID PIN PORT | replacement-preflight ACTION_DIR AUTHORITY_PORT GENERATION MISSING_PORT MAX_ROWS CURSOR | prefill ACTION_DIR WEIGHT P1,P2,P3 MAX_OBJECTS NEW1 NEW2 NEW3 | grow-live ACTION_DIR GENERATION WEIGHT P1,P2,P3 | replace-live ACTION_DIR OPERATION GENERATION ATTEMPT OWNER_PORT CANDIDATE | grow/finish-growth ACTION_DIR WEIGHT P1,P2,P3 OLD_DIRS... NEW1 NEW2 NEW3 | scrub ACTION_DIR GENERATION GROUP MAX_ROWS CURSOR | reconcile ACTION_DIR GENERATION GROUP MAX_ROWS CURSOR | reclaim preview/apply ACTION_DIR GENERATION SOURCE_PORT MAX_VICTIMS CURSOR OWNER_DIRS... | reclaim-batch preview/apply ACTION_DIR GENERATION SOURCE_PORT MAX_VICTIMS MAX_PAGES CURSOR OWNER_DIRS... | enroll ACTION_DIR | rebuild ACTION_DIR PORT SOURCE_A SOURCE_B EMPTY_DIR | repair ACTION_DIR SHA256 SIZE | check | maintenance preview DIR SHA256 | maintenance evict DIR SHA256 | maintenance trim DIR | maintenance compact DIR{guest_health}").into());
    };
    serve_owner(dir, port, false, None).await
}

async fn serve_owner(
    dir: &str,
    port: &str,
    guest_owner: bool,
    replacement: Option<([u8; 32], [std::fs::File; 2])>,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_owner_profile(dir, port, guest_owner, false, replacement).await
}

async fn serve_owner_profile(
    dir: &str,
    port: &str,
    guest_owner: bool,
    large_guest: bool,
    replacement: Option<([u8; 32], [std::fs::File; 2])>,
) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(not(feature = "guest-lab"))]
    debug_assert!(!guest_owner);
    use startup::Phase;
    let require_existing = require_existing_store()?;
    let mut startup =
        startup::Phases::new(std::env::var_os("FORGE_OWNER_STARTUP_PHASES").as_deref())?;
    let mut shutdown = shutdown::Shutdown::install()?;
    let port: u16 = port.parse()?;
    let inventory_port = std::env::var_os("FORGE_INVENTORY_PORT");
    let track = match limit("FORGE_TRACK_OWNERS", 0)? {
        0 => false,
        1 if inventory_port.is_some() => true,
        1 => return Err("FORGE_TRACK_OWNERS requires FORGE_INVENTORY_PORT".into()),
        _ => return Err("FORGE_TRACK_OWNERS must be 0 or 1".into()),
    };
    let policy = backend::policy(std::env::var_os("FORGE_RETENTION").as_deref())?;
    let local_verify = local_verification()?;
    if local_verify && policy.is_some() {
        return Err("local verification requires a standard owner".into());
    }
    let prefill = match limit("FORGE_PREFILL_SOURCE", 0)? {
        0 => false,
        1 if policy.is_none() => true,
        _ => return Err("prefill requires a standard owner and a value of 0 or 1".into()),
    };
    let reuse_gaps = match std::env::var_os("FORGE_REUSE_GAPS").as_deref() {
        None => false,
        Some(value) if value == "0" => false,
        Some(value) if value == "1" && require_existing && prefill && !guest_owner && replacement.is_none()
            && !track && !actions::directory_outputs_enabled() => true,
        Some(value) if value == "1" => return Err("FORGE_REUSE_GAPS requires a dedicated existing standard owner with FORGE_PREFILL_SOURCE=1".into()),
        _ => return Err("FORGE_REUSE_GAPS must be 0 or 1".into()),
    };
    let bind = std::net::Ipv4Addr::LOCALHOST;
    #[cfg(feature = "guest-lab")]
    let bind = if guest_owner {
        if policy.is_some() || inventory_port.is_some() {
            return Err("expected a standard guest owner".into());
        }
        guest::owner(port).ok_or("expected guest port 19101 through 19112")?
    } else {
        bind
    };
    let min_free_bytes = limit("FORGE_MIN_FREE_BYTES", 0)
        .map_err(|_| "FORGE_MIN_FREE_BYTES must be an unsigned byte count")?;
    let chunk_mapping = chunk_mapping_enabled()?;
    if chunk_mapping
        && (guest_owner
            || policy.is_some()
            || track
            || local_verify
            || prefill
            || replacement.is_some()
            || std::env::var_os("FORGE_LARGE_BLOBS").is_some_and(|value| value != "0"))
    {
        return Err("FORGE_CHUNK_MAPPING requires a dedicated standard owner".into());
    }
    let large_inventory = match std::env::var_os("FORGE_LARGE_INVENTORY").as_deref() {
        None => false,
        Some(v) if v == "0" => false,
        Some(v) if v == "1" => true,
        _ => return Err("FORGE_LARGE_INVENTORY must be 0 or 1".into()),
    };
    if large_inventory && !std::env::var_os("FORGE_LARGE_BLOBS").is_some_and(|value| value == "1") {
        return Err("FORGE_LARGE_INVENTORY=1 requires FORGE_LARGE_BLOBS=1".into());
    }
    // Refuse the wrong guest slot before touching its persistent owner
    // volume. A bound socket is not advertised until the store is ready.
    let large_guest_listener = if large_guest {
        let started = startup.point();
        let listener = TcpListener::bind((bind, port)).await?;
        startup.finish(Phase::GrpcBind, started);
        Some(listener)
    } else {
        None
    };
    let staging = match std::env::var_os("FORGE_LARGE_BLOBS").as_deref() {
        None => None,
        Some(v) if v == "0" => None,
        Some(v) if v == "1" => {
            if (guest_owner && !large_guest) || policy.is_some() || track || prefill {
                return Err("FORGE_LARGE_BLOBS requires a dedicated standard owner".into());
            }
            Some(bytestream::Budget::open_with_floor(
                Path::new(dir),
                min_free_bytes,
            )?)
        }
        _ => return Err("FORGE_LARGE_BLOBS must be 0 or 1".into()),
    };
    let profile = if chunk_mapping {
        OwnerProfile::Mapping
    } else if staging.is_some() {
        OwnerProfile::Large
    } else {
        OwnerProfile::Standard
    };
    let (expected_id, pins) = replacement.unzip();
    let mut store = startup.measure(Phase::VolumeOpen, || {
        open_owner_store_with_member(dir, require_existing, profile, pins, expected_id)
    })?;
    store.set_min_free_bytes(min_free_bytes);
    let replica = if policy.is_none() {
        Some(startup.measure(Phase::Identity, || {
            let id = if require_existing {
                store
                    .member_id()?
                    .ok_or("missing existing owner member identity")?
            } else {
                store.ensure_member_id()?
            };
            if expected_id.is_some_and(|expected| expected != id) {
                return Err("supervised owner identity changed on restart".into());
            }
            let member = incoming::member_header(&id);
            // The isolated guest cannot query its own peer-only listener.
            // Expose the identity loaded by strict reopen before readiness
            // so the lab can match it while the guest is still offline.
            #[cfg(all(target_os = "linux", feature = "guest-lab"))]
            if large_guest && require_existing {
                println!("GUEST_LARGE_PIN port={port} pin={}", member.to_str()?);
            }
            Ok::<_, Box<dyn std::error::Error>>(member)
        })?)
    } else {
        None
    };
    let (failed, failure) = tokio::sync::oneshot::channel();
    store.on_commit_failure(move || {
        let _ = failed.send(());
    });
    let fenced = Arc::new(tokio::sync::Notify::new());
    let store = if let Some(policy) = policy {
        if let Some(started) = startup.point() {
            let mut queue_start = started;
            let backend = Backend::retaining_after_audit(store, policy, fenced.clone(), || {
                startup.finish(Phase::OwnershipAudit, Some(started));
                queue_start = Instant::now();
            })?;
            startup.finish(Phase::RetentionPrepare, Some(queue_start));
            backend
        } else {
            Backend::retaining(store, policy, fenced.clone())?
        }
    } else {
        if reuse_gaps {
            startup.measure(Phase::OwnershipAudit, || store.enable_gap_reuse())?;
        } else if track {
            startup.measure(Phase::OwnershipAudit, || {
                store.enable_ownership_with_actions(actions::stored_dependencies)
            })?;
        } else if inventory_port.is_some() {
            startup.measure(Phase::InventoryScan, || store.enable_occupancy())?;
        }
        Backend::Standard(store)
    };
    if shutdown.requested().await {
        return Ok(());
    }
    let listener = if let Some(listener) = large_guest_listener {
        listener
    } else {
        let grpc_bind = startup.point();
        let listener = TcpListener::bind((bind, port)).await?;
        startup.finish(Phase::GrpcBind, grpc_bind);
        listener
    };
    let retention = match &store {
        Backend::Standard(_) => None,
        Backend::Retaining(db, _) => Some(db.monitor()),
    };
    let mut cache = Cache::new(store);
    // Keep the mapping volume identity for strict reopen without
    // advertising it to any standard or large replica placement.
    let replica = replica.filter(|_| !chunk_mapping);
    cache.chunk_mapping = chunk_mapping;
    cache.cas_only = reuse_gaps;
    let admission = incoming::AdmissionLayer::new(replica.clone());
    let admission = if staging.is_some() {
        admission.for_large_owner()
    } else {
        admission
    };
    cache.staging = staging;
    let address = listener.local_addr()?;
    if let Some(value) = inventory_port {
        let port = value
            .to_str()
            .ok_or("invalid inventory port")?
            .parse::<u16>()?;
        let inventory_bind = startup.point();
        let ui = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
        startup.finish(Phase::InventoryBind, inventory_bind);
        let dashboard = ui.local_addr()?;
        let metrics = Arc::new(metrics::BatchReads::default());
        cache.metrics = Some(metrics.clone());
        let uploads = Arc::new(metrics::Uploads::default());
        cache.updates = Arc::new(updates::Queue::observed(uploads.clone()));
        startup.emit();
        tokio::spawn(inventory::serve(
            ui,
            cache.store.clone(),
            metrics,
            uploads,
            retention,
            cache.flights.clone(),
        ));
        println!("{address} inventory={dashboard}");
    } else {
        startup.emit();
        println!("{address}");
    }
    let services = OwnerServices {
        catalog: if large_inventory {
            Some(migration::Catalog::new(
                cache.clone(),
                migration::Profile::Large,
            ))
        } else {
            prefill.then(|| migration::Catalog::new(cache.clone(), migration::Profile::Standard))
        },
        verifier: replica
            .as_ref()
            .filter(|_| local_verify)
            .map(|id| match profile {
                OwnerProfile::Large => local_verify::Verifier::new_large(cache.clone(), id.clone()),
                _ => local_verify::Verifier::new(cache.clone(), id.clone()),
            }),
    };
    let server = serve(shutdown, listener, cache, admission, Some(services));
    // A listening socket would keep passing TCP readiness on an unusable index.
    tokio::select! {
        result = server => result,
        _ = fenced.notified() => Err("retention state unavailable, restart required".into()),
        Ok(()) = failure => Err("uncertain index commit, restart required".into()),
    }
}

fn local_verification() -> Result<bool, Box<dyn std::error::Error>> {
    match limit("FORGE_LOCAL_VERIFY", 0)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err("FORGE_LOCAL_VERIFY must be 0 or 1".into()),
    }
}

#[derive(Default)]
struct OwnerServices {
    catalog: Option<migration::Catalog>,
    verifier: Option<local_verify::Verifier>,
}

async fn serve<T>(
    shutdown: shutdown::Shutdown,
    listener: TcpListener,
    cache: T,
    admission: incoming::AdmissionLayer,
    owner: Option<OwnerServices>,
) -> Result<(), Box<dyn std::error::Error>>
where
    T: ContentAddressableStorage
        + Capabilities
        + api::action_cache_server::ActionCache
        + wire::google::bytestream::byte_stream_server::ByteStream
        + Clone,
{
    let OwnerServices { catalog, verifier } = owner.unwrap_or_default();
    let mut routes = owner_routes(cache.clone());
    routes.add_service(
        api::action_cache_server::ActionCacheServer::new(cache).max_decoding_message_size(2 << 20),
    );
    if let Some(service) = verifier {
        routes.add_service(
            wire::forge::migration::v1::content_verifier_server::ContentVerifierServer::new(
                service,
            )
            .max_decoding_message_size(64)
            .max_encoding_message_size(64),
        );
    }
    if let Some(service) = catalog {
        routes.add_service(
            wire::forge::migration::v1::migration_server::MigrationServer::new(service)
                .max_decoding_message_size(64)
                .max_encoding_message_size(8192),
        );
    }
    serve_routes(shutdown, listener, routes.routes(), admission).await
}

fn owner_routes<T>(cache: T) -> tonic::service::RoutesBuilder
where
    T: ContentAddressableStorage
        + Capabilities
        + wire::google::bytestream::byte_stream_server::ByteStream
        + Clone,
{
    let mut routes = tonic::service::Routes::builder();
    routes
        .add_service(
            wire::google::bytestream::byte_stream_server::ByteStreamServer::new(cache.clone()),
        )
        .add_service(CapabilitiesServer::new(cache.clone()))
        .add_service(
            ContentAddressableStorageServer::new(cache)
                .max_decoding_message_size(4 << 20)
                .max_encoding_message_size(8 << 20),
        );
    routes
}

async fn serve_routes(
    shutdown: shutdown::Shutdown,
    listener: TcpListener,
    routes: tonic::service::Routes,
    admission: incoming::AdmissionLayer,
) -> Result<(), Box<dyn std::error::Error>> {
    let routes = Server::builder()
        .layer(admission)
        .layer(tower::util::MapRequestLayer::new(
            incoming::preserve_request_errors,
        ))
        .max_concurrent_streams(8)
        // A blocked upload must not consume the receive credit of another stream.
        .initial_stream_window_size(128 * 1024)
        .initial_connection_window_size(1024 * 1024)
        .concurrency_limit_per_connection(8)
        .timeout(RPC_TIMEOUT)
        .add_routes(routes);
    shutdown
        .run(|stop| {
            routes.serve_with_incoming_shutdown(incoming::bounded(listener), async {
                let _ = stop.await;
            })
        })
        .await
}
