//! Placement stays fixed across member replacement. A separate durable
//! snapshot lets live single-object repair share the same member fence.
use super::{
    Frontend, Ports, connect, connect_masked, layout, manifest, placement::Placement, read_layout,
};
use crate::{
    api,
    frontend::{CapabilitiesClient, completion, disconnected, owner_unavailable},
    incoming,
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use hyper::header::HeaderValue;
use rustix::fs::{Mode, OFlags, open};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    error::Error,
    fs::{self, File},
    io::{Read, Write},
    path::Path,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const FILE: &str = "members.v1";
const MAGIC: &[u8] = b"forge-members-v1\0";
const GROWN: &[u8] = b"forge-members-v2\0";
pub(super) const MAX_BYTES: usize = 1024;

async fn capabilities(peer: &Frontend) -> Result<tonic::Response<api::ServerCapabilities>> {
    let mut client = CapabilitiesClient::new(peer.unary_channel()?).max_decoding_message_size(4096);
    Ok(tokio::time::timeout(
        Duration::from_secs(3),
        client.get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??)
}

fn verify_large_member(
    pin: &HeaderValue,
    response: &tonic::Response<api::ServerCapabilities>,
) -> std::result::Result<(), &'static str> {
    if response.metadata().contains_key(incoming::REPLICA)
        || response.metadata().contains_key(incoming::CYCLE_REPLICA)
        || response
            .metadata()
            .contains_key(incoming::DISPOSABLE_REPLICA)
    {
        return Err("large owner advertises a conflicting standard identity");
    }
    let identities = response.metadata().get_all(incoming::LARGE_REPLICA);
    let mut identities = identities.iter();
    let identity = identities
        .next()
        .and_then(|id| HeaderValue::from_bytes(id.as_encoded_bytes()).ok())
        .ok_or("missing large owner identity")?;
    if incoming::large_member_pin(&identity) != pin || identities.next().is_some() {
        return Err("large owner identity mismatch");
    }
    if response
        .get_ref()
        .cache_capabilities
        .as_ref()
        .map(|cas| cas.max_cas_blob_size_bytes)
        != Some(LARGE_OBJECT_LIMIT as i64)
    {
        return Err("large owner must advertise the exact large CAS blob limit");
    }
    Ok(())
}

pub(super) async fn require_large_members(
    peers: &mut [[Frontend; 3]],
    require_existing: bool,
    local_verify: bool,
) -> Result<()> {
    if peers.is_empty() || peers.len() > super::placement::MAX_GROUPS {
        return Err("invalid large owner group count".into());
    }
    // Permit one missing endpoint in the entire persisted placement. This
    // affects startup admission only. Owner requests retain the typed pins
    // and the router still requires three acknowledgements for writes.
    let mut offline = false;
    for (position, peer) in peers.iter_mut().flatten().enumerate() {
        match require_large_member(peer).await {
            Ok(()) if local_verify => {
                // Every responding owner must prove support before this
                // authority serves or appends a group. Only the initial
                // capabilities probe may use the strict-reopen allowance.
                let empty = Sha256::digest([]).into();
                super::stream::check_peer(peer, empty, 0, true).await.map_err(|e| {
                    format!(
                        "large owner at position {} cannot verify content ({:?}). Check FORGE_LOCAL_VERIFY=1 on this owner",
                        position + 1, e.code()
                    )
                })?;
            }
            Ok(()) => {}
            Err(error) if require_existing && !offline && disconnected(&error) => offline = true,
            Err(error) => {
                return Err(format!("large owner at position {}: {error}", position + 1).into());
            }
        }
    }
    Ok(())
}

async fn require_large_member(peer: &mut Frontend) -> std::result::Result<(), tonic::Status> {
    // The probe uses the same profile-bound pin as future owner calls,
    // while the response must still advertise the exact persisted identity.
    let identity = peer
        .replica
        .take()
        .ok_or_else(|| tonic::Status::failed_precondition("owner is not pinned"))?;
    peer.replica = Some(incoming::large_member_pin(&identity));
    check_large_pin(peer).await
}

// Revalidate a live destination without replacing its typed request pin.
pub(super) async fn check_large_pin(peer: &Frontend) -> std::result::Result<(), tonic::Status> {
    let (pin, response) = pinned_capabilities(peer).await?;
    verify_large_member(pin, &response).map_err(tonic::Status::data_loss)
}

// A fresh turnover map gets one homogeneous storage contract. The
// operator, never this discovery reply, supplies the expected identity.
pub(super) async fn discover_cycle(peer: &Frontend) -> Result<bool> {
    let mut discovery = peer.clone();
    discovery.replica = None;
    let reply = large_capabilities(&discovery).await?;
    let headers = reply.metadata();
    if headers.contains_key(incoming::REPLICA) || headers.contains_key(incoming::LARGE_REPLICA) {
        return Err("expected a turnover owner".into());
    }
    match (
        headers.contains_key(incoming::CYCLE_REPLICA),
        headers.contains_key(incoming::DISPOSABLE_REPLICA),
    ) {
        (true, false) => Ok(true),
        (false, true) => Ok(false),
        _ => Err("missing or conflicting turnover profile".into()),
    }
}

pub(super) async fn check_cycle_pin(peer: &Frontend) -> std::result::Result<(), tonic::Status> {
    let (pin, response) = pinned_capabilities(peer).await?;
    let bad = || tonic::Status::data_loss("cycle owner identity or capabilities mismatch");
    let metadata = response.metadata();
    let mut ids = metadata.get_all(incoming::CYCLE_REPLICA).iter();
    let id = ids
        .next()
        .and_then(|v| HeaderValue::from_bytes(v.as_encoded_bytes()).ok())
        .ok_or_else(bad)?;
    let cache = response
        .get_ref()
        .cache_capabilities
        .as_ref()
        .ok_or_else(bad)?;
    if ids.next().is_some()
        || metadata.contains_key(incoming::REPLICA)
        || metadata.contains_key(incoming::LARGE_REPLICA)
        || metadata.contains_key(incoming::DISPOSABLE_REPLICA)
        || incoming::cycle_member_pin(&id) != *pin
        || cache.max_cas_blob_size_bytes != LARGE_OBJECT_LIMIT as i64
        || cache.max_batch_total_size_bytes != crate::BATCH as i64
        || !cache.digest_functions.contains(&1)
        || cache
            .action_cache_update_capabilities
            .as_ref()
            .is_none_or(|c| c.update_enabled)
    {
        return Err(bad());
    }
    Ok(())
}

pub(super) async fn check_disposable_pin(
    peer: &Frontend,
) -> std::result::Result<(), tonic::Status> {
    let (pin, response) = pinned_capabilities(peer).await?;
    let bad = || tonic::Status::data_loss("disposable CAS owner identity or blob limit mismatch");
    let metadata = response.metadata();
    let mut ids = metadata.get_all(incoming::DISPOSABLE_REPLICA).iter();
    let id = ids
        .next()
        .and_then(|value| HeaderValue::from_bytes(value.as_encoded_bytes()).ok())
        .ok_or_else(bad)?;
    if ids.next().is_some()
        || metadata.contains_key(incoming::REPLICA)
        || metadata.contains_key(incoming::LARGE_REPLICA)
        || metadata.contains_key(incoming::CYCLE_REPLICA)
        || incoming::disposable_member_pin(&id) != *pin
        || response
            .get_ref()
            .cache_capabilities
            .as_ref()
            .map(|cas| cas.max_cas_blob_size_bytes)
            != Some(forge_service::store::OBJECT_LIMIT as i64)
    {
        return Err(bad());
    }
    Ok(())
}

pub(super) async fn check_large_repair_pin(
    peer: &Frontend,
) -> std::result::Result<(), tonic::Status> {
    let (pin, response) = pinned_capabilities(peer).await?;
    large_member_status(pin, &response)
}

async fn pinned_capabilities(
    peer: &Frontend,
) -> std::result::Result<(&HeaderValue, tonic::Response<api::ServerCapabilities>), tonic::Status> {
    let pin = peer
        .replica
        .as_ref()
        .ok_or_else(|| tonic::Status::failed_precondition("owner is not pinned"))?;
    let response = tokio::time::timeout(Duration::from_secs(3), large_capabilities(peer))
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("owner capabilities timed out"))??;
    Ok((pin, response))
}

#[derive(Debug)]
struct ConfirmedLargePinMismatch;

impl std::fmt::Display for ConfirmedLargePinMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("large owner identity mismatch")
    }
}

impl Error for ConfirmedLargePinMismatch {}

pub(super) fn confirmed_large_pin_mismatch(status: &tonic::Status) -> bool {
    status
        .source()
        .is_some_and(|source| source.is::<ConfirmedLargePinMismatch>())
}

pub(super) fn large_member_status(
    pin: &HeaderValue,
    response: &tonic::Response<api::ServerCapabilities>,
) -> std::result::Result<(), tonic::Status> {
    verify_large_member(pin, response).map_err(|message| {
        let mut status = tonic::Status::data_loss(message);
        mark_different_member(pin, response, &mut status);
        status
    })
}

fn mark_different_member(
    pin: &HeaderValue,
    response: &tonic::Response<api::ServerCapabilities>,
    error: &mut tonic::Status,
) {
    let Some(identity) = response
        .metadata()
        .get(incoming::LARGE_REPLICA)
        .and_then(|raw| raw.to_str().ok())
        .and_then(|text| crate::parse_hash(text).ok())
        .filter(|id| *id != [0; 32])
    else {
        return;
    };
    let advertised = incoming::large_member_pin(&incoming::member_header(&identity));
    if advertised != pin && verify_large_member(&advertised, response).is_ok() {
        // Keep this evidence local. The refusal and its status code survive.
        error.set_source(std::sync::Arc::new(ConfirmedLargePinMismatch));
    }
}

// Admission rejects a stale typed pin before dispatch, including on the
// capabilities RPC itself. Only an independent discovery response can turn
// that refusal into a group-wide scheduling hint. It never installs a pin.
pub(super) async fn confirm_repair_refusal(peer: &Frontend, error: &mut tonic::Status) {
    if error.code() != tonic::Code::Unavailable || error.message() != incoming::WRONG_MEMBER {
        return;
    }
    let Some(pin) = &peer.replica else { return };
    let discovery = Frontend {
        replica: None,
        ..peer.clone()
    };
    if let Ok(Ok(response)) =
        tokio::time::timeout(Duration::from_secs(3), large_capabilities(&discovery)).await
    {
        mark_different_member(pin, &response, error);
    }
}

async fn large_capabilities(
    peer: &Frontend,
) -> std::result::Result<tonic::Response<api::ServerCapabilities>, tonic::Status> {
    let mut client =
        tonic::client::Grpc::new(peer.unary_channel()?).max_decoding_message_size(4096);
    client
        .ready()
        .await
        .map_err(|_| tonic::Status::unavailable("owner channel unavailable"))?;
    let response = client
        .server_streaming(
            tonic::Request::new(api::GetCapabilitiesRequest::default()),
            hyper::http::uri::PathAndQuery::from_static(
                "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
            ),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map_err(large_probe_error)?;
    // Once headers arrive, an interrupted or malformed response can never
    // be classified as an offline owner. Require exactly one response.
    let metadata = response.metadata().clone();
    let mut body = completion::body(response)?;
    let malformed = || tonic::Status::data_loss("invalid large owner capabilities response");
    let capabilities = body.message().await?.ok_or_else(malformed)?;
    if body.message().await?.is_some() {
        return Err(malformed());
    }
    let trailers = completion::finish(&mut body).await?;
    if trailers.contains_key(incoming::REPLICA)
        || trailers.contains_key(incoming::LARGE_REPLICA)
        || trailers.contains_key(incoming::DISPOSABLE_REPLICA)
        || trailers.contains_key(incoming::CYCLE_REPLICA)
    {
        return Err(malformed());
    }
    Ok(tonic::Response::from_parts(
        metadata,
        capabilities,
        Default::default(),
    ))
}

fn large_probe_error(error: tonic::Status) -> tonic::Status {
    if !matches!(
        error.code(),
        tonic::Code::Unknown | tonic::Code::Cancelled | tonic::Code::Unavailable
    ) {
        return error;
    }
    let unavailable = owner_unavailable(&error);
    if disconnected(&unavailable) {
        unavailable
    } else {
        error
    }
}

pub(super) fn lock(dir: &Path, shared: bool) -> Result<File> {
    let path = dir.join("placement.v1");
    if !path.symlink_metadata()?.is_file() {
        return Err("invalid placement file".into());
    }
    let f = File::open(path)?;
    if shared {
        f.try_lock_shared()?;
    } else {
        f.try_lock()?;
    }
    Ok(f)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Members {
    // The base ports alone cannot distinguish the two CAS profiles. Bind
    // the selected profile to every checksum, action receipt and route pin.
    pub(super) large: bool,
    pub(super) ids: Vec<[u8; 32]>,
    pub(super) generation: u64,
    pub(super) added: Vec<(Ports, u16)>,
}

impl Members {
    pub(super) fn fingerprint(&self, base: &[Ports]) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.encode(base)?).into())
    }

    // The action database is held exclusively for the lifetime of a router
    // or an offline mutation. A restored members.v1 alone cannot move it back.
    pub(super) fn accept(&self, base: &[Ports], store: &mut crate::Store) -> Result<()> {
        store.accept_placement(self.generation, self.fingerprint(base)?)?;
        Ok(())
    }

    pub(super) fn require_receipt(&self, base: &[Ports], store: &mut crate::Store) -> Result<()> {
        store
            .resume_placement(self.generation, self.fingerprint(base)?)
            .map_err(|e| format!("membership receipt in action directory: {e}"))?;
        Ok(())
    }

    pub(super) async fn discover(ports: &[Ports]) -> Result<Self> {
        Self::discover_profile(ports, false).await
    }

    pub(super) async fn discover_profile(ports: &[Ports], large: bool) -> Result<Self> {
        let mut ids = Vec::new();
        for group in connect(ports.to_vec())? {
            for peer in group {
                let response = capabilities(&peer).await?;
                let id = if large {
                    response
                        .metadata()
                        .get(incoming::LARGE_REPLICA)
                        .ok_or("expected a dedicated large storage member")?
                } else {
                    response
                        .metadata()
                        .get(incoming::REPLICA)
                        .ok_or("expected a standard storage member")?
                };
                let id = crate::parse_hash(id.to_str()?)?;
                if large {
                    let pin = incoming::large_member_pin(&incoming::member_header(&id));
                    verify_large_member(&pin, &response)?;
                }
                ids.push(id);
            }
        }
        Ok(Self {
            large,
            ids,
            generation: 1,
            added: vec![],
        })
    }

    // The input is always the immutable placement.v1, never an expanded list.
    pub(super) fn ports(&self, base: &[Ports]) -> Result<Vec<Ports>> {
        if !matches!(base.len(), 1 | 2 | 4 | 8) || self.added.len() > 8 - base.len() {
            return Err("invalid initial or expanded shard count".into());
        }
        if self
            .added
            .iter()
            .any(|(_, weight)| !(1..=256).contains(weight))
        {
            return Err("invalid shard weight".into());
        }
        let args: Vec<_> = base
            .iter()
            .chain(self.added.iter().map(|(p, _)| p))
            .map(|[a, b, c]| format!("{a},{b},{c}"))
            .collect();
        layout(&args, 0)
    }

    pub(super) fn placements(&self, base: &[Ports]) -> Result<Vec<Placement>> {
        self.ports(base)?;
        let mut history = vec![Placement::initial(base.len())?];
        for &(_, weight) in &self.added {
            let next = history.last().unwrap().append(weight)?;
            history.push(next);
        }
        Ok(history)
    }

    fn validated_ports(&self, base: &[Ports], replacements: usize) -> Result<Vec<Ports>> {
        let ports = self.ports(base)?;
        let mut unique = HashSet::new();
        // Only catalog envelopes supply a nonzero replacement count and
        // validate the corresponding pin lineage. Local large files remain
        // append-only.
        if self.generation <= self.added.len() as u64
            || (self.large
                && self.generation.checked_sub(replacements as u64)
                    != Some(1 + self.added.len() as u64))
            || self.ids.len() != ports.len() * 3
            || self
                .ids
                .iter()
                .any(|id| *id == [0; 32] || !unique.insert(*id))
        {
            return Err("invalid generation or member identities".into());
        }
        Ok(ports)
    }

    // Keep the original file name so older binaries see and reject a grown
    // cluster. With no appends, emit the exact original v1 wire format.
    pub(super) fn encode(&self, base: &[Ports]) -> Result<Vec<u8>> {
        self.encode_with_replacements(base, 0)
    }

    pub(super) fn encode_with_replacements(
        &self,
        base: &[Ports],
        replacements: usize,
    ) -> Result<Vec<u8>> {
        self.validated_ports(base, replacements)?;
        let grown = !self.added.is_empty();
        let mut buf = if grown { GROWN } else { MAGIC }.to_vec();
        buf.extend(self.generation.to_le_bytes());
        if grown {
            buf.push(self.added.len() as u8);
            for &([a, b, c], weight) in &self.added {
                for value in [a, b, c, weight] {
                    buf.extend(value.to_le_bytes());
                }
            }
        }
        for id in &self.ids {
            buf.extend(id);
        }
        let placement = if self.large {
            super::large::manifest(base)?
        } else {
            manifest(base)?
        };
        let mut checksum = Sha256::new().chain_update(placement).chain_update(&buf);
        if grown {
            // Bind every intermediate map used to validate historical copies.
            // A change in rounding, partition ordering or ranking fails closed.
            for placement in self.placements(base)? {
                for weight in placement.weights() {
                    checksum.update(weight.to_le_bytes());
                }
                checksum.update(placement.buckets());
            }
        }
        buf.extend(checksum.finalize());
        Ok(buf)
    }

    pub(super) fn decode(bytes: &[u8], base: &[Ports]) -> Result<Self> {
        Self::decode_profile(bytes, base, false)
    }

    pub(super) fn decode_profile(bytes: &[u8], base: &[Ports], large: bool) -> Result<Self> {
        Self::decode_with_replacements(bytes, base, large, 0)
    }

    pub(super) fn decode_with_replacements(
        bytes: &[u8],
        base: &[Ports],
        large: bool,
        replacements: usize,
    ) -> Result<Self> {
        if bytes.len() > MAX_BYTES || bytes.len() < MAGIC.len() + 8 + 32 {
            return Err("invalid membership length".into());
        }
        let (magic, body) = bytes[..bytes.len() - 32].split_at(MAGIC.len());
        let (generation, mut ids) = body.split_at(8);
        let generation = u64::from_le_bytes(generation.try_into()?);
        let mut added = Vec::new();
        if magic == GROWN {
            let (&count, rest) = ids.split_first().ok_or("missing shard count")?;
            if !(1..=7).contains(&count) {
                return Err("invalid append count".into());
            }
            let (records, remaining) = rest
                .split_at_checked(usize::from(count) * 8)
                .ok_or("incomplete shard list")?;
            for record in records.as_chunks::<8>().0 {
                let fields = record.as_chunks::<2>().0;
                let [a, b, c, weight] = std::array::from_fn(|i| u16::from_le_bytes(fields[i]));
                added.push(([a, b, c], weight));
            }
            ids = remaining;
        } else if magic != MAGIC {
            return Err("unsupported membership format".into());
        }
        let (ids, extra) = ids.as_chunks::<32>();
        if !extra.is_empty() || ids.len() > 24 {
            return Err("invalid membership length".into());
        }
        let members = Self {
            large,
            ids: ids.to_vec(),
            generation,
            added,
        };
        if members.encode_with_replacements(base, replacements)? != bytes {
            return Err("invalid membership checksum or placement".into());
        }
        Ok(members)
    }

    pub(super) fn load(dir: &Path, base: &[Ports]) -> Result<Self> {
        Self::load_profile(dir, base, false)
    }

    pub(super) fn load_profile(dir: &Path, base: &[Ports], large: bool) -> Result<Self> {
        let (members, file) = Self::read(dir, base, large)?;
        file.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(members)
    }

    pub(super) fn snapshot(dir: &Path, base: &[Ports]) -> Result<Self> {
        Self::snapshot_profile(dir, base, false)
    }

    pub(super) fn snapshot_profile(dir: &Path, base: &[Ports], large: bool) -> Result<Self> {
        Ok(Self::read(dir, base, large)?.0)
    }

    fn read(dir: &Path, base: &[Ports], large: bool) -> Result<(Self, File)> {
        let (bytes, file) = read_bytes(dir, MAX_BYTES)?;
        let members = Self::decode_profile(&bytes, base, large)?;
        Ok((members, file))
    }

    // Caller holds the exclusive placement lock. A crash before rename
    // leaves an unreferenced staging file that the next attempt replaces.
    pub(super) fn publish(&self, dir: &Path, ports: &[Ports]) -> Result<()> {
        self.publish_with(dir, ports, File::sync_all)
    }

    fn publish_with(
        &self,
        dir: &Path,
        ports: &[Ports],
        sync: impl Fn(&File) -> std::io::Result<()>,
    ) -> Result<()> {
        let bytes = self.encode(ports)?;
        Ok(publish_bytes(dir, &bytes, sync)?)
    }

    pub(super) fn connect(&self, base: &[Ports]) -> Result<Vec<[Frontend; 3]>> {
        self.connect_masked(base, None)
    }

    pub(super) fn connect_masked(
        &self,
        base: &[Ports],
        masked: Option<(usize, usize)>,
    ) -> Result<Vec<[Frontend; 3]>> {
        let mut peers = connect_masked(self.validated_ports(base, 0)?, masked)?;
        for (peer, id) in peers.iter_mut().flatten().zip(&self.ids) {
            peer.replica = Some(incoming::member_header(id));
        }
        Ok(peers)
    }
}

pub(super) fn read_bytes(dir: &Path, limit: usize) -> Result<(Vec<u8>, File)> {
    let file = File::from(open(
        dir.join(FILE),
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err("invalid members file".into());
    }
    let mut bytes = Vec::new();
    (&file).take((limit + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("invalid membership length".into());
    }
    Ok((bytes, file))
}

/// Caller holds the exclusive placement lease and has validated the bytes.
pub(super) fn publish_bytes(
    dir: &Path,
    bytes: &[u8],
    sync: impl Fn(&File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    publish_file(dir, ("members.pending", FILE), bytes, sync)
}

/// Disposable placement uses the same sync and rename protocol. Its caller
/// holds a stable directory lock, not a lock on the inode being replaced.
pub(super) fn publish_disposable(dir: &Path, bytes: &[u8]) -> std::io::Result<()> {
    publish_file(
        dir,
        ("disposable.pending", "placement.v1"),
        bytes,
        File::sync_all,
    )
}

fn publish_file(
    dir: &Path,
    (temp, target): (&str, &str),
    bytes: &[u8],
    sync: impl Fn(&File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let staging = dir.join(temp);
    match fs::remove_file(&staging) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut file = File::create_new(&staging)?;
    file.write_all(bytes)?;
    sync(&file)?;
    fs::rename(staging, dir.join(target))?;
    sync(&File::open(dir)?)
}

// Existing authorities only read the placement. Their exclusive database
// lock still fences action publication. Enrollment must exclude all readers.
pub(super) async fn open_authority(
    dir: &Path,
    base: &[Ports],
    requested: &[Ports],
    large: bool,
) -> Result<(Members, File)> {
    if dir.join(FILE).try_exists()? {
        let guard = lock(dir, true)?;
        return Ok((Members::load_profile(dir, base, large)?, guard));
    }
    let guard = lock(dir, false)?;
    Ok((bootstrap(dir, base, requested, large).await?, guard))
}

async fn bootstrap(
    dir: &Path,
    ports: &[Ports],
    requested: &[Ports],
    large: bool,
) -> Result<Members> {
    if !dir.join(FILE).try_exists()? {
        // A failed first discovery may have persisted just the base map.
        // Reject stale arguments before binding any owner identities.
        if ports != requested {
            return Err("initial cluster placement changed".into());
        }
        if dir.join("index.v1.redb").try_exists()? || dir.join("payload.v1.seg").try_exists()? {
            return Err(
                "missing membership on an existing cluster, inspect before enrollment".into(),
            );
        }
        Members::discover_profile(ports, large)
            .await?
            .publish(dir, ports)?;
    }
    Members::load_profile(dir, ports, large)
}

pub(crate) async fn enroll(dir: &str) -> Result<()> {
    let root = Path::new(dir);
    let _guard = lock(root, false)?;
    let ports = read_layout(dir)?;
    if root.join(FILE).try_exists()?
        || !root.join("index.v1.redb").is_file()
        || !root.join("payload.v1.seg").is_file()
    {
        return Err("expected a legacy action directory without membership".into());
    }
    let mut actions = crate::open_local_store(dir)?;
    if actions.placement_receipt()?.is_some() {
        return Err("missing previously accepted membership".into());
    }
    let discovered = Members::discover(&ports).await?;
    discovered.publish(root, &ports)?;
    discovered.accept(&ports, &mut actions)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;

    #[tokio::test]
    async fn repair_discovery_requires_a_complete_different_large_identity() {
        use http_body_util::{BodyExt, Limited, StreamBody};
        use hyper::{
            body::{Frame, Incoming},
            server::conn::http2,
            service::service_fn,
        };
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use prost::Message as _;
        use std::{
            convert::Infallible,
            net::Ipv4Addr,
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering::Relaxed},
            },
        };
        use tokio::net::TcpListener;
        use tonic::{Code, Status, body::Body};

        let expected_id = [1; 32];
        let different_id = [2; 32];
        let expected = incoming::large_member_pin(&incoming::member_header(&expected_id));
        let limit = LARGE_OBJECT_LIMIT as i64;

        // The final case is a control for the wire fixture. The same reply
        // that is rejected with absent or failed trailers gives evidence
        // when it has a complete successful terminal status.
        for (name, id, max_bytes, terminal, mismatch) in [
            ("current pin", expected_id, limit, Some("0"), false),
            (
                "wrong size limit",
                different_id,
                limit - 1,
                Some("0"),
                false,
            ),
            ("missing terminal status", different_id, limit, None, false),
            (
                "unsuccessful terminal status",
                different_id,
                limit,
                Some("14"),
                false,
            ),
            (
                "complete different pin",
                different_id,
                limit,
                Some("0"),
                true,
            ),
        ] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let seen = Arc::new(AtomicUsize::new(0));
            let answered = seen.clone();
            let mut tasks = tokio::task::JoinSet::new();
            tasks.spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                http2::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |request: hyper::Request<Incoming>| {
                            let answered = answered.clone();
                            async move {
                                assert_eq!(
                                    request.uri().path(),
                                    "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"
                                );
                                assert!(!request.headers().contains_key(incoming::REPLICA));
                                let request = Limited::new(request.into_body(), 64)
                                    .collect()
                                    .await
                                    .unwrap()
                                    .to_bytes();
                                assert_eq!(&request[..], &[0; 5]); // One empty GetCapabilities request.
                                answered.fetch_add(1, Relaxed);
                                let caps = large_capabilities(Some(max_bytes))
                                    .into_inner()
                                    .encode_to_vec();
                                let mut frame = vec![0];
                                frame.extend((caps.len() as u32).to_be_bytes());
                                frame.extend(caps);
                                let mut frames =
                                    vec![Ok::<_, Infallible>(Frame::data(frame.into()))];
                                if let Some(status) = terminal {
                                    let mut trailers = hyper::HeaderMap::new();
                                    trailers
                                        .insert("grpc-status", HeaderValue::from_static(status));
                                    frames.push(Ok(Frame::trailers(trailers)));
                                }
                                let response = hyper::Response::builder()
                                    .header("content-type", "application/grpc")
                                    .header(incoming::LARGE_REPLICA, incoming::member_header(&id))
                                    .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
                                    .unwrap();
                                Ok::<_, Infallible>(response)
                            }
                        }),
                    )
                    .await
                    .unwrap();
            });
            let mut peer = Frontend::new(super::super::connect_owner(port).unwrap(), false);
            peer.replica = Some(expected.clone());
            let mut refusal = Status::unavailable(incoming::WRONG_MEMBER);
            confirm_repair_refusal(&peer, &mut refusal).await;
            assert_eq!(seen.load(Relaxed), 1, "{name}");
            assert_eq!(
                confirmed_large_pin_mismatch(&refusal),
                mismatch,
                "{name}: {refusal}"
            );
            assert_eq!(refusal.code(), Code::Unavailable, "{name}");
            assert_eq!(refusal.message(), incoming::WRONG_MEMBER, "{name}");
            assert_eq!(peer.replica.as_ref(), Some(&expected), "{name}");
        }
    }

    const BASE: [Ports; 1] = [[9101, 9102, 9103]];
    const EXPANDED: [Ports; 2] = [BASE[0], [9201, 9202, 9203]];

    #[test]
    fn large_capability_requires_one_matching_identity() {
        let raw = incoming::member_header(&[1; 32]);
        let pin = incoming::large_member_pin(&raw);
        let mut response = large_capabilities(Some(LARGE_OBJECT_LIMIT as i64));
        assert!(verify_large_member(&pin, &response).is_err());

        let wrong = incoming::member_header(&[2; 32]);
        response.metadata_mut().insert(
            incoming::LARGE_REPLICA,
            tonic::metadata::MetadataValue::try_from(wrong.as_bytes()).unwrap(),
        );
        assert!(verify_large_member(&pin, &response).is_err());

        let identity = tonic::metadata::MetadataValue::try_from(raw.as_bytes()).unwrap();
        response
            .metadata_mut()
            .insert(incoming::LARGE_REPLICA, identity.clone());
        assert!(verify_large_member(&raw, &response).is_err());
        assert!(verify_large_member(&pin, &response).is_ok());
        response
            .metadata_mut()
            .append(incoming::LARGE_REPLICA, identity);
        assert!(verify_large_member(&pin, &response).is_err());
    }

    #[test]
    fn large_capability_requires_the_exact_advertised_limit() {
        let raw = incoming::member_header(&[1; 32]);
        let pin = incoming::large_member_pin(&raw);
        let limit = LARGE_OBJECT_LIMIT as i64;
        let standard = forge_service::store::OBJECT_LIMIT as i64;
        for max in [
            None,
            Some(0),
            Some(-1),
            Some(standard),
            Some(limit - 1),
            Some(limit + 1),
        ] {
            let mut response = large_capabilities(max);
            response.metadata_mut().insert(
                incoming::LARGE_REPLICA,
                tonic::metadata::MetadataValue::try_from(raw.as_bytes()).unwrap(),
            );
            assert!(verify_large_member(&pin, &response).is_err(), "{max:?}");
        }
    }

    #[tokio::test]
    async fn large_membership_rejects_an_empty_owner_list() {
        assert!(require_large_members(&mut [], true, false).await.is_err());
    }

    #[test]
    fn large_probe_requires_socket_failure_to_count_as_offline() {
        use std::{io, sync::Arc};
        use tonic::Status;

        for refusal in [
            Status::unavailable(incoming::WRONG_MEMBER),
            Status::unavailable("owner unavailable"),
            Status::not_found("owner not found"),
            Status::deadline_exceeded("owner capabilities timed out"),
            Status::data_loss("invalid large owner capabilities response"),
            Status::resource_exhausted("owner unary queue full"),
        ] {
            let code = refusal.code();
            let actual = large_probe_error(refusal);
            assert_eq!(actual.code(), code);
            assert!(!disconnected(&actual));
        }
        let mut failure = Status::unknown("socket unavailable");
        failure.set_source(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
        assert!(disconnected(&large_probe_error(failure)));
    }

    fn large_capabilities(max: Option<i64>) -> tonic::Response<api::ServerCapabilities> {
        tonic::Response::new(api::ServerCapabilities {
            cache_capabilities: max.map(|max_cas_blob_size_bytes| api::CacheCapabilities {
                max_cas_blob_size_bytes,
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn initial_members() -> Members {
        Members {
            large: false,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: vec![],
        }
    }

    fn grown_members() -> Members {
        Members {
            large: false,
            ids: (1..=6).map(|n| [n; 32]).collect(),
            generation: 2,
            added: vec![(EXPANDED[1], 1)],
        }
    }

    #[tokio::test]
    async fn large_reopen_matches_the_expanded_membership_against_its_original_base() {
        use super::super::{bind_manifest, large, profile_manifest};

        let dir = Dir::new();
        let expected = profile_manifest(&BASE, "forge-large-static-v1").unwrap();
        bind_manifest(&dir.0, expected.clone(), File::sync_all).unwrap();
        let mut large_members = grown_members();
        large_members.large = true;
        large_members.publish(&dir.0, &BASE).unwrap();
        let membership = fs::read(dir.0.join(FILE)).unwrap();
        for strict in [true, false] {
            assert!(large::enroll(&dir.0, &BASE, strict).await.is_err());
            let mut wrong = EXPANDED;
            wrong[1].swap(0, 1);
            assert!(large::enroll(&dir.0, &wrong, strict).await.is_err());
            assert!(large::enroll(&dir.0, &EXPANDED, strict).await.is_ok());
        }
        assert_eq!(
            fs::read_to_string(dir.0.join("placement.v1")).unwrap(),
            expected
        );
        assert_eq!(fs::read(dir.0.join(FILE)).unwrap(), membership);
        assert!(read_layout(dir.0.to_str().unwrap()).is_err());
    }

    #[test]
    fn a_profile_change_invalidates_membership_and_the_action_receipt() {
        for mut members in [initial_members(), grown_members()] {
            let ordinary = members.encode(&BASE).unwrap();
            let fingerprint = members.fingerprint(&BASE).unwrap();
            assert!(Members::decode_profile(&ordinary, &BASE, true).is_err());
            members.large = true;
            let large = members.encode(&BASE).unwrap();
            assert_ne!(fingerprint, members.fingerprint(&BASE).unwrap());
            assert!(Members::decode(&large, &BASE).is_err());
            assert!(Members::decode_profile(&large, &BASE, true).is_ok());
            members.generation += 1;
            assert!(members.encode(&BASE).is_err());
            members.large = false;
            assert!(members.encode(&BASE).is_ok());
        }
    }

    #[test]
    fn strict_receipt_check_never_adopts_missing_or_different_membership() {
        let dir = Dir::new();
        let open = || crate::Store::open_existing(&dir.0, 1024, 8, 16).unwrap();
        drop(crate::Store::open(&dir.0, 1024, 8, 16).unwrap());
        let initial = initial_members();
        assert!(initial.require_receipt(&BASE, &mut open()).is_err());
        assert_eq!(open().placement_receipt().unwrap(), None);

        initial.accept(&BASE, &mut open()).unwrap();
        let mut changed = initial_members();
        changed.ids.swap(0, 1);
        assert!(changed.require_receipt(&BASE, &mut open()).is_err());
        let grown = grown_members();
        assert!(grown.require_receipt(&BASE, &mut open()).is_err());
        initial.require_receipt(&BASE, &mut open()).unwrap();

        grown.accept(&BASE, &mut open()).unwrap();
        assert!(initial.require_receipt(&BASE, &mut open()).is_err());
        grown.require_receipt(&BASE, &mut open()).unwrap();
    }

    #[test]
    fn committed_membership_rejects_every_truncation_despite_complete_staging_file() {
        let dir = Dir::new();
        let committed = dir.0.join(FILE);
        let pending = dir.0.join("members.pending");
        for members in [initial_members(), grown_members()] {
            let complete = members.encode(&BASE).unwrap();
            fs::write(&pending, &complete).unwrap();
            for cut in 0..complete.len() {
                fs::write(&committed, &complete[..cut]).unwrap();
                assert!(
                    Members::load(&dir.0, &BASE).is_err()
                        && Members::snapshot(&dir.0, &BASE).is_err(),
                    "generation {}, cut {cut}/{}",
                    members.generation,
                    complete.len()
                );
            }
            fs::remove_file(&committed).unwrap();
            assert!(Members::load(&dir.0, &BASE).is_err());
            assert!(Members::snapshot(&dir.0, &BASE).is_err());
            assert_eq!(fs::read(&pending).unwrap(), complete);
            fs::write(&committed, &complete).unwrap();
            assert_eq!(Members::load(&dir.0, &BASE).unwrap().ids, members.ids);
        }
    }

    #[tokio::test]
    async fn growth_sync_errors_reopen_the_complete_generation_at_the_rename_boundary() {
        let old = initial_members();
        let grown = grown_members();
        let old_bytes = old.encode(&BASE).unwrap();
        let grown_bytes = grown.encode(&BASE).unwrap();
        for fail_on_directory in [false, true] {
            for sync_before_error in [false, true] {
                let dir = Dir::new();
                let committed = dir.0.join(FILE);
                let pending = dir.0.join("members.pending");
                super::super::bind_layout(&dir.0, &BASE).unwrap();
                {
                    let _guard = lock(&dir.0, false).unwrap();
                    old.publish(&dir.0, &BASE).unwrap();
                    fs::write(&pending, &grown_bytes[..17]).unwrap();
                    let result = grown.publish_with(&dir.0, &BASE, |file| {
                        if file.metadata()?.is_dir() != fail_on_directory {
                            return file.sync_all();
                        }
                        if sync_before_error {
                            file.sync_all()?;
                        }
                        Err(std::io::Error::other("injected growth sync failure"))
                    });
                    assert_eq!(
                        result.unwrap_err().to_string(),
                        "injected growth sync failure"
                    );
                }

                let (expected, expected_bytes, requested) = if fail_on_directory {
                    assert!(!pending.exists());
                    (&grown, &grown_bytes, EXPANDED.as_slice())
                } else {
                    assert_eq!(fs::read(&pending).unwrap(), grown_bytes);
                    (&old, &old_bytes, BASE.as_slice())
                };
                assert_eq!(&fs::read(&committed).unwrap(), expected_bytes);
                let _guard = lock(&dir.0, false).unwrap();
                let base = read_layout(dir.0.to_str().unwrap()).unwrap();
                let reopened = bootstrap(&dir.0, &base, requested, false).await.unwrap();
                assert_eq!(reopened.generation, expected.generation);
                assert_eq!(reopened.ids, expected.ids);
                assert_eq!(reopened.ports(&base).unwrap(), requested);
                let history = reopened.placements(&base).unwrap();
                assert_eq!(history.len(), requested.len());
                assert_eq!(history.last().unwrap().weights(), vec![1; requested.len()]);
                if !fail_on_directory {
                    grown.publish(&dir.0, &BASE).unwrap();
                    assert_eq!(fs::read(&committed).unwrap(), grown_bytes);
                    assert!(!pending.exists());
                }
            }
        }
    }

    #[tokio::test]
    async fn restarted_member_pin_rejects_the_retired_identity_on_the_same_port() {
        use hyper::{Request, Response};
        use std::convert::Infallible;
        use tonic::body::Body;
        use tower::{Layer, ServiceExt, service_fn};

        let dir = Dir::new();
        let mut members = grown_members();
        let stale = members.ids[4];
        let replacement = [7; 32];
        {
            super::super::bind_layout(&dir.0, &BASE).unwrap();
            let _guard = lock(&dir.0, false).unwrap();
            members.publish(&dir.0, &BASE).unwrap();
            members.ids[4] = replacement;
            members.generation = 3;
            members.publish(&dir.0, &BASE).unwrap();
        }
        let _guard = lock(&dir.0, false).unwrap();
        let reopened = bootstrap(&dir.0, &BASE, &EXPANDED, false).await.unwrap();
        assert_eq!(reopened.generation, 3);
        assert_eq!(reopened.ids, members.ids);
        assert_eq!(reopened.ports(&BASE).unwrap(), EXPANDED);
        let peers = reopened.connect(&BASE).unwrap();
        let pin = peers[1][1].replica.clone().unwrap();
        assert_eq!(pin, incoming::member_header(&replacement));

        for (owner_id, accepted) in [(stale, false), (replacement, true)] {
            let owner = incoming::AdmissionLayer::new(Some(incoming::member_header(&owner_id)))
                .layer(service_fn(|_: Request<Body>| async {
                    Ok::<_, Infallible>(
                        Response::builder()
                            .header("fixture-dispatched", "yes")
                            .body(Body::empty())
                            .unwrap(),
                    )
                }));
            let request = Request::builder()
                .uri("/google.bytestream.ByteStream/Read")
                .header(incoming::REPLICA, &pin)
                .body(Body::empty())
                .unwrap();
            let response = owner.oneshot(request).await.unwrap();
            assert_eq!(
                response.headers().contains_key("fixture-dispatched"),
                accepted
            );
            if !accepted {
                assert_eq!(response.headers()["grpc-status"], "14");
            }
        }
    }

    #[tokio::test]
    async fn complete_pre_append_backup_restores_old_routing_on_restart() {
        let dir = Dir::new();
        let old = initial_members();
        let grown = grown_members();
        super::super::bind_layout(&dir.0, &BASE).unwrap();
        let committed = dir.0.join(FILE);
        let backup;
        let mut moved = [0; 32];
        {
            let _guard = lock(&dir.0, false).unwrap();
            old.publish(&dir.0, &BASE).unwrap();
            backup = fs::read(&committed).unwrap();
            grown.publish(&dir.0, &BASE).unwrap();
            let active = bootstrap(&dir.0, &BASE, &EXPANDED, false).await.unwrap();
            let history = active.placements(&BASE).unwrap();
            assert_eq!(active.generation, 2);
            assert_eq!(active.ports(&BASE).unwrap(), EXPANDED);
            let buckets = history[1].buckets();
            assert_eq!(buckets.iter().filter(|&&group| group == 1).count(), 32_768);
            let moved_bucket = buckets.iter().position(|&group| group == 1).unwrap();
            moved[..2].copy_from_slice(&(moved_bucket as u16).to_le_bytes());
            assert_eq!(history[1].route(&moved), 1);
        }
        // Model restoration of an intact old authority while the appended
        // generation is no longer held in memory. This is a known limitation.
        {
            let _guard = lock(&dir.0, false).unwrap();
            fs::write(&committed, backup).unwrap();
        }
        let _guard = lock(&dir.0, false).unwrap();
        let reopened = bootstrap(&dir.0, &BASE, &BASE, false).await.unwrap();
        assert_eq!(reopened.generation, 1);
        assert_eq!(reopened.ids, old.ids);
        assert_eq!(reopened.ports(&BASE).unwrap(), BASE);
        assert_ne!(reopened.ports(&BASE).unwrap(), EXPANDED);
        let history = reopened.placements(&BASE).unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].route(&moved), 0);
    }

    #[test]
    fn membership_format_and_map_checksums_are_stable() {
        let base = [[1, 2, 3]];
        let mut members = Members {
            large: false,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: vec![],
        };
        // Independently encoded v1 and v2 with a full rank sort for growth.
        let legacy = members.encode(&base).unwrap();
        assert_eq!(legacy.len(), MAGIC.len() + 8 + 96 + 32);
        assert_eq!(
            &legacy[legacy.len() - 32..],
            &crate::parse_hash("2f5beee379434b9b2a7b36516b92340b6520f480623699ce156b9d94864cadac")
                .unwrap()
        );
        members.ids.extend([[4; 32], [5; 32], [6; 32]]);
        members.generation += 1;
        members.added.push(([4, 5, 6], 1));
        let grown = members.encode(&base).unwrap();
        assert!(grown.starts_with(GROWN));
        assert_eq!(
            &grown[grown.len() - 32..],
            &crate::parse_hash("4c730c560c20f5cb0456411a3547ee51b0afa6ff83eae0ee9d097e138dc231a8")
                .unwrap()
        );
    }

    #[test]
    fn growth_replays_in_order_and_rejects_stale_inputs() {
        let dir = crate::cas_dir::Dir::new();
        let base = [[1, 2, 3], [4, 5, 6]];
        let mut members = Members {
            large: false,
            ids: (1..=12).map(|i| [i; 32]).collect(),
            generation: 3,
            added: vec![([7, 8, 9], 256), ([10, 11, 12], 3)],
        };
        members.publish(&dir.0, &base).unwrap();
        let restored = Members::load(&dir.0, &base).unwrap();
        assert_eq!(restored.ids, members.ids);
        let full = restored.ports(&base).unwrap();
        assert_eq!(full, [[1, 2, 3], [4, 5, 6], [7, 8, 9], [10, 11, 12]]);
        let history = restored.placements(&base).unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history[0].weights(), &[1, 1]);
        assert_eq!(history[1].weights(), &[1, 1, 256]);
        assert_eq!(history[2].weights(), &[1, 1, 256, 3]);
        assert!(Members::load(&dir.0, &full).is_err());
        assert!(Members::load(&dir.0, &[base[1], base[0]]).is_err());
        let encoded = restored.encode(&base).unwrap();
        let start = GROWN.len() + 8;
        for pos in [0, start, start + 1, start + 7, encoded.len() - 1] {
            let mut bad = encoded.clone();
            bad[pos] ^= 1;
            assert!(Members::decode(&bad, &base).is_err());
        }
        assert!(Members::decode(&encoded[..start + 32 + 4], &base).is_err());
        assert!(Members::decode(&[0; MAX_BYTES + 1], &base).is_err());
        for weight in [0, 257, u16::MAX] {
            members.added[0].1 = weight;
            assert!(members.encode(&base).is_err());
        }
        members.added[0] = ([7, 8, 1], 1);
        assert!(members.encode(&base).is_err());
        members.added[0] = ([7, 8, 9], 1);
        members.generation = 2;
        assert!(members.encode(&base).is_err());
    }

    #[test]
    fn replacement_failure_preserves_a_complete_generation() {
        let dir = crate::cas_dir::Dir::new();
        let ports = [[1, 2, 3]];
        let mut members = Members {
            large: false,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: vec![],
        };
        members.publish(&dir.0, &ports).unwrap();
        members.generation = 2;
        members.ids[1] = [4; 32];
        for after_rename in [false, true] {
            let result = members.publish_with(&dir.0, &ports, |f| {
                if f.metadata()?.is_dir() == after_rename {
                    return Err(std::io::Error::other("injected sync failure"));
                }
                f.sync_all()
            });
            assert!(result.is_err());
            let found = Members::load(&dir.0, &ports).unwrap();
            assert_eq!(found.generation, if after_rename { 2 } else { 1 });
            assert_eq!(found.ids[1], if after_rename { [4; 32] } else { [2; 32] });
        }
        assert!(Members::load(&dir.0, &[[2, 1, 3]]).is_err());
        let path = dir.0.join(FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[MAGIC.len()] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(Members::load(&dir.0, &ports).is_err());
        fs::write(path, b"").unwrap();
        assert!(Members::load(&dir.0, &ports).is_err());
    }
}
