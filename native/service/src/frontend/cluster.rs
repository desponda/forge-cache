//! Trusted loopback deployments mirror immutable CAS. Action keys use
//! either a fenced local authority or an explicit quorum configuration.
mod actions;
mod capacity;
mod cas;
mod catalog;
pub(crate) use capacity::capacity;
pub(crate) use catalog::growth::{
    Operation as QuorumOperation, grow as quorum_grow, health as quorum_health,
    rebuild as quorum_rebuild, replace as quorum_replace, status as quorum_status,
};
#[cfg(target_os = "linux")]
pub(crate) use catalog::pool::{
    fail as quorum_pool_fail, run as quorum_pool, worker as quorum_pool_worker,
};
pub(crate) use catalog::{
    CatalogProfile, init as quorum_init, quorum_action_pressure, quorum_capacity, quorum_inventory,
    quorum_large_sweep, quorum_large_turnover, quorum_reclaim, quorum_summary, quorum_turnover,
    retire_action as quorum_retire_action, run as quorum_router,
};
pub(super) mod dashboard;
mod debt_wire;
pub(crate) mod disposable;
mod edge_repair;
mod estimate;
mod growth;
mod health;
mod large;
mod live;
pub(crate) use live::{grow_live, replace_live};
mod members;
mod metrics;
mod placement;
mod prefill;
pub(crate) use estimate::estimate;
pub(crate) use growth::{grow, inspect, plan};
pub(crate) use health::health;
use placement::Placement;
pub(crate) use prefill::prefill;
mod ranges;
mod wave;
use wave::WaveKind;
mod rebuild;
mod reclaim;
mod reconcile;
mod repair;
mod repair_status;
mod replacement;
mod scrub;
mod union;
pub(crate) use members::enroll;
pub(crate) use rebuild::rebuild;
pub(crate) use reconcile::reconcile;
pub(crate) use repair_status::status as repair_status;
pub(crate) use replacement::run as replacement_preflight;
pub(crate) use scrub::scrub;
mod availability;
mod rotation;
pub(crate) use reclaim::reclaim;
#[cfg(all(test, target_os = "linux"))]
mod intake_replay;
mod stream;

use super::{Capabilities, Frontend, api, owner};
use crate::{Cache, scope};
use std::{
    collections::HashSet,
    error::Error,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    net::Ipv4Addr,
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::net::TcpListener;
use tonic::{Request, Response, Status, transport::Channel};

type Ports = [u16; 3];

#[derive(Clone)]
struct Cluster {
    staging: Option<Arc<live::Bridge>>,
    // A cancelled RPC can leave a blocking repair commit in flight.
    // Large repair tickets may only be added on their original placement.
    ledger_generation: Option<u64>,
    shards: Arc<Vec<[Frontend; 3]>>,
    actions: Authority,
    debt: Option<Arc<edge_repair::Endpoint>>,
    tolerate_one: bool,
    early_fallback: bool,
    local_verify: bool,
    spool: Option<super::spool_lease::SpoolLease>,
    // Exactly one resident budget across owner channels and routing snapshots.
    // Internal verification, repair and placement workers never consult it.
    ram: Option<Arc<super::ram::Cache>>,
    proofs: Arc<ranges::Proofs>,
    waves: Option<Arc<wave::Waves>>,
    rotation: Arc<rotation::Rotation>,
    placement: Arc<Placement>,
    metrics: Option<Arc<metrics::Metrics>>,
}

fn layout(args: &[String], listener: u16) -> Result<Vec<Ports>, Box<dyn Error>> {
    if args.is_empty() || args.len() > 8 {
        return Err("expected one to eight shard triples".into());
    }
    let mut seen = HashSet::new();
    let mut shards = Vec::new();
    for arg in args {
        let mut peers = [0; 3];
        let mut fields = arg.split(',');
        for port in &mut peers {
            *port = fields
                .next()
                .ok_or("expected three replica ports")?
                .parse()?;
            if *port == 0 || *port == listener || !seen.insert(*port) {
                return Err(
                    "replica ports must be distinct, nonzero and external to the router".into(),
                );
            }
        }
        if fields.next().is_some() {
            return Err("expected exactly three replica ports".into());
        }
        shards.push(peers);
    }
    Ok(shards)
}

fn manifest(shards: &[Ports]) -> io::Result<String> {
    profile_manifest(shards, "forge-static-v1")
}

fn profile_manifest(shards: &[Ports], profile: &str) -> io::Result<String> {
    use sha2::{Digest, Sha256};
    let body = format!("{profile}\n{}\n", serde_json::to_string(shards)?);
    Ok(format!("{body}{:x}\n", Sha256::digest(body.as_bytes())))
}

// Never silently remap a live action namespace. Creation is exclusive and
// an incomplete manifest fails closed. The action store locks its segment.
fn bind_layout(dir: &Path, shards: &[Ports]) -> io::Result<()> {
    bind_layout_with(dir, shards, File::sync_all)
}

fn bind_layout_with(
    dir: &Path,
    shards: &[Ports],
    sync: impl Fn(&File) -> io::Result<()>,
) -> io::Result<()> {
    bind_manifest(dir, manifest(shards)?, sync)
}

fn bind_manifest(
    dir: &Path,
    expected: String,
    sync: impl Fn(&File) -> io::Result<()>,
) -> io::Result<()> {
    let path = dir.join("placement.v1");
    let file = if path.try_exists()? {
        if !path.symlink_metadata()?.is_file() {
            return Err(io::Error::other("invalid cluster placement file"));
        }
        File::open(&path)?
    } else {
        if fs::read_dir(dir)?.next().is_some() {
            return Err(io::Error::other("expected a fresh cluster directory"));
        }
        let mut file = File::create_new(&path)?;
        file.write_all(expected.as_bytes())?;
        file.rewind()?;
        file
    };
    let mut bytes = Vec::new();
    (&file)
        .take(expected.len() as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes != expected.as_bytes() {
        return Err(io::Error::other("cluster placement changed or incomplete"));
    }
    // A crashed creator can leave matching bytes visible in the page
    // cache without having synced either the file or its directory.
    sync(&file)?;
    sync(&File::open(dir)?)
}

#[derive(Clone)]
enum Authority {
    Local(Cache),
    Remote(Arc<Frontend>),
    // The serial binds owner proofs to one installed receipt lifecycle.
    Quorum(Arc<catalog::Catalog>, u64),
}

impl Cluster {
    fn local_actions(&self) -> Result<&Cache, Status> {
        match &self.actions {
            Authority::Local(cache) => Ok(cache),
            Authority::Remote(_) | Authority::Quorum(..) => {
                Err(Status::failed_precondition("local authority required"))
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Layout<'a> {
    Exact(&'a [String]),
    Current,
    Supervised(&'a str),
}

enum Role<'a> {
    Authority(Layout<'a>),
    Edge(u16),
    Following(u16),
}

pub(crate) async fn run(dir: &str, port: u16, groups: &[String]) -> Result<(), Box<dyn Error>> {
    launch(dir, port, Role::Authority(Layout::Exact(groups)), None).await
}

// On strict reopen the launcher owns only the original ordered triple.
// Later groups remain the responsibility of their external supervisors.
pub(crate) async fn supervised(dir: &str, port: u16, triple: &str) -> Result<(), Box<dyn Error>> {
    use std::os::fd::AsFd;
    let inherited = if std::env::var_os("FORGE_CLUSTER_SPOOL_DIR").is_some() {
        Some(File::from(std::io::stdin().as_fd().try_clone_to_owned()?))
    } else {
        None
    };
    let groups;
    let layout = if crate::require_existing_store()? {
        Layout::Supervised(triple)
    } else {
        groups = [triple.to_owned()];
        Layout::Exact(&groups)
    };
    launch(dir, port, Role::Authority(layout), inherited).await
}

// Appending capacity never changes the original owner identities. Capture
// the router's committed order before enabling automatic owner restarts.
#[cfg(target_os = "linux")]
pub(crate) fn supervised_ids(
    dir: &Path,
    triple: Ports,
    large: bool,
) -> Result<[[u8; 32]; 3], Box<dyn Error>> {
    let _guard = members::lock(dir, true)?;
    let base = read_base(dir, if large { large::manifest } else { manifest })?;
    if base != [triple] {
        return Err("supervised owner triple differs from base placement".into());
    }
    let members = members::Members::snapshot_profile(dir, &base, large)?;
    Ok(members
        .ids
        .get(..3)
        .ok_or("incomplete owner identities")?
        .try_into()?)
}

// Supervisors can use a stable command across live appends. The current
// mode never discovers, initializes or adopts an unprepared generation.
pub(crate) async fn current(dir: &str, port: u16) -> Result<(), Box<dyn Error>> {
    launch(dir, port, Role::Authority(Layout::Current), None).await
}

pub(crate) async fn edge(dir: &str, port: u16, authority: u16) -> Result<(), Box<dyn Error>> {
    launch(dir, port, Role::Edge(authority), None).await
}

pub(crate) async fn follow(dir: &str, port: u16, authority: u16) -> Result<(), Box<dyn Error>> {
    launch(dir, port, Role::Following(authority), None).await
}

// Trusted local routing fence, never a credential. Include the directory
// even if two independent authorities have enrolled identical storage.
fn action_pin(
    root: &Path,
    base: &[Ports],
    membership: &members::Members,
    port: u16,
) -> Result<String, Box<dyn Error>> {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::MetadataExt;
    let metadata = fs::metadata(root)?;
    let hash = Sha256::new()
        .chain_update(metadata.dev().to_le_bytes())
        .chain_update(metadata.ino().to_le_bytes())
        .chain_update(port.to_le_bytes())
        .chain_update(membership.encode(base)?)
        .finalize();
    Ok(format!("action-v1-{hash:x}"))
}

fn check_ports(
    groups: &[Ports],
    authority: u16,
    listener: u16,
    metrics_port: Option<u16>,
) -> Result<(), Box<dyn Error>> {
    if groups
        .iter()
        .flatten()
        .any(|&p| p == listener || p == authority)
    {
        return Err("router or action authority overlaps storage member".into());
    }
    if let Some(bound) = metrics_port
        && (bound == authority || groups.iter().flatten().any(|&p| p == bound))
    {
        return Err("router metrics cannot bind an owner port".into());
    }
    Ok(())
}

async fn metrics_listener() -> Result<Option<TcpListener>, Box<dyn Error>> {
    match std::env::var("FORGE_INVENTORY_PORT") {
        Ok(value) => Ok(Some(
            TcpListener::bind((Ipv4Addr::LOCALHOST, value.parse::<u16>()?)).await?,
        )),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn launch(
    dir: &str,
    port: u16,
    role: Role<'_>,
    inherited: Option<File>,
) -> Result<(), Box<dyn Error>> {
    let require_existing = crate::require_existing_store()?
        || matches!(
            role,
            Role::Authority(Layout::Current | Layout::Supervised(_))
        );
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    for key in [
        "FORGE_FRONTEND_METRICS_PORT",
        "FORGE_RETENTION",
        "FORGE_TRACK_OWNERS",
        "FORGE_SHARE_READS",
        "FORGE_PREFILL_SOURCE",
        "FORGE_REUSE_GAPS",
        "FORGE_MIN_FREE_BYTES",
        "FORGE_LARGE_BLOBS",
        "FORGE_CHUNK_MAPPING",
        "FORGE_LARGE_INVENTORY",
    ] {
        if std::env::var_os(key).is_some() {
            return Err(format!("{key} is unsupported on cluster routers").into());
        }
    }
    let local_verify = crate::local_verification()?;
    let following = matches!(role, Role::Following(_));
    if local_verify && !matches!(role, Role::Authority(_)) {
        return Err("local verification requires an owner or cluster authority".into());
    }
    let waves = match crate::limit("FORGE_CLUSTER_PARALLEL", 0)? {
        0 => None,
        1 => Some(Arc::default()),
        _ => return Err("FORGE_CLUSTER_PARALLEL must be 0 or 1".into()),
    };
    let early_fallback = match crate::limit("FORGE_CLUSTER_READ_FALLBACK", 0)? {
        0 => false,
        1 => true,
        _ => return Err("FORGE_CLUSTER_READ_FALLBACK must be 0 or 1".into()),
    };
    let tolerate_one = match crate::limit("FORGE_MIRROR_ACKS", 3)? {
        2 => true,
        3 => false,
        _ => return Err("expected two or three mirror acknowledgements".into()),
    };
    let edge_repair = match crate::limit("FORGE_EDGE_REPAIR", 0)? {
        0 => false,
        1 if tolerate_one => true,
        1 => return Err("edge repair requires FORGE_MIRROR_ACKS=2".into()),
        _ => return Err("FORGE_EDGE_REPAIR must be 0 or 1".into()),
    };
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    let root = Path::new(dir);
    let inventory = metrics_listener().await?;
    let ram = super::ram::Cache::from_env(inventory.is_some())?;
    let metrics_port = inventory
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()?
        .map(|a| a.port());
    let check_ports =
        |groups: &[Ports], authority| check_ports(groups, authority, address.port(), metrics_port);
    let spool = large::configure(root, edge_repair, early_fallback, inherited)?;
    let large_repair = spool.is_some() && tolerate_one;
    let mut lease = None;
    let (ports, snapshot, mut guard, authority_port) = match role {
        Role::Authority(Layout::Exact(groups)) if spool.is_some() => {
            let requested = layout(groups, address.port())?;
            check_ports(&requested, address.port())?;
            #[cfg(feature = "guest-lab")]
            crate::guest::validate(&requested)?;
            let (base, membership, guard) =
                large::enroll(root, &requested, require_existing).await?;
            (base, membership.into(), Some(guard), address.port())
        }
        Role::Authority(Layout::Exact(groups)) if !require_existing => {
            let requested = layout(groups, address.port())?;
            check_ports(&requested, address.port())?;
            let ports = if root.join("placement.v1").try_exists()? {
                read_layout(dir)?
            } else {
                Placement::initial(requested.len())?;
                requested.clone()
            };
            #[cfg(feature = "guest-lab")]
            crate::guest::validate(&ports)?;
            bind_layout(root, &ports)?;
            let (membership, guard) =
                members::open_authority(root, &ports, &requested, false).await?;
            if membership.ports(&ports)? != requested {
                return Err("cluster groups differ from committed membership".into());
            }
            (ports, membership.into(), Some(guard), address.port())
        }
        Role::Authority(groups) => {
            let guard = members::lock(root, true)?;
            // A supervised reopen owns only the original triple. The
            // committed membership may also include externally managed
            // groups appended while serving. Select the profile from the
            // operator request, never by probing a second format on error.
            let large = spool.is_some();
            let ports = read_base(root, if large { large::manifest } else { manifest })?;
            guard.sync_all()?;
            let snapshot = if large {
                members::Members::load_profile(root, &ports, true)?.into()
            } else {
                replacement::AuthorityMembership::load(root, &ports)?
            };
            let committed = snapshot.members().ports(&ports)?;
            check_ports(&committed, address.port())?;
            #[cfg(feature = "guest-lab")]
            crate::guest::validate(&committed)?;
            // Validate the operator's placement under the same guard as
            // the membership read. A grown layout never changes its base.
            match groups {
                Layout::Exact(requested) if layout(requested, address.port())? != committed => {
                    return Err("cluster groups differ from committed membership".into());
                }
                Layout::Supervised(triple)
                    if layout(&[triple.to_owned()], address.port())? != ports =>
                {
                    return Err("supervised owner triple differs from base placement".into());
                }
                _ => {}
            }
            (ports, snapshot, Some(guard), address.port())
        }
        Role::Edge(authority) | Role::Following(authority) => {
            if following && edge_repair {
                return Err("live edges delegate repair to the authority".into());
            }
            if (tolerate_one && !edge_repair && !following)
                || authority == 0
                || authority == address.port()
            {
                return Err(
                    "edge requires strict acknowledgements unless edge repair is enabled, and a separate action authority".into(),
                );
            }
            let guard = if following {
                let (index, guard) = live::Follower::open(root)?;
                lease = Some(index);
                guard
            } else {
                Some(members::lock(root, true)?)
            };
            let ports = read_layout(dir)?;
            let membership = members::Members::snapshot(root, &ports)?;
            check_ports(&membership.ports(&ports)?, authority)?;
            (ports, membership.into(), guard, authority)
        }
    };
    let membership = snapshot.members();
    let placement = membership
        .placements(&ports)?
        .pop()
        .ok_or("missing placement")?;
    // Probe large owners before accepting the action-store receipt. Standard
    // peers are built after recovery identifies any retired slot.
    let large_peers = if spool.is_some() {
        let mut peers = membership.connect(&ports)?;
        members::require_large_members(&mut peers, require_existing, local_verify).await?;
        Some(peers)
    } else {
        None
    };
    let pin = action_pin(root, &ports, membership, authority_port)?;
    let follower_pin = if spool.is_none() && !edge_repair && !matches!(role, Role::Edge(_)) {
        Some(live::follower_pin(
            root,
            authority_port,
            tolerate_one,
            membership,
        )?)
    } else {
        None
    };
    let replacement_profile = spool.is_none() && tolerate_one && !edge_repair && ram.is_none();
    let (store, masked, replacement_lease) = if matches!(role, Role::Authority(_)) {
        // Read large debt with its own size policy even during strict
        // rollback. The check below rejects a nonempty backlog before
        // serving and distinguishes valid debt from a corrupt row.
        let mut store = if spool.is_some() {
            forge_service::store::Store::open_large_authority(
                root,
                crate::limit("FORGE_MAX_BYTES", 1 << 30)?,
                crate::limit("FORGE_MAX_OBJECTS", 65536)?,
                crate::limit("FORGE_MAX_PARTS", 262144)?,
                require_existing,
            )?
        } else {
            crate::open_local_store_mode(dir, require_existing)?
        };
        let lease = if require_existing
            && replacement_profile
            && (snapshot.intent().is_some() || store.replacement_state()?.active.is_some())
        {
            // The database lock excludes another authority. Drain direct edge
            // placement leases and validate again across the lock change.
            drop(guard.take());
            let lease = replacement::PlacementLease::acquire(root)?;
            if lease.load(&ports)? != snapshot {
                return Err("replacement membership changed during placement drain".into());
            }
            Some(lease)
        } else {
            None
        };
        let masked = replacement::reopen_authority(
            &mut store,
            &snapshot,
            &ports,
            require_existing,
            replacement_profile,
        )?;
        (Some(store), masked, lease.filter(|_| masked.is_some()))
    } else {
        (None, None, None)
    };
    let slot = masked.map(|record| {
        let plan = record.intent.plan;
        (usize::from(plan.group), usize::from(plan.slot))
    });
    let peers = match large_peers {
        Some(peers) => peers,
        None => membership.connect_masked(&ports, slot)?,
    };
    let follower_pin = follower_pin.filter(|_| slot.is_none());
    let (notify, failed) = tokio::sync::oneshot::channel();
    let mut server = None;
    let mut debt = None;
    let (actions, recover, admission) = match role {
        Role::Authority(_) => {
            let mut store = store.expect("local authority store opened");
            store.on_commit_failure(move || {
                let _ = notify.send(());
            });
            if edge_repair {
                let endpoint = edge_repair::Endpoint::new(pin.clone())?;
                let socket = endpoint.bind()?;
                server = Some((endpoint, socket));
            }
            // Retirement is fenced for the entire local store during an
            // intent. Leave all tickets queued without issuing repair I/O.
            let recover = tolerate_one || !store.pending_repairs(None)?.is_empty();
            if spool.is_some() && !large_repair && recover {
                return Err("large cluster cannot admit pending repairs".into());
            }
            let admission = crate::incoming::AdmissionLayer::default()
                .with_action_pin(Some(pin.parse()?))
                .with_follower_pin(follower_pin.as_deref().map(str::parse).transpose()?);
            (Authority::Local(Cache::new(store)), recover, admission)
        }
        Role::Edge(_) | Role::Following(_) => {
            if following {
                repair_status::confirm_route(root, &pin, follower_pin.as_deref()).await?;
            } else {
                repair_status::confirm(root, &pin).await?;
            }
            if edge_repair {
                let endpoint = edge_repair::Endpoint::new(pin.clone())?;
                endpoint.send(debt_wire::Request::Probe).await?;
                debt = Some(Arc::new(endpoint));
            }
            // Share the router's unary/body budget, including cancelled action RPCs.
            let authority = Frontend {
                // The daemon bounds the entire inbound request. A delegate
                // may visit several groups, so allow its full RPC budget.
                upstream_timeout: if following {
                    crate::RPC_TIMEOUT
                } else {
                    super::OWNER_TIMEOUT
                },
                owner: connect_owner(authority_port)?,
                replica: Some(follower_pin.as_deref().unwrap_or(&pin).parse()?),
                ..peers[0][0].clone()
            };
            (
                Authority::Remote(Arc::new(authority)),
                false,
                Default::default(),
            )
        }
    };
    let router = Cluster {
        staging: None,
        ledger_generation: large_repair.then_some(membership.generation),
        debt,
        tolerate_one,
        early_fallback,
        local_verify,
        spool,
        ram,
        proofs: Arc::default(),
        waves,
        rotation: Arc::new(rotation::Rotation::new(peers.len())),
        metrics: inventory
            .as_ref()
            .map(|_| Arc::new(metrics::Metrics::new(peers.len()))),
        shards: Arc::new(peers),
        actions,
        placement: Arc::new(placement),
    };
    let routes = live::Router::new(live::Route {
        cluster: router.clone(),
        generation: membership.generation,
        fingerprint: repair_status::fingerprint(membership, &ports)?,
        action_pin: pin,
        follower_pin,
        follower: lease.map(|index| {
            Arc::new(live::Follower::new(
                index,
                ports.clone(),
                membership.clone(),
                authority_port,
                address.port(),
                metrics_port,
            ))
        }),
    });
    let mut growth = None;
    if matches!(role, Role::Authority(_)) {
        if !edge_repair {
            growth = Some(live::Coordinator::bind(
                root,
                &ports,
                address.port(),
                metrics_port,
                &routes,
                &admission,
                replacement_lease,
            )?);
        }
        if (router.spool.is_none() || large_repair)
            && let Err(error) = repair_status::start(root, &routes)
        {
            eprintln!("repair status listener unavailable ({error})");
        }
    }
    // Masked authority keeps the exclusive lock through service and drain.
    // Static edges keep their shared lock. Live edges lease per direct read.
    if slot.is_none() && !matches!(role, Role::Edge(_)) {
        drop(guard.take());
    }
    if shutdown.requested().await {
        return Ok(());
    }
    if let Some(inventory) = inventory {
        let metrics_router = routes.clone();
        println!("{address} inventory={}", inventory.local_addr()?);
        let pages = crate::cluster_dashboard()?.then(|| dashboard::Dashboard::new(routes.clone()));
        tokio::spawn(super::metrics_http::serve_with_pages(
            inventory,
            move |out| {
                let route = metrics_router.snapshot();
                route
                    .cluster
                    .metrics
                    .as_ref()
                    .expect("configured inventory")
                    .render_with_ram(route.cluster.ram.as_deref(), out)
            },
            pages,
        ));
    } else {
        println!("{address}");
    }
    tokio::select! {
        result = edge_repair::serve(server, router.clone()) => {
            result?;
            Err("edge repair listener stopped".into())
        }
        _=routes.recover(), if recover => Err("repair worker stopped".into()),
        result = live::serve(growth) => result,
        result = crate::serve(shutdown, listener, routes.clone(), admission,None) => result,
        Ok(()) = failed => Err("uncertain action commit, restart required".into()),
    }
}

fn connect_owner(port: u16) -> Result<Arc<owner::Owner>, Box<dyn Error>> {
    connect_owner_masked(port, false)
}

fn connect_owner_masked(port: u16, masked: bool) -> Result<Arc<owner::Owner>, Box<dyn Error>> {
    let endpoint = Channel::from_shared(format!("http://127.0.0.1:{port}"))?
        .buffer_size(8)
        .connect_timeout(Duration::from_secs(2));
    Ok(if masked {
        owner::Owner::with_mask(endpoint, port, true)
    } else {
        owner::Owner::new(endpoint, port)
    })
}

fn connect(ports: Vec<Ports>) -> Result<Vec<[Frontend; 3]>, Box<dyn Error>> {
    connect_masked(ports, None)
}

fn connect_masked(
    ports: Vec<Ports>,
    masked: Option<(usize, usize)>,
) -> Result<Vec<[Frontend; 3]>, Box<dyn Error>> {
    if masked.is_some_and(|(group, member)| group >= ports.len() || member >= 3) {
        return Err("masked owner is outside membership".into());
    }
    let mut peers = Vec::new();
    let mut pools: Option<Frontend> = None;
    for (group, ports) in ports.into_iter().enumerate() {
        let mut triple = Vec::new();
        for (member, port) in ports.into_iter().enumerate() {
            // Every destination shares the same body and transfer budgets.
            let owner = connect_owner_masked(port, masked == Some((group, member)))?;
            let peer = match &pools {
                None => Frontend::new(owner, false),
                Some(first) => Frontend {
                    owner,
                    ..first.clone()
                },
            };
            pools.get_or_insert_with(|| peer.clone());
            triple.push(peer);
        }
        peers.push(triple.try_into().map_err(|_| "incomplete replica set")?);
    }
    Ok(peers)
}

pub(crate) async fn repair_one(
    dir: &str,
    key: [u8; 32],
    size: u64,
) -> Result<usize, Box<dyn Error>> {
    let root = Path::new(dir);
    let _guard = members::lock(root, true)?;
    let ports = read_layout(dir)?;
    let membership = members::Members::load(root, &ports)?;
    let placement = membership
        .placements(&ports)?
        .pop()
        .ok_or("missing placement")?;
    let peers = membership.connect(&ports)?;
    let members = &peers[placement.route(&key)];
    Ok(repair::repair(members, key, size).await?)
}

fn read_layout(dir: &str) -> Result<Vec<Ports>, Box<dyn Error>> {
    read_base(Path::new(dir), manifest)
}

// Read the immutable initial groups. The membership file supplies all
// later additions. Each caller selects the only format it can serve.
fn read_base(
    dir: &Path,
    encode: fn(&[Ports]) -> io::Result<String>,
) -> Result<Vec<Ports>, Box<dyn Error>> {
    let path = dir.join("placement.v1");
    if !path.symlink_metadata()?.is_file() {
        return Err("expected a cluster placement file".into());
    }
    let mut text = String::new();
    File::open(&path)?.take(1025).read_to_string(&mut text)?;
    if text.len() > 1024 {
        return Err("invalid placement length".into());
    }
    let ports: Vec<Ports> = serde_json::from_str(text.lines().nth(1).ok_or("missing layout")?)?;
    let args: Vec<_> = ports
        .iter()
        .map(|[a, b, c]| format!("{a},{b},{c}"))
        .collect();
    let validated = layout(&args, 0)?;
    Placement::initial(validated.len())?;
    if text != encode(&validated)? {
        return Err("invalid placement revision or checksum".into());
    }
    Ok(validated)
}

impl Cluster {
    // Compact confirmations on large owners only accelerate action lookups.
    // Publication, copy and repair still require the full streaming proof,
    // including for small objects stored alongside large files.
    fn verify_mutations_at_owner(&self) -> bool {
        self.local_verify && self.spool.is_none()
    }

    fn shard(&self, key: &[u8; 32]) -> usize {
        self.placement.route(key)
    }

    fn transport(&self) -> &Frontend {
        &self.shards[0][0]
    }
}

#[tonic::async_trait]
impl Capabilities for Cluster {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        scope(&request.get_ref().instance_name, 0, 0)?;
        let mut reply = crate::capabilities();
        if self.spool.is_some()
            && let Some(cas) = &mut reply.cache_capabilities
        {
            cas.max_cas_blob_size_bytes = forge_service::store::LARGE_OBJECT_LIMIT as i64;
        }
        Ok(Response::new(reply))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn interrupted_creation_requires_both_syncs_even_for_matching_bytes() {
        use std::cell::Cell;
        for fail_at in [1, 2] {
            let dir = crate::cas_dir::Dir::new();
            let ports = [[1, 2, 3]];
            for _ in 0..2 {
                let calls = Cell::new(0);
                let result = bind_layout_with(&dir.0, &ports, |file| {
                    calls.set(calls.get() + 1);
                    assert_eq!(file.metadata()?.is_dir(), calls.get() == 2);
                    if calls.get() == fail_at {
                        return Err(io::Error::other("injected sync error"));
                    }
                    file.sync_all()
                });
                assert!(result.is_err());
                assert_eq!(calls.get(), fail_at);
            }
            bind_layout(&dir.0, &ports).unwrap();
        }
    }

    #[test]
    fn topology_requires_complete_disjoint_mirrors_and_stable_order() {
        for invalid in ["1,2", "1,2,3,4", "0,2,3", "1,1,3", "1,2,7"] {
            assert!(layout(&[invalid.into()], 7).is_err());
        }
        let valid = ["1,2,3".into(), "4,5,6".into()];
        let ports = layout(&valid, 7).unwrap();
        assert!(layout(&[valid[0].clone(), valid[0].clone()], 7).is_err());
        assert!(layout(&[], 7).is_err());
        let dir = crate::cas_dir::Dir::new();
        bind_layout(&dir.0, &ports).unwrap();
        bind_layout(&dir.0, &ports).unwrap();
        let mut changed = ports;
        changed.reverse();
        assert!(bind_layout(&dir.0, &changed).is_err());
        fs::write(dir.0.join("placement.v1"), b"forge-static-v1").unwrap();
        assert!(bind_layout(&dir.0, &changed).is_err());
    }
}
