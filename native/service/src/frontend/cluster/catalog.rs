//! Shared cluster profile. The same owners serve the bytes. A
//! quorum receipt is the publication point for a whole object, and the
//! only mutable action state is in the same replicated catalog.
mod capacity;
pub(crate) use capacity::{capacity as quorum_capacity, summary as quorum_summary};
mod inventory;
pub(crate) use inventory::inventory as quorum_inventory;
mod client;
mod config;
mod credits;
pub(super) mod growth;
mod hints;
mod large;
mod ledger;
mod nearby;
mod operations;
pub(super) use operations::ActionLookup;
mod pressure;
pub(crate) use pressure::run as quorum_action_pressure;
mod turnover;
pub(crate) use turnover::{
    run as quorum_turnover, run_large as quorum_large_turnover,
    run_large_sweep as quorum_large_sweep,
};
mod reclaim;
pub(crate) use reclaim::reclaim as quorum_reclaim;
#[cfg(target_os = "linux")]
pub(super) mod pool;
mod record;
mod routes;
mod routing;
mod wire;

use super::{Authority, Cluster, Placement, layout, members::Members, rotation};
use client::Client;
use config::Config;
use record::{USAGE_KEY, Usage};
use sha2::{Digest, Sha256};
use std::{error::Error, io, net::Ipv4Addr, path::Path, sync::Arc};
use tokio::net::TcpListener;
use tonic::Status;
use wire::{Compare, Op, Txn};

const CONFIG: &[u8] = b"/forge/v1/config";

pub(crate) async fn retire_action(
    file: &str,
    key: record::Key,
    size: u64,
    revision: i64,
) -> Result<(), Box<dyn Error>> {
    use std::io::Write;

    let catalog = growth::open(file, Role::Operator).await?;
    catalog.retire_action_at(key, size, revision).await?;
    writeln!(io::stdout().lock(), "retired action revision={revision}")?;
    Ok(())
}

// ByteStream releases transfer memory before publication. Keep its voter
// transactions independent even when other streamed uploads are stalled.
#[derive(Clone, Copy)]
pub(super) enum Publication<'a> {
    Batch(&'a [(record::Key, u64)]),
    Stream(&'a [(record::Key, u64); 1]),
}

pub(super) struct Catalog {
    client: Client,
    // Process-local, never carries payloads or durable metadata across revisions.
    publications: operations::gather::Gather,
    hints: hints::Hints,
    // Admit a bounded number of complete batch write sequences per router.
    // Every outbound body still reserves its own transport permit.
    pub(super) batch_writers: Arc<tokio::sync::Semaphore>,
    pub(super) singletons: super::cas::singletons::Queue,
    config: Vec<u8>,
    fingerprint: [u8; 32],
    base: Config,
    listener: u16,
    observer: Option<(u16, Arc<super::metrics::Metrics>)>,
    // Process-local verification policy. Never encoded in the catalog.
    local_verify: bool,
    compact_large_repairs: bool,
    allow_degraded_actions: bool,
    nearby: nearby::Owners,
    installed: std::sync::RwLock<Option<Arc<routing::Epoch>>>,
}

pub(in crate::frontend::cluster) struct RepairPage {
    pub(in crate::frontend::cluster) revision: i64,
    pub(in crate::frontend::cluster) tickets: std::collections::BTreeMap<(record::Key, u64), i64>,
    pub(in crate::frontend::cluster) more: bool,
}

impl Catalog {
    pub(in crate::frontend::cluster) fn large(&self) -> bool {
        self.base.members.large
    }

    // Large routers may ask an owner to verify action outputs in place.
    // Never pass this option on to CAS, publication or repair operations.
    pub(in crate::frontend::cluster) fn large_action_proofs(&self) -> bool {
        self.large() && self.local_verify
    }

    pub(in crate::frontend::cluster) fn compact_large_repairs(&self) -> bool {
        self.compact_large_repairs && self.base.two_copy && self.large() && self.local_verify
    }

    pub(super) fn degraded_actions(&self) -> bool {
        self.allow_degraded_actions && self.base.two_copy && self.large()
    }

    // An unmarked two-ack catalog can activate protected retirement while
    // a lookup is still reading its owners. Fence that lookup too.
    pub(super) fn fence_action_hits(&self) -> bool {
        self.base.two_copy || self.large()
    }

    #[cfg(test)]
    pub(super) fn queued_singletons(&self) -> usize {
        self.singletons.len()
    }

    fn new(config: &Config) -> io::Result<Self> {
        let client = Client::pinned(config.endpoints, config.cluster_id, config.member_ids);
        let base = config.clone();
        let config = config.encode()?;
        let fingerprint = Sha256::digest(&config).into();
        Ok(Self {
            client,
            publications: operations::gather::Gather::new(base.striped),
            batch_writers: Arc::new(tokio::sync::Semaphore::new(3)),
            singletons: Default::default(),
            hints: Default::default(),
            config,
            fingerprint,
            base,
            listener: 0,
            observer: None,
            local_verify: false,
            compact_large_repairs: false,
            allow_degraded_actions: false,
            nearby: Default::default(),
            installed: Default::default(),
        })
    }

    async fn initialize(&self) -> Result<(), Status> {
        // If a process dies between the commit and the local sync, a
        // repeat with identical ports and identities may recover the file.
        // A different configuration can never take over a used namespace.
        let mut init = Txn {
            failure: Vec::new(),
            conditions: vec![Compare::missing(CONFIG), Compare::missing(USAGE_KEY)],
            ops: vec![
                Op::put(CONFIG.to_vec(), self.config.clone()),
                Op::put(USAGE_KEY.to_vec(), Usage::default().encode()),
            ],
        };
        if self.base.striped {
            init.ops[1] = Op::put(USAGE_KEY.to_vec(), ledger::encode_actions(Usage::default()));
            for id in 0..ledger::LANES {
                let key = ledger::key(id);
                init.conditions.push(Compare::missing(&key));
                init.ops
                    .push(Op::put(key, ledger::Slots::initial().encode(id)));
            }
        }
        if self.base.two_copy {
            init.conditions.push(Compare::missing(record::DEBT_COUNT));
            init.ops
                .push(Op::put(record::DEBT_COUNT.to_vec(), record::count_bytes(0)));
        }
        self.client.transact(init).await?;
        self.ready().await
    }
}

// Give admission tests a real local quorum role without contacting voters.
#[cfg(test)]
pub(super) fn batch_wait_catalog(groups: Vec<super::Ports>, two_copy: bool) -> Arc<Catalog> {
    let ids = (1..=groups.len() * 3).map(|id| [id as u8; 32]).collect();
    Arc::new(
        Catalog::new(&Config {
            cluster_id: 100,
            member_ids: [1, 2, 3],
            endpoints: [19901, 19902, 19903],
            groups,
            two_copy,
            striped: false,
            members: Members {
                large: false,
                generation: 1,
                ids,
                added: Vec::new(),
            },
        })
        .unwrap(),
    )
}

impl Cluster {
    pub(super) fn receipt_serial(&self) -> u64 {
        match &self.actions {
            Authority::Quorum(_, serial) => *serial,
            _ => 0,
        }
    }

    pub(super) fn catalog(&self) -> Option<&Catalog> {
        match &self.actions {
            Authority::Quorum(catalog, _) => Some(catalog),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Router,
    CopyWorker,
    Append,
    AppendWorker,
    RecoveryWorker,
    Inspect,
    Operator,
    ActionPressure,
    LargeTurnover,
}

struct Policy {
    two_copy: bool,
    // None distinguishes an ordinary strict router from an explicit
    // request on a profile that does not support this option.
    degraded_actions: Option<bool>,
    serving: bool,
    local_verify: bool,
    compact_large_repairs: bool,
    nearby: nearby::Owners,
}

fn action_acks(value: &std::ffi::OsStr) -> Result<bool, &'static str> {
    match value.to_str() {
        Some("2") => Ok(true),
        Some("3") => Ok(false),
        _ => Err("FORGE_LARGE_ACTION_ACKS must be 2 or 3"),
    }
}

fn large_repair_verify(value: &std::ffi::OsStr) -> Result<bool, &'static str> {
    match value.to_str() {
        Some("0") => Ok(false),
        Some("1") => Ok(true),
        _ => Err("FORGE_LARGE_REPAIR_VERIFY must be 0 or 1"),
    }
}

fn policy(role: Role) -> Result<Policy, Box<dyn Error>> {
    if role != Role::Router {
        if std::env::var_os("FORGE_INVENTORY_PORT").is_some() {
            return Err("FORGE_INVENTORY_PORT requires a serving quorum router".into());
        }
        for name in [
            "FORGE_FRONTEND_RAM_BYTES",
            "FORGE_FRONTEND_RAM_ADMISSION",
            "FORGE_FRONTEND_RAM_COALESCE",
        ] {
            if std::env::var_os(name).is_some() {
                return Err(format!("{name} requires a serving quorum router").into());
            }
        }
    }
    let two_copy = match crate::limit("FORGE_MIRROR_ACKS", 3)? {
        2 => true,
        3 => false,
        _ => return Err("quorum routers require two or three mirror acknowledgements".into()),
    };
    for name in [
        "FORGE_FRONTEND_METRICS_PORT",
        "FORGE_RETENTION",
        "FORGE_TRACK_OWNERS",
        "FORGE_SHARE_READS",
        "FORGE_PREFILL_SOURCE",
        "FORGE_REUSE_GAPS",
        "FORGE_MIN_FREE_BYTES",
        "FORGE_EDGE_REPAIR",
        "FORGE_REQUIRE_EXISTING_STORE",
        "FORGE_LARGE_BLOBS",
        "FORGE_CHUNK_MAPPING",
        "FORGE_LARGE_INVENTORY",
        "FORGE_CLUSTER_PARALLEL",
        "FORGE_CLUSTER_READ_FALLBACK",
    ] {
        if std::env::var_os(name).is_some() {
            return Err(format!("{name} is unsupported on quorum routers").into());
        }
    }
    let local_verify = crate::local_verification()?;
    // Only local serving routers can opt into large action proofs.
    // Guest copy workers opt in separately for the growth experiment.
    let serving = role == Role::Router;
    #[cfg(feature = "guest-lab")]
    let serving = serving && !crate::guest::router_active();
    if local_verify
        && !serving
        && !matches!(
            role,
            Role::CopyWorker | Role::AppendWorker | Role::RecoveryWorker
        )
    {
        return Err("FORGE_LOCAL_VERIFY is unsupported for this quorum role".into());
    }
    let degraded_actions = std::env::var_os("FORGE_LARGE_ACTION_ACKS")
        .as_deref()
        .map(action_acks)
        .transpose()?;
    if degraded_actions.is_some() && !serving {
        return Err("FORGE_LARGE_ACTION_ACKS requires a local quorum router or pool".into());
    }
    let nearby = nearby::Owners::parse(std::env::var_os("FORGE_NEAR_OWNER_IDS").as_deref())?;
    let repair_verify = std::env::var_os(crate::LARGE_REPAIR_VERIFY);
    if repair_verify.is_some() && !serving {
        return Err("FORGE_LARGE_REPAIR_VERIFY requires a local quorum router or pool".into());
    }
    let compact_large_repairs = repair_verify
        .as_deref()
        .map(large_repair_verify)
        .transpose()?
        .unwrap_or(false);
    if compact_large_repairs && !local_verify {
        return Err("FORGE_LARGE_REPAIR_VERIFY requires FORGE_LOCAL_VERIFY=1".into());
    }
    if compact_large_repairs && !two_copy {
        return Err("FORGE_LARGE_REPAIR_VERIFY requires FORGE_MIRROR_ACKS=2".into());
    }
    Ok(Policy {
        degraded_actions,
        nearby,
        two_copy,
        serving,
        local_verify,
        compact_large_repairs,
    })
}

fn bootstrap(path: &Path, policy: &Policy) -> Result<Config, Box<dyn Error>> {
    let config = Config::load(path)?;
    if policy.degraded_actions.is_some() && (!config.members.large || !config.two_copy) {
        return Err("FORGE_LARGE_ACTION_ACKS requires a shared large catalog".into());
    }
    if policy.compact_large_repairs && (!config.members.large || !config.two_copy) {
        return Err("FORGE_LARGE_REPAIR_VERIFY requires a shared large two-ack catalog".into());
    }
    if config.two_copy != policy.two_copy {
        return Err("FORGE_MIRROR_ACKS must match the immutable catalog configuration".into());
    }
    #[cfg(feature = "guest-lab")]
    crate::guest::validate_catalog_profile(config.members.large)?;
    if config.members.large && policy.local_verify && !policy.serving {
        return Err(
            "large catalog requires streamed verification, unset FORGE_LOCAL_VERIFY".into(),
        );
    }
    Ok(config)
}

pub(crate) enum CatalogProfile {
    Standard,
    Large,
    Striped,
}

pub(crate) async fn init(
    file: &str,
    endpoints: &str,
    groups: &[String],
    profile: CatalogProfile,
) -> Result<(), Box<dyn Error>> {
    let large = matches!(profile, CatalogProfile::Large);
    let two_copy = policy(Role::Operator)?.two_copy;
    if large && (!two_copy || !matches!(groups.len(), 1 | 2)) {
        return Err(
            "quorum-init-large requires FORGE_MIRROR_ACKS=2 and one or two owner groups".into(),
        );
    }
    let path = Path::new(file);
    match path.symlink_metadata() {
        Ok(_) => return Err("catalog configuration already exists".into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    let endpoints = layout(&[endpoints.to_owned()], 0)?[0];
    let groups = layout(groups, 0)?;
    #[cfg(feature = "guest-lab")]
    crate::guest::validate_catalog(endpoints, &groups)?;
    Placement::initial(groups.len())?;
    if groups.iter().flatten().any(|port| endpoints.contains(port)) {
        return Err("catalog and owner ports must be distinct".into());
    }
    let (cluster_id, member_ids) = Client::discover(endpoints).await?;
    let members = Members::discover_profile(&groups, large).await?;
    let config = Config {
        striped: matches!(profile, CatalogProfile::Striped),
        two_copy,
        cluster_id,
        member_ids,
        endpoints,
        groups,
        members,
    };
    if large {
        large::enroll(&config).await?;
    }
    Catalog::new(&config)?.initialize().await?;
    config.save(path)?;
    Ok(())
}

pub(crate) async fn run(file: &str, port: u16) -> Result<(), Box<dyn Error>> {
    let policy = policy(Role::Router)?;
    let config = bootstrap(Path::new(file), &policy)?;
    config.validate(port)?;
    #[cfg(feature = "guest-lab")]
    crate::guest::validate_catalog(config.endpoints, &config.groups)?;
    let spool = large::router_spool(&config)?;
    let shutdown = crate::shutdown::Shutdown::install()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    serve_config(config, policy, shutdown, listener, spool).await
}

async fn serve_config(
    config: Config,
    policy: Policy,
    shutdown: crate::shutdown::Shutdown,
    listener: TcpListener,
    spool: Option<crate::frontend::spool_lease::SpoolLease>,
) -> Result<(), Box<dyn Error>> {
    if config.members.large != spool.is_some() {
        return Err("scratch lease must match the immutable catalog profile".into());
    }
    let addr = listener.local_addr()?;
    config.validate(addr.port())?;
    let mut catalog = Catalog::new(&config)?;
    catalog.listener = addr.port();
    // All epoch snapshots inherit this setting, including the successor
    // checked during a live change in placement.
    catalog.local_verify = policy.local_verify;
    // Compact repair requires local verification, so the existing large
    // startup check also probes the verifier on each reachable pinned owner.
    catalog.compact_large_repairs = policy.compact_large_repairs;
    catalog.nearby = policy.nearby;
    catalog.allow_degraded_actions = policy.degraded_actions.unwrap_or(false);
    let inventory = super::metrics_listener().await?;
    let ram = super::super::ram::Cache::from_env(inventory.is_some())?;
    if let Some(listener) = &inventory {
        let port = listener.local_addr()?.port();
        config.validate(port)?;
        catalog.observer = Some((port, Arc::new(super::metrics::Metrics::catalog_bank())));
    }
    catalog.client.check_membership().await?;
    catalog.ready().await?;
    let mut router = base_router(Arc::new(catalog))?;
    router.spool = spool;
    router.ram = ram.clone();
    let (view, revision) = router.routed()?;
    if config.members.large {
        // Prove the installed pins, including appended and replaced owners.
        large::check_owners(view.destination().unwrap_or(&view)).await?;
        let (head, _) = router
            .catalog()
            .expect("quorum router")
            .repair_snapshot()
            .await?;
        if head.epoch.revision != revision {
            return Err("large catalog placement changed during startup; retry startup".into());
        }
    }
    drop(view);
    if let Some(inventory) = inventory {
        let metrics = router.metrics.clone().expect("configured quorum listener");
        println!("{addr} inventory={}", inventory.local_addr()?);
        tokio::spawn(super::super::metrics_http::serve(inventory, move |out| {
            metrics.render_with_ram(ram.as_deref(), out)
        }));
    } else {
        println!("{addr}");
    }
    let serving = crate::serve(shutdown, listener, router.clone(), Default::default(), None);
    if !config.two_copy {
        return serving.await;
    }
    tokio::select! {
        result=serving=>result,
        ()=router.recover_catalog()=>Err("catalog repair stopped".into())
    }
}

fn base_router(catalog: Arc<Catalog>) -> Result<Cluster, Box<dyn Error>> {
    let config = &catalog.base;
    let peers = config.connect_members()?;
    Ok(Cluster {
        staging: None,
        ledger_generation: None,
        debt: None,
        tolerate_one: config.two_copy,
        early_fallback: false,
        local_verify: catalog.local_verify && !config.members.large,
        spool: None,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: catalog.nearby.rotation(&config.members.ids),
        metrics: catalog.observer.as_ref().map(|(_, bank)| bank.clone()),
        placement: Arc::new(Placement::initial(peers.len())?),
        shards: Arc::new(peers),
        actions: Authority::Quorum(catalog, 0),
    })
}
