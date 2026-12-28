//! One write destination per digest for rebuildable data. Edges check the
//! full closure on reads. During growth, only moved keys have historical
//! read locations. Edges never retry a write on another owner.
mod actions;
mod authority;
mod capacity;
mod cas;
mod growth;
mod handoff;
mod large;
mod layout;
mod profiles;
mod records;
#[cfg(test)]
mod recovery_tests;
mod replacement;
mod replacement_probe;
mod roster;
mod stream;
mod turnover;

use super::{Capabilities, Frontend, Placement, api, connect_owner, members};
use crate::{Cache, incoming, scope};
use authority::Authority;
use growth::Routes;
use layout::Profile;
use roster::Roster;
use std::{error::Error, net::Ipv4Addr, path::Path, sync::Arc};
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

type Result<T, E = Box<dyn Error>> = std::result::Result<T, E>;

#[derive(Clone)]
struct Disposable {
    // One resident budget per public process, independent of owner count.
    ram: Option<Arc<crate::frontend::ram::Cache>>,
    owners: Arc<[Frontend]>,
    placement: Arc<Placement>,
    actions: records::Records,
    growth: Option<Arc<growth::Switch>>,
    local_verify: bool,
    spool: Option<crate::frontend::spool_lease::SpoolLease>,
    handoff: Option<handoff::Handoff>,
}

pub(super) async fn proof_until<T>(
    deadline: tokio::time::Instant,
    check: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let expired = || Status::deadline_exceeded("owner timed out");
    if tokio::time::Instant::now() >= deadline {
        return Err(expired());
    }
    let result = tokio::time::timeout_at(deadline, check)
        .await
        .map_err(|_| expired())?;
    // timeout_at polls the inner future first. A late receipt must not
    // authorize a hit, nor may late absence select a historical owner.
    if tokio::time::Instant::now() >= deadline {
        return Err(expired());
    }
    result
}

impl Disposable {
    fn admission(&self) -> incoming::AdmissionLayer {
        // A large edge always owns a spool. Keep its transfer limits and
        // immediate refusal policy separate from the standard read queues.
        if self.spool.is_some() {
            incoming::AdmissionLayer::default()
        } else {
            incoming::AdmissionLayer::public_reads()
        }
    }

    fn routes(&self) -> Routes {
        if let Some(switch) = &self.growth
            && let Some(routes) = switch.routes()
        {
            return routes;
        }
        Routes::base(self.owners.clone(), self.placement.clone())
    }

    // A protected download cannot wait for a recency fill. Keep leases
    // separate and never publish handoff bytes to the recency cache.
    fn cached_read(
        &self,
        edge: crate::action_record::Edge,
        hot: impl FnOnce(prost::bytes::Bytes) -> prost::bytes::Bytes,
    ) -> Option<prost::bytes::Bytes> {
        self.handoff
            .as_ref()
            .and_then(|hold| hold.lookup(edge))
            .or_else(|| self.ram.as_ref()?.lookup(edge).map(hot))
    }

    fn transport(&self) -> &Frontend {
        // All owner channels share this router's admission pools.
        &self.owners[0]
    }
}

#[tonic::async_trait]
impl Capabilities for Disposable {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> Result<Response<api::ServerCapabilities>, Status> {
        scope(&request.get_ref().instance_name, 0, 0)?;
        let mut reply = crate::capabilities();
        if self.spool.is_some()
            && let Some(cas) = reply.cache_capabilities.as_mut()
        {
            cas.max_cas_blob_size_bytes = forge_service::store::LARGE_OBJECT_LIMIT as i64;
        }
        Ok(Response::new(reply))
    }
}

fn ram_setting(setting: &std::ffi::OsStr) -> bool {
    matches!(
        setting.to_str(),
        Some(
            "FORGE_FRONTEND_RAM_BYTES"
                | "FORGE_FRONTEND_RAM_ADMISSION"
                | "FORGE_FRONTEND_RAM_COALESCE"
        )
    )
}

pub(crate) async fn command(name: &str, args: &[String]) -> Result<()> {
    // Do not silently reinterpret a replicated or retaining configuration
    // as a disposable one. Directory output parsing is configured in main.
    for (setting, _) in std::env::vars_os() {
        if setting.as_encoded_bytes().starts_with(b"FORGE_")
            && !(matches!(
                name,
                "disposable-router" | "disposable-edge" | "disposable-live-edge"
            ) && (setting == "FORGE_DIRECTORY_OUTPUTS"
                || setting == "FORGE_LOCAL_VERIFY"
                || setting == "FORGE_DISPOSABLE_HANDOFF"
                || ram_setting(&setting)))
        {
            return Err(format!("{} is unsupported for {name}", setting.to_string_lossy()).into());
        }
    }
    if name.starts_with("disposable-live-") {
        return growth::command(name, args).await;
    }
    match (name, args) {
        ("disposable-init", [dir, ports @ ..]) if !ports.is_empty() => {
            Roster::create(dir, ports).await
        }
        ("disposable-router", [dir, port]) => run(dir, port.parse()?).await,
        ("disposable-layout", [file, blobs, actions]) => Profile::Standard.create(Path::new(file), blobs, actions).await,
        ("disposable-large-layout", [file, blobs, actions]) => Profile::Large.create(Path::new(file), blobs, actions).await,
        ("disposable-turnover-layout", [file, blobs, actions]) => Profile::Turnover.create(Path::new(file), blobs, actions).await,
        ("disposable-owner", [dir, port, bytes, objects, parts]) => turnover::run(dir, parse_port(port)?, bytes, objects, parts).await,
        ("disposable-bind", [file, port, dir]) => records::bind(&layout::Layout::load(Path::new(file))?, parse_port(port)?, dir),
        ("disposable-actions", [file, port, dir, options @ ..]) => {
            let turnover = parse_action_turnover(options)?;
            let port = parse_port(port)?;
            records::run(&layout::Layout::load(Path::new(file))?, port, dir, turnover).await
        }
        ("disposable-edge", [file, port]) => edge(layout::Layout::load(Path::new(file))?, parse_port(port)?, None).await,
        ("disposable-edge", [file, port, flag, dir]) if flag == "--spool" => {
            edge(layout::Layout::load(Path::new(file))?, parse_port(port)?, Some(Path::new(dir))).await
        }
        ("disposable-replace", [dir, generation, fingerprint, slot, old, new]) => {
            replacement::Intent::parse(generation, fingerprint, slot, old, new)?
                .apply(dir)
                .await
        }
        ("disposable-edge-capacity", [file, options @ ..])
            if options.is_empty() || matches!(options, [flag] if flag == "--require-writable") =>
        {
            let path = Path::new(file);
            let map = layout::Layout::load(path)?;
            if map.profile==Profile::Cycle {return Err("cycle capacity requires disposable-live-capacity".into());}
            let peers = map.profile.connect(&Roster::checked(map.blobs)?)?;
            let report = if map.profile.large() {
                capacity::report_profile(&peers, crate::migration::Profile::Large).await?
            } else {
                capacity::report(&peers).await?
            };
            // Edges retain their original binding. Refuse a sample taken
            // across a change to the operator's supposedly immutable map.
            if layout::Layout::load(path)?.digest != map.digest {
                return Err("disposable layout changed during capacity check".into());
            }
            println!("{}", report.json);
            report.check(!options.is_empty())?;
            Ok(())
        }
        ("disposable-capacity", [dir, options @ ..])
            if options.is_empty() || matches!(options, [flag] if flag == "--require-writable") =>
        {
            let (roster, _store, authority) = Authority::open(dir)?;
            let peers = roster.connect()?;
            let report = capacity::report(&peers).await?;
            authority.check_name()?;
            println!("{}", report.json);
            report.check(!options.is_empty())?;
            Ok(())
        }
        _ => Err("usage: forge-service disposable-init ACTION_DIR OWNER_PORT... | disposable-router ACTION_DIR PORT | disposable-capacity ACTION_DIR [--require-writable] | disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN | disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS | disposable-bind FILE PORT ACTION_DIR | disposable-actions FILE PORT ACTION_DIR [--turnover MAX_ACTIONS MAX_BYTES] | disposable-edge FILE PORT [--spool DIR] | disposable-edge-capacity FILE [--require-writable] | disposable-live-init FILE ROOT | disposable-live-init FILE ROOT --fleet COUNT | disposable-live-bind FILE ROOT ROOT_IDS | disposable-live-edge FILE ROOT PORT [--fleet FLEET_SHA256] [--spool DIR] | disposable-live-prepare FILE ROOT PORT=PIN[,PORT=PIN...] | disposable-live-activate FILE ROOT STAGE_SHA256 | disposable-live-activate FILE ROOT STAGE_SHA256 RECEIPT... | disposable-live-verify FILE ROOT STAGE_SHA256 RECEIPT... | disposable-live-status FILE ROOT [--roster] | disposable-live-check-destinations FILE ROOT HEAD ADDITIONS | disposable-live-forecast FILE HEAD WIDTHS ROOT ROOT [ROOT ...] | disposable-live-capacity FILE ROOT [--require-writable] | disposable-live-capacity FILE ROOT --page HEAD START_SLOT".into()),
    }
}

fn parse_port(value: &str) -> Result<u16> {
    let port = value.parse::<u16>()?;
    if port.to_string() != value {
        return Err("non-canonical port".into());
    }
    Ok(port)
}

#[derive(Debug, PartialEq, Eq)]
struct ActionTurnover {
    max_actions: u64,
    max_bytes: u64,
}

fn parse_action_turnover(options: &[String]) -> Result<Option<ActionTurnover>, &'static str> {
    let (actions, bytes) = match options {
        [] => return Ok(None),
        [flag, actions, bytes] if flag == "--turnover" => (actions, bytes),
        _ => return Err("expected --turnover MAX_ACTIONS MAX_BYTES"),
    };
    let limit = |text: &str, max| {
        text.parse::<u64>()
            .ok()
            .filter(|value| (1..=max).contains(value) && value.to_string() == text)
    };
    Ok(Some(ActionTurnover {
        max_actions: limit(actions, 65_536)
            .ok_or("MAX_ACTIONS must be a canonical decimal in 1..=65536")?,
        max_bytes: limit(bytes, 1 << 30)
            .ok_or("MAX_BYTES must be a canonical decimal in 1..=1073741824")?,
    }))
}

fn configured_handoff(profile: Profile) -> Result<bool> {
    match std::env::var_os("FORGE_DISPOSABLE_HANDOFF").as_deref() {
        None => Ok(false),
        Some(value) if value == "0" => Ok(false),
        Some(value) if value == "1" && profile.turnover() => {
            Err("FORGE_DISPOSABLE_HANDOFF is unsupported on turnover layouts".into())
        }
        Some(value) if value == "1" => Ok(true),
        _ => Err("FORGE_DISPOSABLE_HANDOFF must be 0 or 1".into()),
    }
}

// An edge owns no mutable authority. It can start with any subset of
// shards reachable. Never rebuild the route from that subset.
async fn edge(map: layout::Layout, port: u16, scratch: Option<&Path>) -> Result<()> {
    if map.profile == Profile::Cycle {
        return Err("cycle edges require a rolling root".into());
    }
    let local_verify = crate::local_verification()?;
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    let ram = crate::frontend::ram::Cache::from_env(false)?;
    map.profile
        .check_read_options(local_verify, ram.is_some())?;
    let handoff = configured_handoff(map.profile)?;
    let spool = large::scratch(map.profile.large(), scratch)?;
    let handoff = handoff.then(|| handoff::Handoff::with_spool(spool.clone()));
    let actions = records::Records::remote(&map)?;
    let blobs = Roster::checked(map.blobs)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let addr = listener.local_addr()?;
    if blobs.contains_port(addr.port()) || map.actions.iter().any(|(port, _)| *port == addr.port())
    {
        return Err("edge cannot listen on a storage or action port".into());
    }
    let service = Disposable {
        ram,
        growth: None,
        spool,
        handoff,
        owners: map.profile.connect(&blobs)?.into(),
        placement: Arc::new(Placement::initial(blobs.len())?),
        actions,
        local_verify,
    };
    if shutdown.requested().await {
        return Ok(());
    }
    let admission = service.admission();
    println!("{addr}");
    crate::serve(shutdown, listener, service, admission, None).await
}

async fn run(dir: &str, port: u16) -> Result<()> {
    let local_verify = crate::local_verification()?;
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    let ram = crate::frontend::ram::Cache::from_env(false)?;
    let handoff = configured_handoff(Profile::Standard)?.then(handoff::Handoff::new);
    let (roster, mut store, authority) = Authority::open(dir)?;
    let placement = Placement::initial(roster.len())?;
    let (notify, failed) = tokio::sync::oneshot::channel();
    store.on_commit_failure(move || {
        let _ = notify.send(());
    });
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    if roster.contains_port(address.port()) {
        return Err("router cannot listen on an owner port".into());
    }
    // Dial lazily on restart so an absent volume cannot block healthy shards.
    // Every data request carries the identity enrolled for its exact slot.
    let service = Disposable {
        ram,
        growth: None,
        spool: None,
        owners: roster.connect()?.into(),
        placement: Arc::new(placement),
        actions: records::Records::Local(Cache::new(store)),
        local_verify,
        handoff,
    };
    if shutdown.requested().await {
        return Ok(());
    }
    authority.check_name()?;
    let admission = service.admission();
    println!("{address}");
    tokio::select! {
        result = crate::serve(shutdown, listener, service, admission, None) => result,
        Ok(()) = failed => Err("uncertain disposable action commit, restart required".into()),
    }
}

#[cfg(test)]
mod action_turnover_tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Option<ActionTurnover>, &'static str> {
        parse_action_turnover(&args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>())
    }

    #[test]
    fn action_turnover_requires_an_explicit_exact_suffix() {
        assert_eq!(parse(&[]).unwrap(), None);
        for (actions, bytes, max_actions, max_bytes) in
            [("1", "1", 1, 1), ("65536", "1073741824", 65_536, 1 << 30)]
        {
            assert_eq!(
                parse(&["--turnover", actions, bytes]).unwrap(),
                Some(ActionTurnover {
                    max_actions,
                    max_bytes
                })
            );
        }
        for args in [
            &["--turnover"][..],
            &["--turnover", "1"],
            &["--turnover", "1", "1", "extra"],
            &["--other", "1", "1"],
        ] {
            assert_eq!(
                parse(args),
                Err("expected --turnover MAX_ACTIONS MAX_BYTES")
            );
        }
    }

    #[test]
    fn action_turnover_rejects_noncanonical_or_out_of_range_limits() {
        for value in [
            "",
            "0",
            "01",
            "+1",
            "-1",
            " 1",
            "1 ",
            "1.0",
            "1e1",
            "１",
            "18446744073709551616",
        ] {
            assert!(
                parse(&["--turnover", value, "1"])
                    .unwrap_err()
                    .starts_with("MAX_ACTIONS")
            );
            assert!(
                parse(&["--turnover", "1", value])
                    .unwrap_err()
                    .starts_with("MAX_BYTES")
            );
        }
        assert!(
            parse(&["--turnover", "65537", "1"])
                .unwrap_err()
                .starts_with("MAX_ACTIONS")
        );
        assert!(
            parse(&["--turnover", "1", "1073741825"])
                .unwrap_err()
                .starts_with("MAX_BYTES")
        );
    }
}
