//! Fixed one-copy placement for rebuildable data. Routers verify dependencies
//! across owners before serving hits. There is no replicated-catalog state,
//! secondary placement, background repair, or fallback write destination.
mod actions;
mod authority;
mod capacity;
mod cas;
mod layout;
mod records;
#[cfg(test)]
mod recovery_tests;
mod replacement;
mod replacement_probe;
mod roster;
mod stream;

use super::{Capabilities, Frontend, Placement, api, connect_owner};
use crate::{Cache, incoming, scope};
use authority::Authority;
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
}

impl Disposable {
    fn index(&self, key: &[u8; 32]) -> usize {
        self.placement.route(key)
    }

    fn peer(&self, key: &[u8; 32]) -> &Frontend {
        &self.owners[self.index(key)]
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
        Ok(Response::new(crate::capabilities()))
    }
}

pub(crate) async fn command(name: &str, args: &[String]) -> Result<()> {
    // Do not silently reinterpret a replicated or retaining configuration
    // as a disposable one. Directory output parsing is configured in main.
    for (setting, _) in std::env::vars_os() {
        if setting.as_encoded_bytes().starts_with(b"FORGE_")
            && !(matches!(name, "disposable-router" | "disposable-edge")
                && matches!(
                    setting.to_str(),
                    Some(
                        "FORGE_DIRECTORY_OUTPUTS"
                            | "FORGE_FRONTEND_RAM_BYTES"
                            | "FORGE_FRONTEND_RAM_ADMISSION"
                            | "FORGE_FRONTEND_RAM_COALESCE"
                    )
                ))
        {
            return Err(format!("{} is unsupported for {name}", setting.to_string_lossy()).into());
        }
    }
    match (name, args) {
        ("disposable-init", [dir, ports @ ..]) if !ports.is_empty() => {
            Roster::create(dir, ports).await
        }
        ("disposable-router", [dir, port]) => run(dir, port.parse()?).await,
        ("disposable-layout", [file, blobs, actions]) => layout::Layout::create(Path::new(file), blobs, actions),
        ("disposable-bind", [file, port, dir]) => records::bind(&layout::Layout::load(Path::new(file))?, parse_port(port)?, dir),
        ("disposable-actions", [file, port, dir]) => records::run(&layout::Layout::load(Path::new(file))?, parse_port(port)?, dir).await,
        ("disposable-edge", [file, port]) => edge(Path::new(file), parse_port(port)?).await,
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
            let peers = Roster::checked(map.blobs)?.connect()?;
            let report = capacity::report(&peers).await?;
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
        _ => Err("usage: forge-service disposable-init ACTION_DIR OWNER_PORT... | disposable-router ACTION_DIR PORT | disposable-capacity ACTION_DIR [--require-writable] | disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN | disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS | disposable-bind FILE PORT ACTION_DIR | disposable-actions FILE PORT ACTION_DIR | disposable-edge FILE PORT | disposable-edge-capacity FILE [--require-writable]".into()),
    }
}

fn parse_port(value: &str) -> Result<u16> {
    let port = value.parse::<u16>()?;
    if port.to_string() != value {
        return Err("non-canonical port".into());
    }
    Ok(port)
}

// An edge owns no mutable authority. It can start with any subset of
// shards reachable. Never rebuild the route from that subset.
async fn edge(path: &Path, port: u16) -> Result<()> {
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    let ram = crate::frontend::ram::Cache::from_env(false)?;
    let map = layout::Layout::load(path)?;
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
        owners: blobs.connect()?.into(),
        placement: Arc::new(Placement::initial(blobs.len())?),
        actions,
    };
    if shutdown.requested().await {
        return Ok(());
    }
    println!("{addr}");
    crate::serve(shutdown, listener, service, Default::default(), None).await
}

async fn run(dir: &str, port: u16) -> Result<()> {
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    let ram = crate::frontend::ram::Cache::from_env(false)?;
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
        owners: roster.connect()?.into(),
        placement: Arc::new(placement),
        actions: records::Records::Local(Cache::new(store)),
    };
    if shutdown.requested().await {
        return Ok(());
    }
    authority.check_name()?;
    println!("{address}");
    tokio::select! {
        result = crate::serve(shutdown, listener, service, Default::default(), None) => result,
        Ok(()) = failed => Err("uncertain disposable action commit, restart required".into()),
    }
}
