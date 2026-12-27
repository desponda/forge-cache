//! Fixed one-copy placement for rebuildable data. A single action authority
//! verifies dependencies across owners. There is no replicated-catalog state,
//! secondary placement, background repair, or fallback write destination.
mod actions;
mod capacity;
mod cas;
mod handoff;
mod roster;
mod stream;

use super::{Capabilities, Frontend, Placement, api, connect_owner};
use crate::{Cache, incoming, scope};
use roster::Roster;
use std::{error::Error, net::Ipv4Addr, path::Path, sync::Arc};
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

type Result<T, E = Box<dyn Error>> = std::result::Result<T, E>;

#[derive(Clone)]
struct Disposable {
    owners: Arc<[Frontend]>,
    placement: Arc<Placement>,
    actions: Cache,
    handoff: Option<handoff::Handoff>,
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
            && !(name == "disposable-router"
                && (setting == "FORGE_DIRECTORY_OUTPUTS" || setting == "FORGE_DISPOSABLE_HANDOFF"))
        {
            return Err(format!("{} is unsupported for {name}", setting.to_string_lossy()).into());
        }
    }
    match (name, args) {
        ("disposable-init", [dir, ports @ ..]) if !ports.is_empty() => {
            Roster::create(dir, ports).await
        }
        ("disposable-router", [dir, port]) => run(dir, port.parse()?).await,
        ("disposable-capacity", [dir]) => {
            let roster = Roster::load(Path::new(dir))?;
            let _authority = open_authority(dir, &roster)?;
            let peers = roster.connect()?;
            let report = capacity::report(&peers).await?;
            println!("{report}");
            Ok(())
        }
        _ => Err("usage: forge-service disposable-init ACTION_DIR OWNER_PORT... | disposable-router ACTION_DIR PORT | disposable-capacity ACTION_DIR".into()),
    }
}

fn open_authority(dir: &str, roster: &Roster) -> Result<crate::Store> {
    let store = crate::open_local_store_mode(dir, true)?;
    // Both the router and offline capacity preflight require the same
    // durable binding. Another authority's valid manifest is insufficient.
    if store.placement_receipt()? != Some((1, roster.fingerprint()?))
        || store.member_id()?.is_some()
        || !store.pending_repairs(None)?.is_empty()
    {
        return Err("disposable action authority does not match the pinned roster".into());
    }
    Ok(store)
}

async fn run(dir: &str, port: u16) -> Result<()> {
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    let handoff = match std::env::var_os("FORGE_DISPOSABLE_HANDOFF").as_deref() {
        None => None,
        Some(value) if value == "0" => None,
        Some(value) if value == "1" => Some(handoff::Handoff::new()),
        _ => return Err("FORGE_DISPOSABLE_HANDOFF must be 0 or 1".into()),
    };
    let root = Path::new(dir);
    let roster = Roster::load(root)?;
    let placement = Placement::initial(roster.len())?;
    let mut store = open_authority(dir, &roster)?;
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
        owners: roster.connect()?.into(),
        placement: Arc::new(placement),
        actions: Cache::new(store),
        handoff,
    };
    if shutdown.requested().await {
        return Ok(());
    }
    println!("{address}");
    tokio::select! {
        result = crate::serve(shutdown, listener, service, Default::default(), None) => result,
        Ok(()) = failed => Err("uncertain disposable action commit, restart required".into()),
    }
}
