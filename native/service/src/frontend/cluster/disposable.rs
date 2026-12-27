//! Fixed one-copy placement for rebuildable data. A single action authority
//! verifies dependencies across owners. There is no replicated-catalog state,
//! secondary placement, background repair, or fallback write destination.
mod actions;
mod authority;
mod capacity;
mod cas;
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
use std::{error::Error, net::Ipv4Addr, sync::Arc};
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

type Result<T, E = Box<dyn Error>> = std::result::Result<T, E>;

#[derive(Clone)]
struct Disposable {
    owners: Arc<[Frontend]>,
    placement: Arc<Placement>,
    actions: Cache,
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
            && !(name == "disposable-router" && setting == "FORGE_DIRECTORY_OUTPUTS")
        {
            return Err(format!("{} is unsupported for {name}", setting.to_string_lossy()).into());
        }
    }
    match (name, args) {
        ("disposable-init", [dir, ports @ ..]) if !ports.is_empty() => {
            Roster::create(dir, ports).await
        }
        ("disposable-router", [dir, port]) => run(dir, port.parse()?).await,
        ("disposable-replace", [dir, generation, fingerprint, slot, old, new]) => {
            replacement::Intent::parse(generation, fingerprint, slot, old, new)?
                .apply(dir)
                .await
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
        _ => Err("usage: forge-service disposable-init ACTION_DIR OWNER_PORT... | disposable-router ACTION_DIR PORT | disposable-capacity ACTION_DIR [--require-writable] | disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN".into()),
    }
}

async fn run(dir: &str, port: u16) -> Result<()> {
    let mut shutdown = crate::shutdown::Shutdown::install()?;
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
        owners: roster.connect()?.into(),
        placement: Arc::new(placement),
        actions: Cache::new(store),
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
