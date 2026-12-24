//! Static, trusted loopback deployment. Only immutable CAS is mirrored.
//! Mutable action keys have one fenced local authority per configuration.
mod actions;
mod cas;
mod estimate;
mod growth;
mod health;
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
mod scrub;
mod union;
pub(crate) use members::enroll;
pub(crate) use rebuild::rebuild;
pub(crate) use reconcile::reconcile;
pub(crate) use repair_status::status as repair_status;
pub(crate) use scrub::scrub;
mod availability;
mod rotation;
pub(crate) use reclaim::reclaim;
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
    shards: Arc<Vec<[Frontend; 3]>>,
    actions: Cache,
    tolerate_one: bool,
    early_fallback: bool,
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
    use sha2::{Digest, Sha256};
    let body = format!("forge-static-v1\n{}\n", serde_json::to_string(shards)?);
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
    let path = dir.join("placement.v1");
    let expected = manifest(shards)?;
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

pub(crate) async fn run(dir: &str, port: u16, groups: &[String]) -> Result<(), Box<dyn Error>> {
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    for key in [
        "FORGE_RETENTION",
        "FORGE_TRACK_OWNERS",
        "FORGE_SHARE_READS",
        "FORGE_PREFILL_SOURCE",
        "FORGE_MIN_FREE_BYTES",
    ] {
        if std::env::var_os(key).is_some() {
            return Err(format!("{key} is unsupported on cluster routers").into());
        }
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
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    let requested = layout(groups, address.port())?;
    let inventory = match std::env::var("FORGE_INVENTORY_PORT") {
        Ok(value) => {
            let metrics = TcpListener::bind((Ipv4Addr::LOCALHOST, value.parse::<u16>()?)).await?;
            let bound = metrics.local_addr()?.port();
            if requested.iter().flatten().any(|&owner| owner == bound) {
                return Err("router metrics cannot bind an owner port".into());
            }
            Some(metrics)
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let root = Path::new(dir);
    let ports = if root.join("placement.v1").try_exists()? {
        read_layout(dir)?
    } else {
        Placement::initial(requested.len())?;
        requested.clone()
    };
    bind_layout(root, &ports)?;
    let guard = members::lock(root, false)?;
    let membership = members::bootstrap(root, &ports, &requested).await?;
    if membership.ports(&ports)? != requested {
        return Err("cluster groups differ from committed membership".into());
    }
    let placement = membership
        .placements(&ports)?
        .pop()
        .ok_or("missing placement")?;
    let mut store = crate::open_local_store(dir)?;
    membership.accept(&ports, &mut store)?;
    let (notify, failed) = tokio::sync::oneshot::channel();
    store.on_commit_failure(move || {
        let _ = notify.send(());
    });
    let peers = membership.connect(&ports)?;
    let recover = tolerate_one || !store.pending_repairs(None)?.is_empty();
    let router = Cluster {
        tolerate_one,
        early_fallback,
        proofs: Arc::default(),
        waves,
        rotation: Arc::new(rotation::Rotation::new(peers.len())),
        metrics: inventory
            .as_ref()
            .map(|_| Arc::new(metrics::Metrics::new(peers.len()))),
        shards: Arc::new(peers),
        actions: Cache::new(store),
        placement: Arc::new(placement),
    };
    if let Err(error) = repair_status::start(root, &ports, &membership, &router) {
        eprintln!("repair status listener unavailable ({error})");
    }
    drop(guard);
    if shutdown.requested().await {
        return Ok(());
    }
    if let (Some(inventory), Some(metrics)) = (inventory, router.metrics.clone()) {
        println!("{address} inventory={}", inventory.local_addr()?);
        tokio::spawn(super::metrics_http::serve(inventory, move |out| {
            metrics
                .render(out)
                .map_err(|_| hyper::StatusCode::INTERNAL_SERVER_ERROR)
        }));
    } else {
        println!("{address}");
    }
    tokio::select! {
        _=router.recover(), if recover => Err("repair worker stopped".into()),
        result = crate::serve(shutdown, listener, router.clone(), None,None) => result,
        Ok(()) = failed => Err("uncertain action commit, restart required".into()),
    }
}

fn connect(ports: Vec<Ports>) -> Result<Vec<[Frontend; 3]>, Box<dyn Error>> {
    let mut peers = Vec::new();
    let mut pools: Option<Frontend> = None;
    for group in ports {
        let mut triple = Vec::new();
        for port in group {
            let endpoint = Channel::from_shared(format!("http://127.0.0.1:{port}"))?
                .buffer_size(8)
                .connect_timeout(Duration::from_secs(2));
            let owner = owner::Owner::new(endpoint, port);
            // Every destination shares the same body and transfer budgets.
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
    let path = Path::new(dir).join("placement.v1");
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
    if text != manifest(&validated)? {
        return Err("invalid placement revision or checksum".into());
    }
    Ok(validated)
}

impl Cluster {
    fn shard(&self, key: &[u8; 32]) -> usize {
        self.placement.route(key)
    }

    fn peers(&self, key: &[u8; 32]) -> &[Frontend] {
        &self.shards[self.shard(key)]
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
        Ok(Response::new(crate::capabilities()))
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
