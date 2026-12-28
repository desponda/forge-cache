//! In-bin loopback proof. A probe never changes the serving Switch.
use super::super::{Control, hex, verify_destinations, verify_pinned_destinations};
use super::*;
use crate::frontend::cluster::disposable::{Disposable, large, records::Records};
use crate::incoming::{AdmissionLayer, member_header};
use crate::{Cache, Store, api, cas_dir::Dir, shutdown::Shutdown};
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use sha2::{Digest, Sha256};
use std::{fs, net::Ipv4Addr};
use tokio::{
    net::TcpListener,
    task::JoinSet,
    time::{Instant, timeout},
};

const WAIT: Duration = Duration::from_secs(20);

struct Edge {
    root: Arc<Root>,
    listener: Listener,
    installed: Installed,
    address: std::net::SocketAddr,
}

impl Edge {
    fn confirm(&self, attempt: &Attempt) -> Result<()> {
        let fleet = self.root.state.fleet().ok_or("missing edge fleet")?;
        let view = &self.installed.view;
        if Instant::now() >= attempt.expires
            || view.epoch.prepared
            || view.epoch.id(&self.root.map, fleet) != attempt.head
            || view
                .epoch
                .owners
                .iter()
                .any(|owner| owner.0 == attempt.member.0 || owner.1 == attempt.member.1)
            || attempt.member.0 == self.listener.port
            || self.root.state.changed(&view.file)?
        {
            return Err("edge is outside the exact prospective observation".into());
        }
        unchanged(&self.root.path, &self.root.map)
    }

    async fn observe<'a>(&'a self, attempt: &'a Attempt) -> Result<EdgeProof<'a>> {
        self.confirm(attempt)?;
        let peers = self.listener.new_peers(&[attempt.member])?;
        verify_pinned_destinations(&peers, true, self.listener.profile).await?;
        self.confirm(attempt)?;
        Ok(EdgeProof {
            edge: self,
            attempt,
        })
    }

    async fn adopt(&mut self) -> Result<()> {
        let next = self
            .root
            .poll(&self.installed)
            .await?
            .ok_or("unpublished phase")?;
        self.listener
            .install(&next, Some(&self.installed.view.epoch))?;
        self.installed = next;
        Ok(())
    }
}

struct Attempt {
    head: [u8; 32],
    member: Member,
    expires: Instant,
}

struct EdgeProof<'a> {
    edge: &'a Edge,
    attempt: &'a Attempt,
}

struct AdminProof<'a> {
    control: &'a Control<'a>,
    attempt: &'a Attempt,
}

async fn admin<'a>(control: &'a Control<'a>, attempt: &'a Attempt) -> Result<AdminProof<'a>> {
    if Instant::now() >= attempt.expires {
        return Err("admin observation window ended".into());
    }
    let epoch = control.state.current(control.map)?.0;
    let (port, pin) = attempt.member;
    control
        .check_destinations(
            &epoch,
            &hex(attempt.head),
            &format!("{port}={}", hex(pin)),
            verify_destinations,
        )
        .await?;
    if Instant::now() >= attempt.expires {
        return Err("admin observation window ended".into());
    }
    Ok(AdminProof { control, attempt })
}

fn check(
    edges: [&Edge; 2],
    attempt: &Attempt,
    proofs: [Option<&EdgeProof<'_>>; 2],
    admin: &AdminProof<'_>,
) -> Result<()> {
    let [left, right] = edges;
    if Instant::now() >= attempt.expires {
        return Err("observation window ended".into());
    }
    let a = left.root.state.fleet().ok_or("missing left fleet")?;
    let b = right.root.state.fleet().ok_or("missing right fleet")?;
    if a.local == b.local
        || a.digest != b.digest
        || a.roots != b.roots
        || left.address == right.address
        || Arc::ptr_eq(&left.listener.switch, &right.listener.switch)
        || !std::ptr::eq(admin.attempt, attempt)
        || !std::ptr::eq(admin.control.state, &left.root.state)
    {
        return Err("mixed observation scope".into());
    }
    for (edge, proof) in edges.into_iter().zip(proofs) {
        let proof = proof.ok_or("missing edge observation")?;
        if !std::ptr::eq(edge, proof.edge) || !std::ptr::eq(attempt, proof.attempt) {
            return Err("wrong observation instance".into());
        }
        edge.confirm(attempt)?;
    }
    let current = admin.control.state.current(admin.control.map)?.0;
    if current.prepared || current.id(admin.control.map, admin.control.fleet) != attempt.head {
        return Err("stale admin head".into());
    }
    admin.control.confirm(&current)?;
    if Instant::now() >= attempt.expires {
        return Err("observation window ended during final confirmation".into());
    }
    Ok(())
}

async fn start_cycle(
    directory: &Path,
    seed: Option<&[u8]>,
    servers: &mut JoinSet<()>,
) -> Result<Member> {
    let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = socket.local_addr()?.port();
    let (pin, serve) = crate::cycle_owner::fixture_owner(directory.into(), socket, seed)?;
    servers.spawn(async move { serve.await.expect("serve pinned Cycle owner") });
    Ok((port, pin))
}

async fn start_action(directory: &Path, servers: &mut JoinSet<()>) -> Result<Member> {
    let mut store = Store::open(directory, 4096, 16, 32)?;
    let pin = store.ensure_member_id()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let shutdown = Shutdown::install()?;
    servers.spawn(async move {
        crate::serve(
            shutdown,
            listener,
            Cache::new(store),
            AdmissionLayer::new(Some(member_header(&pin))),
            None,
        )
        .await
        .expect("serve fixture action owner");
    });
    Ok((port, pin))
}

async fn start_edge(
    path: &Path,
    directory: &Path,
    local: [u8; 32],
    servers: &mut JoinSet<()>,
) -> Result<Edge> {
    use super::super::super::Identity;

    let map = Layout::load(path)?;
    State::create_rolling(&map, directory, &Identity { local, count: 2 })?;
    State::bind(
        &map,
        directory,
        &format!("{},{}", hex([41; 32]), hex([42; 32])),
    )?;
    let state = State::open(&map, directory)?;
    let initial = Arc::new(Placement::initial(map.blobs.len())?);
    let owners = connect_members(&map.blobs, None, map.profile)?.into();
    let switch = Arc::new(Switch::default());
    let spool_path = directory.with_extension("scratch");
    private_dir(&spool_path)?;
    let public = Disposable {
        owners,
        placement: initial.clone(),
        actions: Records::remote(&map)?,
        growth: Some(switch.clone()),
        local_verify: false,
        spool: large::scratch(true, Some(&spool_path))?,
        ram: None,
        handoff: None,
    };
    let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = socket.local_addr()?;
    let (root, listener, installed) =
        attach_context(map, path, state, public.routes(), address.port(), switch)?;
    let admission = public.admission();
    let shutdown = Shutdown::install()?;
    servers.spawn(async move {
        crate::serve(shutdown, socket, public, admission, None)
            .await
            .expect("serve stable rolling listener");
    });
    Ok(Edge {
        root,
        listener,
        installed,
        address,
    })
}

fn blob(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: hex(Sha256::digest(bytes).into()),
        size_bytes: bytes.len() as i64,
    }
}

async fn client(
    address: std::net::SocketAddr,
) -> Result<ContentAddressableStorageClient<tonic::transport::Channel>> {
    Ok(ContentAddressableStorageClient::connect(format!("http://{address}")).await?)
}

async fn read(edge: &Edge, bytes: &[u8]) -> Result<()> {
    read_at(edge.address, bytes, None).await
}

async fn read_at(address: std::net::SocketAddr, bytes: &[u8], pin: Option<[u8; 32]>) -> Result<()> {
    let digest = blob(bytes);
    let mut request = tonic::Request::new(api::BatchReadBlobsRequest {
        digests: vec![digest.clone()],
        digest_function: 1,
        ..Default::default()
    });
    let typed = pin.map(|pin| crate::incoming::cycle_member_pin(&member_header(&pin)));
    if let Some(typed) = &typed {
        request
            .metadata_mut()
            .insert(crate::incoming::REPLICA, typed.to_str()?.parse()?);
    }
    let response = client(address).await?.batch_read_blobs(request).await?;
    if let Some(typed) = typed {
        assert_eq!(
            response
                .metadata()
                .get(crate::incoming::REPLICA)
                .unwrap()
                .as_encoded_bytes(),
            typed.as_bytes()
        );
    }
    let reply = response.into_inner();
    let [row] = reply.responses.as_slice() else {
        return Err("expected one read response".into());
    };
    assert_eq!(row.digest.as_ref(), Some(&digest));
    assert_eq!(row.data.as_ref(), bytes);
    assert_eq!(row.status.as_ref().map_or(0, |status| status.code), 0);
    Ok(())
}

#[tokio::test]
async fn live_edge_contexts_and_admin_observe_one_prospective_cycle_owner() -> Result<()> {
    let scratch = Dir::new();
    let mut servers = JoinSet::new();
    timeout(WAIT, exercise(&scratch.0, &mut servers)).await??;
    servers.shutdown().await;
    Ok(())
}

fn private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new().mode(0o700).create(path)
}

async fn exercise(directory: &Path, servers: &mut JoinSet<()>) -> Result<()> {
    let old_bytes = b"existing owner under both live edges";
    for name in ["old", "candidate", "action-a", "action-b"] {
        private_dir(&directory.join(name))?;
    }
    let original = start_cycle(&directory.join("old"), Some(old_bytes), servers).await?;
    let candidate = start_cycle(&directory.join("candidate"), None, servers).await?;
    let action_a = start_action(&directory.join("action-a"), servers).await?;
    let action_b = start_action(&directory.join("action-b"), servers).await?;
    let format = |(port, pin): Member| format!("{port}={}", hex(pin));
    let path = directory.join("layout");
    Layout::create_cycle(
        &path,
        &format(original),
        &format!("{},{}", format(action_a), format(action_b)),
    )?;
    let mut left = start_edge(&path, &directory.join("root-a"), [41; 32], servers).await?;
    let mut right = start_edge(&path, &directory.join("root-b"), [42; 32], servers).await?;
    assert_eq!(
        [
            left.installed.view.epoch.owners.len(),
            right.installed.view.epoch.owners.len()
        ],
        [1, 1]
    );
    read(&left, old_bytes).await?;
    read(&right, old_bytes).await?;

    let roots = ["root-a", "root-b"].map(|name| directory.join(name).join("head"));
    let before = [fs::read(&roots[0])?, fs::read(&roots[1])?];
    let attempt = Attempt {
        head: left
            .installed
            .view
            .epoch
            .id(&left.root.map, left.root.state.fleet().unwrap()),
        member: candidate,
        expires: Instant::now() + Duration::from_secs(10),
    };
    let prepared = {
        let fleet = left.root.state.fleet().unwrap();
        let control = Control {
            map: &left.root.map,
            path: &path,
            state: &left.root.state,
            fleet,
        };
        let pool = left.listener.base.owners[0].unary.clone();
        assert!(!Arc::ptr_eq(&pool, &right.listener.base.owners[0].unary));
        // Exhaust only A's actual serving context. B and admin still make
        // their normal pinned RPCs while A cannot submit one.
        let width = u32::try_from(pool.available_permits())?;
        assert_ne!(width, 0);
        let held = pool.clone().try_acquire_many_owned(width)?;
        assert_eq!(pool.available_permits(), 0);
        let refused = timeout(Duration::from_secs(1), left.observe(&attempt))
            .await
            .expect("A's busy capability request must complete without timing out");
        let Err(error) = refused else {
            panic!("A unexpectedly returned a proof while its unary pool was held");
        };
        let status = error
            .downcast_ref::<tonic::Status>()
            .expect("A's capability refusal must preserve its tonic status");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "owner unary queue full");
        let b = right.observe(&attempt).await?;
        let admin = admin(&control, &attempt).await?;
        read(&right, old_bytes).await?;
        assert!(check([&left, &right], &attempt, [None, Some(&b)], &admin).is_err());
        drop(held);
        let a = left.observe(&attempt).await?;
        read(&left, old_bytes).await?;
        assert!(check([&left, &right], &attempt, [Some(&b), Some(&b)], &admin).is_err());
        let other = Attempt {
            head: attempt.head,
            member: attempt.member,
            expires: attempt.expires,
        };
        let expired = Attempt {
            head: attempt.head,
            member: attempt.member,
            expires: Instant::now(),
        };
        assert!(left.observe(&expired).await.is_err());
        let mixed = right.observe(&other).await?;
        assert!(check([&left, &right], &attempt, [Some(&a), Some(&mixed)], &admin).is_err());
        check([&left, &right], &attempt, [Some(&a), Some(&b)], &admin)?;
        assert_eq!([fs::read(&roots[0])?, fs::read(&roots[1])?], before);

        let current = &left.installed.view.epoch;
        let next = current.append(&left.root.map, fleet, &format(candidate))?;
        left.root.state.commit(&left.root.map, current, &next)?;
        assert!(check([&left, &right], &attempt, [Some(&a), Some(&b)], &admin).is_err());
        next
    };
    right
        .root
        .state
        .commit(&right.root.map, &right.installed.view.epoch, &prepared)?;
    left.adopt().await?;
    right.adopt().await?;
    let mut active = prepared.clone();
    active.prepared = false;
    for edge in [&mut left, &mut right] {
        edge.root.state.commit(&edge.root.map, &prepared, &active)?;
        edge.adopt().await?;
        assert_eq!(edge.installed.view.epoch, active);
        assert_eq!(edge.listener.switch.routes().unwrap().owners.len(), 2);
        read(edge, old_bytes).await?;
    }
    let bytes = (0..4096)
        .map(|index| format!("new owner marker {index}"))
        .find(|bytes| {
            let key = Sha256::digest(bytes).into();
            left.installed.view.paths.index(&key) == 1
                && right.installed.view.paths.index(&key) == 1
        })
        .ok_or("no candidate marker")?;
    let digest = blob(bytes.as_bytes());
    let response = client(left.address)
        .await?
        .batch_update_blobs(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(digest.clone()),
                data: bytes.as_bytes().to_vec(),
                ..Default::default()
            }],
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    let [ack] = response.responses.as_slice() else {
        return Err("expected one edge write acknowledgment".into());
    };
    assert_eq!(ack.digest.as_ref(), Some(&digest));
    assert_eq!(ack.status.as_ref().map_or(0, |status| status.code), 0);
    read_at(
        (Ipv4Addr::LOCALHOST, candidate.0).into(),
        bytes.as_bytes(),
        Some(candidate.1),
    )
    .await?;
    read(&right, bytes.as_bytes()).await?;
    Ok(())
}
