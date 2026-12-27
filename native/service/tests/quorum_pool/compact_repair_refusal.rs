//! One pinned owner sends malformed compact proofs to a real repair worker.
use super::*;
use api::{
    GetCapabilitiesRequest, ServerCapabilities,
    capabilities_client::CapabilitiesClient,
    capabilities_server::{Capabilities, CapabilitiesServer},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    metadata::{Ascii, MetadataMap, MetadataValue},
    transport::Server,
};
use wire::forge::migration::v1::{
    Entry,
    content_verifier_server::{ContentVerifier, ContentVerifierServer},
};
const PIN: &str = "x-forge-static-replica-v1";
const LARGE_PIN: &str = "x-forge-large-replica-v1";
#[derive(Clone)]
struct Refuser {
    capabilities: ServerCapabilities,
    raw_pin: MetadataValue<Ascii>,
    exact: MetadataValue<Ascii>,
    wrong: MetadataValue<Ascii>,
    expected: Entry,
    requests: Arc<AtomicUsize>,
}

impl Refuser {
    fn check(&self, metadata: &MetadataMap) -> std::result::Result<(), Status> {
        let values = metadata.get_all(PIN);
        let mut pins = values.iter();
        if pins.next() != Some(&self.exact) || pins.next().is_some() {
            return Err(Status::invalid_argument(
                "fixture requires the enrolled large pin",
            ));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl Capabilities for Refuser {
    async fn get_capabilities(
        &self,
        request: Request<GetCapabilitiesRequest>,
    ) -> std::result::Result<Response<ServerCapabilities>, Status> {
        self.check(request.metadata())?;
        let mut response = Response::new(self.capabilities.clone());
        response
            .metadata_mut()
            .insert(LARGE_PIN, self.raw_pin.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ContentVerifier for Refuser {
    async fn verify(
        &self,
        request: Request<Entry>,
    ) -> std::result::Result<Response<Entry>, Status> {
        self.check(request.metadata())?;
        let mut entry = request.into_inner();
        let mut pin = self.exact.clone();
        if entry == self.expected {
            match self.requests.fetch_add(1, Ordering::SeqCst) {
                0 => entry.digest[0] ^= 1,
                _ => pin = self.wrong.clone(),
            }
        } else if entry.size != 0 || entry.digest.as_slice() != &Sha256::digest([])[..] {
            return Err(Status::invalid_argument(
                "unexpected fixture verification request",
            ));
        }
        let mut response = Response::new(entry);
        response.metadata_mut().insert(PIN, pin);
        Ok(response)
    }
}

fn verified_owner(root: &TestRoot, path: &Path, port: u16, reopen: bool) -> Result<Service> {
    let mut command = root.owner(path, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_LOCAL_VERIFY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string());
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

fn compact_router(root: &TestRoot, config: &Path, spool: &Path) -> Result<Service> {
    let mut command = catalog("quorum-router", config);
    command
        .arg("0")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env("FORGE_LOCAL_VERIFY", "1")
        .env("FORGE_LARGE_REPAIR_VERIFY", "1");
    Ok(root.start(command, START)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn compact_large_repair_keeps_exact_ticket_after_malformed_proofs_and_retry() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("source-a")?,
        root.store("source-b")?,
        root.store("returning")?,
    ];
    let mut owners = [
        verified_owner(&root, &dirs[0], 0, false)?,
        verified_owner(&root, &dirs[1], 0, false)?,
        verified_owner(&root, &dirs[LOST], 0, false)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let address = owners[LOST].ready.address;
    let old = connect(address).await;
    let raw_pin = owner_pin(old.clone(), None).await;
    let source_pin = owner_pin(connect(owners[0].ready.address).await, None).await;
    assert_ne!(raw_pin, source_pin);
    let capabilities = timeout(
        START,
        CapabilitiesClient::new(old).get_capabilities(GetCapabilitiesRequest::default()),
    )
    .await??
    .into_inner();
    let config = root.path().join("compact.conf");
    let initialized = process::output(
        catalog("quorum-init-large", &config).args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(initialized.status.success(), "{initialized:?}");
    let spool = root.store("router-spool")?.canonicalize()?;
    let mut publisher = router(&root, &config, &spool, 0, false)?;
    crash(&mut owners[LOST]).await?;
    let blob = Blob::new(7, (16 << 20) + 37);
    let ticket = ledger_key(b"/forge/v1/d/", &blob);
    write(&mut client(connect(publisher.ready.address).await), &blob).await;
    assert!(publisher.terminate(START)?.status.success());
    assert_counts(&config, ports, 0, 1)?;
    let admitted = rows(&voters)?;
    let receipt = ledger_key(b"/forge/v1/b/", &blob);
    assert_eq!(admitted[&ticket].modified, admitted[&receipt].modified);

    let requests = Arc::new(AtomicUsize::new(0));
    let fixture = Refuser {
        exact: format!("large-v1.{}", raw_pin.to_str()?).parse()?,
        wrong: format!("large-v1.{}", source_pin.to_str()?).parse()?,
        raw_pin: raw_pin.clone(),
        capabilities,
        requests: requests.clone(),
        expected: Entry {
            digest: blob.key.to_vec(),
            size: blob.size as u64,
        },
    };
    let listener = TcpListener::bind(address).await?;
    let (stop, done) = oneshot::channel();
    let mut server = JoinSet::new();
    let service = Server::builder()
        .add_service(CapabilitiesServer::new(fixture.clone()))
        .add_service(ContentVerifierServer::new(fixture).max_decoding_message_size(64))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
            let _ = done.await;
        });
    server.spawn(service);
    let mut repair = compact_router(&root, &config, &spool)?;
    // With one ticket, a third proof means the worker retried after both
    // forms of malformed success, rather than merely starting one probe.
    crate::child::until(
        Duration::from_secs(50),
        "three compact repair proofs",
        || (requests.load(Ordering::SeqCst) >= 3).then_some(()),
    )
    .await;
    assert!(repair.terminate(START)?.status.success());
    assert_eq!(
        rows(&voters)?,
        admitted,
        "refused proof consumed or rewrote a ticket"
    );
    stop.send(()).expect("stop pinned proof fixture");
    timeout(START, server.join_next()).await?.unwrap()??;

    owners[LOST] = verified_owner(&root, &dirs[LOST], ports[LOST], true)?;
    let target = connect(address).await;
    owner_pin(target.clone(), Some(&raw_pin)).await;
    status(&mut client(target.clone()), Some(&raw_pin), &blob, false).await;
    repair = compact_router(&root, &config, &spool)?;
    timeout(Duration::from_secs(50), async {
        while rows(&voters)?.contains_key(&ticket) {
            sleep(Duration::from_millis(150)).await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    read(&mut client(target), Some(&raw_pin), &blob).await;
    let repaired = rows(&voters)?;
    assert_eq!(repaired.len(), admitted.len() - 1);
    for key in [ACTIVE_CONFIG, receipt.as_slice()] {
        assert_eq!(repaired[key], admitted[key]);
    }
    assert_counts(&config, ports, 0, 0)?;
    assert!(repair.terminate(START)?.status.success());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}
