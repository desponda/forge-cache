//! One real shared-large ticket, with the foreground writer and audit reads
//! outside the measured repair-router lifetime.
mod relay;

use super::*;
use crate::{
    api,
    large::{self, blob},
};
use forge_service::store::{LARGE_OBJECT_LIMIT, Store};
use relay::{Relay, reserve as reserve_relay};
use std::{env, io::ErrorKind};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub(crate) const LIMIT: Duration = Duration::from_secs(180);
const REPAIR_LIMIT: Duration = Duration::from_secs(45);
const LOST: usize = 2;
const CONTROL_BYTES: u64 = 128 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Proof {
    Streamed,
    Compact,
}

impl Proof {
    pub(crate) fn parse(raw: &std::ffi::OsStr) -> Result<Self> {
        match raw.to_str() {
            Some("streamed") => Ok(Self::Streamed),
            Some("compact") => Ok(Self::Compact),
            _ => Err("--repair-proof requires streamed or compact".into()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Streamed => "streamed",
            Self::Compact => "compact",
        }
    }
}

struct Trial<'a> {
    fleet: Fleet,
    binary: &'a Path,
    root: &'a Path,
    config: PathBuf,
}

impl Trial<'_> {
    fn command(&self, op: &str) -> Command {
        let mut command = Server::command(self.binary, self.root);
        command
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(op)
            .arg(&self.config);
        command
    }

    fn owner(&mut self, index: usize, port: u16) -> Result<u16> {
        let path = self.root.join(format!("owner-{index}"));
        let mut command = large::command(self.binary, self.root, true);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("TOKIO_WORKER_THREADS", "2")
            .arg(path)
            .arg(port.to_string());
        if port != 0 {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        let slot = index + 3;
        self.fleet.start(slot, ROLES[slot], command, true)?;
        let ready = self.fleet.readiness(slot, READY_LIMIT)?;
        require_listener(&self.fleet, slot, ready)?;
        if port != 0 && ready != port {
            return Err("strictly reopened owner changed port".into());
        }
        Ok(ready)
    }

    fn router(&mut self, label: &str, proof: Option<Proof>) -> Result<(u16, SocketAddrV4)> {
        let spool = self.root.join(label);
        fs::create_dir(&spool)?;
        fs::set_permissions(&spool, fs::Permissions::from_mode(0o700))?;
        let (socket, metrics_port) = reserve()?;
        let mut command = self.command("quorum-router");
        command
            .arg("0")
            .env("FORGE_INVENTORY_PORT", metrics_port.to_string())
            .env("FORGE_CLUSTER_SPOOL_DIR", spool)
            .env("TOKIO_WORKER_THREADS", "2");
        if proof.is_some() {
            command.env("FORGE_LOCAL_VERIFY", "1");
        }
        if proof == Some(Proof::Compact) {
            command.env("FORGE_LARGE_REPAIR_VERIFY", "1");
        }
        drop(socket);
        self.fleet.start(ROUTER, label, command, true)?;
        let port = self.fleet.readiness(ROUTER, READY_LIMIT)?;
        require_listener(&self.fleet, ROUTER, port)?;
        require_listener(&self.fleet, ROUTER, metrics_port)?;
        Ok((port, SocketAddrV4::new(Ipv4Addr::LOCALHOST, metrics_port)))
    }

    fn status(&mut self, ports: [u16; 3], objects: usize) -> Result<(u64, u64)> {
        let command = self.command("quorum-status");
        let bytes = self
            .fleet
            .command("quorum-status", command, COMMAND_LIMIT)?
            .success_stdout()?;
        let report: Value = serde_json::from_slice(&bytes)?;
        if report["state"] != "active"
            || report["generation"] != 1
            || report["acks"] != 2
            || report["objects"] != objects
            || report["actions"] != 0
            || report["groups"] != json!([ports])
            || report["aborts"] != 0
            || !report["destination"].is_null()
            || !report["worker_revision"].is_null()
        {
            return Err(format!("unexpected repair catalog cut: {report}").into());
        }
        let revision = report["revision"]
            .as_u64()
            .filter(|&n| n > 0)
            .ok_or("missing CONFIG revision")?;
        Ok((
            revision,
            report["repairs"].as_u64().ok_or("missing debt count")?,
        ))
    }
}

async fn connect(port: u16) -> Result<Channel> {
    Ok(timeout(
        READY_LIMIT,
        Endpoint::from_shared(endpoint(port))?
            .connect_timeout(READY_LIMIT)
            .connect(),
    )
    .await??)
}

fn stream(channel: Channel) -> blob::Client {
    blob::Client::new(channel).max_decoding_message_size((128 << 10) + 32)
}

async fn pin(channel: Channel) -> Result<String> {
    let mut client =
        api::capabilities_client::CapabilitiesClient::new(channel).max_decoding_message_size(4096);
    let mut request = Request::new(api::GetCapabilitiesRequest::default());
    request.set_timeout(READY_LIMIT);
    let response = timeout(READY_LIMIT, client.get_capabilities(request)).await??;
    let headers = response.metadata();
    let values = headers.get_all("x-forge-large-replica-v1");
    let mut pins = values.iter();
    let id = pins.next().ok_or("missing dedicated owner pin")?.to_str()?;
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || pins.next().is_some()
        || headers.contains_key("x-forge-static-replica-v1")
        || response
            .get_ref()
            .cache_capabilities
            .as_ref()
            .map(|c| c.max_cas_blob_size_bytes)
            != Some(LARGE_OBJECT_LIMIT as i64)
    {
        return Err("invalid dedicated owner identity or size profile".into());
    }
    Ok(id.to_owned())
}

async fn quiet(relays: &[Option<Relay>; 3]) -> Result<[[u64; 2]; 3]> {
    let snapshot = || -> Result<_> {
        let mut sample = [[0; 2]; 3];
        for (out, relay) in sample.iter_mut().zip(relays) {
            *out = relay.as_ref().ok_or("missing measured relay")?.snapshot()?;
        }
        Ok(sample)
    };
    timeout(Duration::from_millis(500), async {
        let mut before = snapshot()?;
        loop {
            sleep(Duration::from_millis(20)).await;
            let after = snapshot()?;
            if before == after {
                return Ok(after);
            }
            before = after;
        }
    })
    .await?
}

fn delta(before: [[u64; 2]; 3], after: [[u64; 2]; 3]) -> Result<[[u64; 2]; 3]> {
    let mut result = [[0; 2]; 3];
    for ((out, start), end) in result.iter_mut().zip(before).zip(after) {
        for ((value, first), last) in out.iter_mut().zip(start).zip(end) {
            *value = last
                .checked_sub(first)
                .ok_or("repair relay counter regressed")?;
        }
    }
    Ok(result)
}

fn check_wire(proof: Proof, bytes: u64, counts: [[u64; 2]; 3]) -> bool {
    counts
        .into_iter()
        .enumerate()
        .all(|(slot, [sent, received])| {
            let upload = if slot == LOST {
                large::lookup_matches(sent, bytes, 1, false)
            } else {
                (1..=CONTROL_BYTES).contains(&sent)
            };
            let read = if slot == 0 || proof == Proof::Streamed {
                large::lookup_matches(received, bytes, 1, false)
            } else {
                (1..=CONTROL_BYTES).contains(&received)
            };
            upload && read
        })
}

async fn counters(address: SocketAddrV4) -> Result<[u64; 3]> {
    let body = local::metrics(address, true).await?;
    let read = |name| {
        local::counter(
            &body,
            &format!("forge_mirror_repair_{name}_total{{group=\"0\"}} "),
        )
    };
    Ok([
        read("completions")?,
        read("failures")?,
        read("transfer_deferrals")?,
    ])
}

pub(crate) async fn run(binary: &Path, tools: &Tools, bytes: usize, proof: Proof) -> Result<()> {
    if procfs::loopback().is_none() {
        return Err("shared repair trial requires lo as the only interface".into());
    }
    let fixture = blob::Blob::new(bytes);
    let bytes = bytes as u64;
    let root = TrialDir::new()?;
    let mut trial = Trial {
        fleet: Fleet::new(LIMIT),
        binary,
        root: &root.0,
        config: root.0.join("catalog.conf"),
    };
    println!(
        "{}",
        json!({
            "type": "workload", "version": "verify-load-shared-large-repair-v1",
            "repair_proof": proof.name(), "sha256": fixture.digest.hash, "bytes": bytes,
            "binary_sha256": local::binary_hash(binary)?, "driver_sha256": local::binary_hash(&env::current_exe()?)?,
            "etcd_sha256": local::binary_hash(&tools.etcd)?, "etcdctl_sha256": local::binary_hash(&tools.etcdctl)?,
            "voters": 3, "owners": 3, "acknowledgements": 2, "host": local::machine(),
        })
    );
    let voters = start_voters(
        &mut trial.fleet,
        tools,
        &root.0,
        Instant::now() + START_LIMIT,
    )?;
    let mut owners = [0; 3];
    let mut ports = [0; 3];
    let mut pins = Vec::with_capacity(3);
    let mut relays = [None, None, None];
    for index in 0..3 {
        fs::create_dir(root.0.join(format!("owner-{index}")))?;
        owners[index] = trial.owner(index, 0)?;
        pins.push(pin(connect(owners[index]).await?).await?);
        let socket = reserve_relay(0)?;
        ports[index] = socket.local_addr()?.port();
        relays[index] = Some(Relay::start(socket, owners[index])?);
    }
    if pins.iter().collect::<std::collections::BTreeSet<_>>().len() != 3 {
        return Err("duplicate owner identities".into());
    }
    let mut init = trial.command("quorum-init-large");
    init.arg(super::ports(voters)).arg(super::ports(ports));
    trial
        .fleet
        .command("init", init, START_LIMIT)?
        .require_success()?;
    let bootstrap = local::binary_hash(&trial.config)?;
    let (revision, debt) = trial.status(ports, 0)?;
    if debt != 0 {
        return Err("expected a fresh catalog".into());
    }
    let (seed, _) = trial.router("seed-spool", None)?;

    relays[LOST]
        .take()
        .ok_or("missing original relay")?
        .stop()
        .await?;
    trial.fleet.stop(LOST + 3)?;
    let absent_socket = reserve_relay(ports[LOST])?;
    let dial = timeout(
        READY_LIMIT,
        tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, ports[LOST])),
    )
    .await?;
    if !matches!(dial, Err(error) if error.kind() == ErrorKind::ConnectionRefused) {
        return Err("seed write did not encounter a parked owner endpoint".into());
    }
    let seed_client = connect(seed).await?;
    watching(&mut trial.fleet, fixture.upload(&mut stream(seed_client))).await?;
    if trial.status(ports, 1)? != (revision, 1) {
        return Err("expected exactly one durable receipt and outstanding repair".into());
    }
    trial.fleet.stop(ROUTER)?;

    trial.owner(LOST, owners[LOST])?;
    let returning = connect(owners[LOST]).await?;
    if pin(returning.clone()).await? != pins[LOST] {
        return Err("returned owner changed identity".into());
    }
    match fixture.download_strict(&mut stream(returning)).await {
        Err(error)
            if error
                .downcast_ref::<Status>()
                .is_some_and(|status| status.code() == Code::NotFound) => {}
        _ => return Err("target lacked an exact pre-repair miss".into()),
    }
    for &owner in owners.iter().take(LOST) {
        fixture
            .download_strict(&mut stream(connect(owner).await?))
            .await?;
    }
    relays[LOST] = Some(Relay::start(absent_socket, owners[LOST])?);
    if trial.status(ports, 1)? != (revision, 1) {
        return Err("repair entered the measurement window without its original ticket".into());
    }

    let before = quiet(&relays).await?;
    let started = Instant::now();
    let (_, metrics) = trial.router("repair-spool", Some(proof))?;
    let mut samples = 0;
    let outcome = timeout(REPAIR_LIMIT, async {
        loop {
            trial.fleet.check()?;
            let (current, pending) = trial.status(ports, 1)?;
            samples += 1;
            if current != revision || pending > 1 {
                return Err("repair catalog changed".into());
            }
            if pending == 0 {
                let repair = counters(metrics).await?;
                if repair[0] != 0 {
                    return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(repair);
                }
            }
            sleep(Duration::from_secs(1)).await;
        }
    })
    .await;
    let elapsed = started.elapsed();
    let repair = match outcome {
        Ok(Ok(counters)) => counters,
        failed => {
            let error = match failed {
                Ok(Err(error)) => error,
                Err(error) => error.into(),
                Ok(Ok(_)) => unreachable!(),
            };
            println!(
                "{}",
                json!({
                    "type": "repair-incomplete", "repair_proof": proof.name(),
                    "elapsed_ns": elapsed.as_nanos() as u64, "status_samples": samples,
                    "error": error.to_string(),
                })
            );
            return Err(error);
        }
    };
    let counts = delta(before, quiet(&relays).await?)?;
    let wire_ok = check_wire(proof, bytes, counts);
    println!(
        "{}",
        json!({
            "type": "repair-window", "repair_proof": proof.name(), "config_revision": revision,
            "elapsed_ns_including_startup_and_poll": elapsed.as_nanos() as u64, "status_samples": samples,
            "owner_ports": owners, "catalog_ports": ports, "owner_pins": pins, "returning_owner_index": LOST,
            "router_to_owner_tcp_bytes_by_peer": counts.map(|[sent, _]| sent),
            "owner_to_router_tcp_bytes_by_peer": counts.map(|[_, received]| received),
            "repair_completions": repair[0], "repair_failures": repair[1], "repair_deferrals": repair[2],
            "wire_ok": wire_ok,
        })
    );
    if repair != [1, 0, 0] || !wire_ok || local::binary_hash(&trial.config)? != bootstrap {
        return Err("repair traffic, completion counters or bootstrap failed qualification".into());
    }

    trial.fleet.stop(ROUTER)?;
    for (index, port) in owners.into_iter().enumerate() {
        let channel = connect(port).await?;
        if pin(channel.clone()).await? != pins[index] {
            return Err("owner pin changed after repair".into());
        }
        fixture.download_strict(&mut stream(channel)).await?;
    }
    for relay in relays.into_iter().flatten() {
        relay.stop().await?;
    }
    for index in 0..3 {
        trial.fleet.stop(index + 3)?;
        let store = Store::open_large(
            &root.0.join(format!("owner-{index}")),
            large::MAX_BYTES,
            large::MAX_OBJECTS,
            large::MAX_PARTS,
            true,
        )?;
        if !store.verify(fixture.key, bytes)? {
            return Err("strict reopen lost a repaired copy".into());
        }
    }
    for slot in 0..3 {
        trial.fleet.stop(slot)?;
    }
    trial.fleet.require_empty()?;
    println!(
        "{}",
        json!({
            "type": "complete", "repair_proof": proof.name(), "config_revision": revision,
            "direct_verified_copies": 3, "strict_reopen_verified_copies": 3, "bootstrap_sha256": bootstrap,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proof_change_preserves_exact_source_and_upload() {
        let bytes = 16_777_253;
        let compact = [[91, bytes + 50], [74, 76], [bytes + 118, 142]];
        let legacy = [
            [91, bytes + 50],
            [74, bytes + 76],
            [bytes + 118, bytes + 142],
        ];
        assert!(check_wire(Proof::Compact, bytes, compact));
        assert!(check_wire(Proof::Streamed, bytes, legacy));
        assert!(!check_wire(Proof::Streamed, bytes, compact));
        assert!(!check_wire(Proof::Compact, bytes, legacy));
        for (from, to) in [(0, 2), (2, 1)] {
            let mut wrong = compact;
            wrong.swap(from, to);
            assert!(!check_wire(Proof::Compact, bytes, wrong));
        }
        assert!(delta(compact, legacy).is_ok());
        assert!(delta(legacy, compact).is_err());
    }
}
