//! A healthy, serial ABBA of shared-large action lookup and output retrieval.
mod mirror;

use super::*;
use crate::{
    api,
    large::{self, RPC_LIMIT, blob},
    owner_relay::Relay,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, Store};
use std::{env, os::unix::fs::DirBuilderExt};
use tonic::transport::{Channel, Endpoint};

pub(crate) const LIMIT: Duration = Duration::from_secs(420);
const ORDER: [bool; 4] = [false, true, true, false];

fn command(binary: &Path, root: &Path, op: &str, config: &Path) -> Command {
    let mut job = Server::command(binary, root);
    job.env("FORGE_MIRROR_ACKS", "2").arg(op).arg(config);
    job
}

fn status_cut(status: &Value, health: &Value, endpoints: [u16; 3]) -> Result<u64> {
    let revision = status["revision"]
        .as_u64()
        .filter(|&v| v > 0)
        .ok_or("missing placement revision")?;
    for report in [status, health] {
        if report["state"] != "active"
            || report["generation"] != 1
            || report["revision"] != revision
            || report["acks"] != 2
            || report["repairs"] != 0
            || !report["destination"].is_null()
        {
            return Err("expected the same active generation and zero outstanding repairs".into());
        }
    }
    if status["groups"] != json!([endpoints])
        || status["objects"] != 1
        || status["actions"] != 1
        || health["schema"] != "forge-quorum-health-v1"
    {
        return Err("expected one blob, one action and the enrolled owner group".into());
    }
    let [group] = health["groups"]
        .as_array()
        .ok_or("missing health groups")?
        .as_slice()
    else {
        return Err("expected one pinned health group".into());
    };
    if group["ports"] != json!(endpoints)
        || group["responding_members"] != 3
        || group["status"] != "full"
    {
        return Err("not all enrolled owner pins are responding".into());
    }
    Ok(revision)
}

struct Rig<'a> {
    fleet: Fleet,
    relays: [Relay; 3],
    binary: &'a Path,
    root: &'a Path,
    config: PathBuf,
}

impl Rig<'_> {
    fn audit(&mut self) -> Result<u64> {
        let mut report = |op| -> Result<Value> {
            let job = command(self.binary, self.root, op, &self.config);
            let out = self
                .fleet
                .command(op, job, COMMAND_LIMIT)?
                .success_stdout()?;
            Ok(serde_json::from_slice(&out)?)
        };
        status_cut(
            &report("quorum-status")?,
            &report("quorum-health")?,
            self.relays.each_ref().map(Relay::port),
        )
    }

    async fn router(&mut self, label: &str, local_verify: bool) -> Result<(Channel, SocketAddrV4)> {
        let spool = self.root.join(label);
        fs::DirBuilder::new().mode(0o700).create(&spool)?;
        let (metrics_socket, metrics_port) = reserve()?;
        let mut job = command(self.binary, self.root, "quorum-router", &self.config);
        job.arg("0")
            .env("FORGE_INVENTORY_PORT", metrics_port.to_string())
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_CLUSTER_SPOOL_DIR", spool);
        if local_verify {
            job.env("FORGE_LOCAL_VERIFY", "1");
        }
        drop(metrics_socket);
        self.fleet.start(ROUTER, label, job, true)?;
        let port = self.fleet.readiness(ROUTER, READY_LIMIT)?;
        require_listener(&self.fleet, ROUTER, port)?;
        require_listener(&self.fleet, ROUTER, metrics_port)?;
        let channel = watching(&mut self.fleet, async {
            let channel = Endpoint::from_shared(endpoint(port))?
                .connect_timeout(READY_LIMIT)
                .connect()
                .await?;
            let mut request = tonic::Request::new(api::GetCapabilitiesRequest::default());
            request.set_timeout(READY_LIMIT);
            let caps = timeout(
                READY_LIMIT,
                api::capabilities_client::CapabilitiesClient::new(channel.clone())
                    .max_decoding_message_size(4096)
                    .get_capabilities(request),
            )
            .await??
            .into_inner();
            if caps.cache_capabilities.map(|c| c.max_cas_blob_size_bytes)
                != Some(LARGE_OBJECT_LIMIT as i64)
            {
                return Err("expected the dedicated shared large router profile".into());
            }
            Ok(channel)
        })
        .await?;
        Ok((
            channel,
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, metrics_port),
        ))
    }

    async fn measure(&mut self, work: impl Future<Output = Result<()>>) -> Result<large::Phase> {
        let pids = [
            self.fleet.pid(ROUTER)?,
            self.fleet.pid(3)?,
            self.fleet.pid(4)?,
            self.fleet.pid(5)?,
        ];
        watching(
            &mut self.fleet,
            large::measure(Some(&self.relays), pids, true, work),
        )
        .await
    }
}

fn stream(channel: Channel) -> blob::Client {
    blob::Client::new(channel).max_decoding_message_size((128 << 10) + 32)
}

fn wire_matches(phase: &large::Phase, bytes: u64, calls: usize, compact: bool) -> Result<bool> {
    let counts = phase.counts.ok_or("missing per-owner TCP counters")?;
    let [sent, received] = large::totals(counts);
    Ok(sent > 0 && large::lookup_matches(received, bytes, calls, compact))
}

fn peer_wire_matches(
    counts: [(u64, u64, u64); 3],
    selected: [u64; 3],
    bytes: u64,
    compact: bool,
) -> bool {
    // Unselected peers may still exchange HTTP/2 control traffic. A selected
    // peer must have carried both directions and, for streaming, its share
    // of the logical payload. The existing aggregate bound caps overhead.
    counts
        .into_iter()
        .zip(selected)
        .all(|((_, sent, received), work)| {
            work == 0 || {
                let minimum = if compact {
                    Some(1)
                } else {
                    bytes.checked_mul(work)
                };
                sent > 0 && minimum.is_some_and(|minimum| received >= minimum)
            }
        })
}

fn measured_wire_matches(
    phase: &large::Phase,
    selected: [u64; 3],
    bytes: u64,
    calls: usize,
    compact: bool,
) -> Result<bool> {
    let counts = phase.counts.ok_or("missing per-owner TCP counters")?;
    Ok(wire_matches(phase, bytes, calls, compact)?
        && peer_wire_matches(counts, selected, bytes, compact))
}

async fn measure_calls(
    rig: &mut Rig<'_>,
    calls: usize,
    mut request: impl AsyncFnMut() -> Result<()>,
) -> Result<(large::Phase, Vec<u64>)> {
    let mut latencies = Vec::with_capacity(calls);
    let phase = rig
        .measure(async {
            for index in 0..calls {
                let start = Instant::now();
                request()
                    .await
                    .map_err(|err| format!("call {} of {calls}: {err}", index + 1))?;
                latencies.push(start.elapsed().as_nanos() as u64);
            }
            Ok(())
        })
        .await?;
    Ok((phase, latencies))
}

pub(crate) async fn run(binary: &Path, tools: &Tools, bytes: usize, quick: bool) -> Result<()> {
    if procfs::loopback().is_none() {
        return Err("shared large trials require lo as the only interface".into());
    }
    let calls = if quick { 1 } else { 8 };
    let fixture = blob::Blob::new(bytes);
    let action = Action::large_file(&fixture.digest);
    let root = TrialDir::new()?;
    let mut fleet = Fleet::new(LIMIT);
    let user_hz = procfs::clock_ticks()?;
    println!(
        "{}",
        json!({
            "type": "workload", "version": "verify-load-shared-large-v2",
            "binary_sha256": local::binary_hash(binary)?,
            "driver_sha256": local::binary_hash(&env::current_exe()?)?,
            "etcd_sha256": local::binary_hash(&tools.etcd)?,
            "etcdctl_sha256": local::binary_hash(&tools.etcdctl)?, "host": local::machine(),
            "user_hz": user_hz, "voters": 3, "owners": 3, "acknowledgements": 2,
            "fixture": {"sha256": fixture.digest.hash, "bytes": bytes},
            "action": {"sha256": action.digest().hash, "bytes": action.digest().size_bytes},
            "order_local_verify": ORDER, "calls_per_measured_phase": calls, "clients": 1,
        })
    );

    let voters = start_voters(&mut fleet, tools, &root.0, Instant::now() + START_LIMIT)?;
    let paths = [0, 1, 2].map(|slot| root.0.join(format!("owner-{slot}")));
    let mut owners = [0; 3];
    for (index, (path, port)) in paths.iter().zip(&mut owners).enumerate() {
        fs::create_dir(path)?;
        let slot = index + 3;
        let mut job = large::command(binary, &root.0, true);
        job.env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("TOKIO_WORKER_THREADS", "2")
            .arg(path)
            .arg("0");
        fleet.start(slot, ROLES[slot], job, true)?;
        *port = fleet.readiness(slot, READY_LIMIT)?;
        require_listener(&fleet, slot, *port)?;
    }
    let relays = [
        Relay::start_nodelay(owners[0], owners[1])?,
        Relay::start_nodelay(owners[1], owners[2])?,
        Relay::start_nodelay(owners[2], owners[0])?,
    ];
    let config = root.0.join("catalog.conf");
    let endpoints = relays.each_ref().map(Relay::port);
    let mut init = command(binary, &root.0, "quorum-init-large", &config);
    init.arg(ports(voters)).arg(ports(endpoints));
    fleet
        .command("enroll large catalog", init, START_LIMIT)?
        .require_success()?;
    let bootstrap = local::binary_hash(&config)?;
    let mut rig = Rig {
        fleet,
        relays,
        binary,
        root: &root.0,
        config,
    };

    let (channel, _) = rig.router("seed-router", false).await?;
    let mut ac = traffic::Client::new(channel.clone()).max_decoding_message_size(4096);
    let mut upload_stream = stream(channel);
    let upload = rig.measure(fixture.upload(&mut upload_stream)).await?;
    let publication = rig
        .measure(async {
            Op::Publish
                .check_with_timeout(&mut ac, &action, RPC_LIMIT)
                .await?;
            Ok(())
        })
        .await?;
    let bytes = bytes as u64;
    let upload_counts = upload.counts.ok_or("missing upload counts")?;
    let publish_counts = publication.counts.ok_or("missing publication counts")?;
    let all_copies =
        upload_counts
            .iter()
            .zip(publish_counts)
            .all(|(&(_, sent, _), (_, _, received))| {
                large::lookup_matches(sent, bytes, 1, false)
                    && large::lookup_matches(received, bytes, 1, false)
            });
    println!(
        "{}",
        json!({
            "type": "seed", "upload": upload.report(1), "publish": publication.report(1),
            "all_three_streamed": all_copies,
        })
    );
    if !all_copies {
        return Err("seed did not stream the single payload to and from all three owners".into());
    }
    drop((ac, upload_stream));
    rig.fleet.stop(ROUTER)?;
    let revision = rig.audit()?;
    println!(
        "{}",
        json!({
            "type": "placement", "generation": 1, "revision": revision,
            "bootstrap_sha256": bootstrap, "owner_relay_ports": endpoints, "owner_ports": owners,
        })
    );

    for (index, compact) in ORDER.into_iter().enumerate() {
        let arm = index + 1;
        println!(
            "{}",
            json!({"type": "arm_begin", "arm": arm, "local_verify": compact})
        );
        let (channel, metrics) = rig.router(&format!("arm-{arm}"), compact).await?;
        let mut read = stream(channel.clone());
        let warm_lookup = rig
            .measure(action.lookup_strict(channel.clone(), RPC_LIMIT))
            .await?;
        let warm_read = rig.measure(fixture.download_strict(&mut read)).await?;
        let warm_ok = wire_matches(&warm_lookup, bytes, 1, compact)?
            && wire_matches(&warm_read, bytes, 1, false)?;
        println!(
            "{}",
            json!({
                "type": "warm", "arm": arm, "lookup": warm_lookup.report(1),
                "download": warm_read.report(1), "wire_ok": warm_ok,
            })
        );
        if !warm_ok {
            return Err(format!("arm {arm}: unexpected warm-up TCP totals").into());
        }

        let before_lookup = mirror::scrape(metrics).await?;
        let (lookup, lookup_ns) = measure_calls(&mut rig, calls, async || {
            action.lookup_strict(channel.clone(), RPC_LIMIT).await
        })
        .await
        .map_err(|error| format!("arm {arm} lookup: {error}"))?;
        let after_lookup = mirror::scrape(metrics).await?;
        let lookup_delta = after_lookup.since(before_lookup)?;
        let lookup_ok =
            measured_wire_matches(&lookup, lookup_delta.selected, bytes, calls, compact)?;
        let lookup_counters_ok = lookup_delta.exact(calls as u64);
        println!(
            "{}",
            json!({
                "type": "phase", "arm": arm, "kind": "lookup", "local_verify": compact,
                "latency_ns": lookup_ns, "verified_actions": calls, "wire_ok": lookup_ok,
                "mirror_counters_ok": lookup_counters_ok, "router_mirror": lookup_delta.report(),
                "measure": lookup.report(calls),
            })
        );
        if !lookup_ok || !lookup_counters_ok {
            return Err(
                format!("arm {arm}: lookup wire traffic or owner selections disagree").into(),
            );
        }

        let (download, download_ns) = measure_calls(&mut rig, calls, async || {
            fixture.download_strict(&mut read).await
        })
        .await
        .map_err(|error| format!("arm {arm} download: {error}"))?;
        let download_delta = mirror::scrape(metrics).await?.since(after_lookup)?;
        let download_counters_ok = download_delta.exact(calls as u64);
        let download_ok =
            measured_wire_matches(&download, download_delta.selected, bytes, calls, false)?;
        println!(
            "{}",
            json!({
                "type": "phase", "arm": arm, "kind": "download", "local_verify": compact,
                "latency_ns": download_ns, "verified_payload_bytes": bytes * calls as u64,
                "wire_ok": download_ok, "mirror_counters_ok": download_counters_ok,
            "router_mirror": download_delta.report(), "measure": download.report(calls),
            })
        );
        if !download_ok
            || !download_counters_ok
            || rig.audit()? != revision
            || local::binary_hash(&rig.config)? != bootstrap
        {
            return Err(format!(
                "arm {arm}: download wire traffic, owner selections or placement changed"
            )
            .into());
        }
        drop((channel, read));
        rig.fleet.stop(ROUTER)?;
        if fs::read_dir(root.0.join(format!("arm-{arm}")))?
            .next()
            .is_some()
        {
            return Err(format!("arm {arm}: spool is not empty after router stop").into());
        }
        println!(
            "{}",
            json!({
                "type": "arm_complete", "arm": arm, "local_verify": compact, "revision": revision,
                "lookup_plus_download_ns": (lookup.elapsed + download.elapsed).as_nanos() as u64,
            })
        );
    }
    drop(rig.relays);
    for (index, path) in paths.iter().enumerate() {
        rig.fleet.stop(index + 3)?;
        let store = Store::open_large(
            path,
            large::MAX_BYTES,
            large::MAX_OBJECTS,
            large::MAX_PARTS,
            true,
        )?;
        if !store.verify(fixture.key, bytes)? {
            return Err(format!("owner {index} lost the fixture on strict reopen").into());
        }
    }
    for slot in 0..3 {
        rig.fleet.stop(slot)?;
    }
    rig.fleet.require_empty()?;
    println!(
        "{}",
        json!({
            "type": "complete", "arms": ORDER.len(), "revision": revision,
            "verified_owner_copies_after_reopen": 3,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn streaming_requires_payload_bytes_from_each_selected_owner() {
        let bytes = 16_777_217;
        let selected = [1, 0, 2];
        let matched = [(0, 110, bytes), (0, 0, 27), (0, 246, 2 * bytes)];
        assert!(peer_wire_matches(matched, selected, bytes, false));

        let wrong_peer = [matched[2], matched[1], matched[0]];
        let [_, received] = large::totals(wrong_peer);
        assert!(large::lookup_matches(received, bytes, 3, false));
        assert!(!peer_wire_matches(wrong_peer, selected, bytes, false));
    }

    #[test]
    fn compact_owner_requires_both_directions_but_unselected_control_is_allowed() {
        let bytes = 16_777_217;
        let selected = [0, 2, 1];
        let matched = [(0, 0, 27), (0, 220, 152), (0, 110, 76)];
        assert!(peer_wire_matches(matched, selected, bytes, true));

        for missing_direction in [(0, 0, 76), (0, 110, 0)] {
            let wrong_peer = [matched[0], matched[1], missing_direction];
            let [sent, received] = large::totals(wrong_peer);
            assert!(sent > 0 && large::lookup_matches(received, bytes, 3, true));
            assert!(!peer_wire_matches(wrong_peer, selected, bytes, true));
        }
    }

    #[test]
    fn placement_cut_requires_same_pinned_endpoints_counts_and_revision() {
        let ports = [10101, 10102, 10103];
        let mut status = json!({
            "state": "active", "generation": 1, "revision": 24, "acks": 2, "repairs": 0,
            "groups": [ports], "objects": 1, "actions": 1, "destination": null,
        });
        let mut health = status.clone();
        health["schema"] = json!("forge-quorum-health-v1");
        health["groups"] = json!([{"ports": ports, "responding_members": 3, "status": "full"}]);
        assert_eq!(status_cut(&status, &health, ports).unwrap(), 24);
        for (field, value) in [
            ("revision", json!(25)),
            ("repairs", json!(1)),
            ("groups", json!([[ports[1], ports[0], ports[2]]])),
            ("objects", json!(2)),
        ] {
            let old = std::mem::replace(&mut status[field], value);
            assert!(status_cut(&status, &health, ports).is_err());
            status[field] = old;
        }
        health["groups"][0]["responding_members"] = json!(2);
        assert!(status_cut(&status, &health, ports).is_err());
    }
}
