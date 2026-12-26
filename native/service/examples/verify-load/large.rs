//! Paired strict-triplet cost of fresh large ActionCache lookup proofs.
//!
//! `--no-tcp-proxy` connects the router directly to the owners in the same
//! placement order. Its distinct workload version omits directional counts.
//! `--parallel-owners` requests parallel waves on the router only. The flag
//! in the workload receipt records configuration, since dispatch can fall
//! back to serial under resource pressure.
pub(super) mod blob;

use crate::{
    Result, api,
    local::{self, Server, TrialDir},
    owner_relay::Relay,
    procfs::{self, Sample},
    traffic::{self, Action, Op},
};
use blob::Blob;
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT, Store};
use serde_json::{Value, json};
use std::{ffi::OsStr, fs, future::Future, path::Path, sync::Arc, time::Duration};
use tokio::time::{Instant, sleep, timeout};
use tonic::transport::Endpoint;

pub const RUN_LIMIT: Duration = Duration::from_secs(600);
const ARM_LIMIT: Duration = Duration::from_secs(140);
pub(super) const RPC_LIMIT: Duration = Duration::from_secs(30);
pub(super) const MAX_BYTES: u64 = 192 << 20;
pub(super) const MAX_OBJECTS: u64 = 16;
pub(super) const MAX_PARTS: u64 = 16_384;
const COMPACT_MAX: u64 = 128 << 10;
const QUIET_TICK: Duration = Duration::from_millis(15);

#[derive(Clone, Copy, Default)]
pub struct Controls {
    pub no_tcp_proxy: bool,
    pub parallel_owners: bool,
}

impl Controls {
    fn version(self) -> &'static str {
        match (self.no_tcp_proxy, self.parallel_owners) {
            (false, false) => "verify-load-large-v2",
            (true, false) => "verify-load-large-direct-v1",
            (false, true) => "verify-load-large-parallel-v2",
            (true, true) => "verify-load-large-direct-parallel-v1",
        }
    }
}

pub fn size(raw: &OsStr) -> Result<usize> {
    let bytes: usize = raw
        .to_str()
        .ok_or("expected a decimal large fixture size")?
        .parse()?;
    if !(OBJECT_LIMIT + 1..=LARGE_OBJECT_LIMIT).contains(&bytes) {
        return Err("large fixture size must be greater than 16 MiB and at most 128 MiB".into());
    }
    Ok(bytes)
}

pub(super) fn command(binary: &Path, root: &Path, local_verify: bool) -> std::process::Command {
    let mut child = Server::command(binary, root);
    child
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    if local_verify {
        child.env("FORGE_LOCAL_VERIFY", "1");
    }
    child
}

fn router_command(
    binary: &Path,
    root: &Path,
    endpoints: String,
    local_verify: bool,
    parallel_owners: bool,
) -> std::process::Command {
    let mut child = command(binary, root, local_verify);
    if parallel_owners {
        child.env("FORGE_CLUSTER_PARALLEL", "1");
    }
    child
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_CLUSTER_SPOOL_DIR", root.join("router-spool"))
        .arg("cluster")
        .arg(root.join("authority"))
        .arg("0")
        .arg(endpoints);
    child
}

// On each relay the downstream TCP client is the router. Count both
// directions independently. The unused standby path must never be used.
type Counts = [(u64, u64, u64); 3];

fn counters(relays: &[Relay; 3]) -> Result<Counts> {
    let totals = relays.each_ref().map(Relay::totals);
    if totals.iter().any(|path| path[1] != (0, 0, 0)) {
        return Err("owner relay used its standby destination".into());
    }
    Ok(totals.map(|path| path[0]))
}

async fn quiet(relays: &[Relay; 3]) -> Result<Counts> {
    // Allow terminal frame accounting to settle before changing phases.
    // TCP counts still include any connection traffic within that interval.
    timeout(Duration::from_millis(500), async {
        let mut previous = counters(relays)?;
        loop {
            sleep(QUIET_TICK).await;
            let current = counters(relays)?;
            if current == previous {
                return Ok::<Counts, Box<dyn std::error::Error + Send + Sync>>(current);
            }
            previous = current;
        }
    })
    .await?
}

fn difference(before: Counts, after: Counts) -> Result<Counts> {
    let mut delta = [(0, 0, 0); 3];
    for ((value, (c0, up0, down0)), (c1, up1, down1)) in delta.iter_mut().zip(before).zip(after) {
        *value = (
            c1.checked_sub(c0).ok_or("owner connections regressed")?,
            up1.checked_sub(up0)
                .ok_or("router-to-owner bytes regressed")?,
            down1
                .checked_sub(down0)
                .ok_or("owner-to-router bytes regressed")?,
        );
    }
    Ok(delta)
}

pub(super) struct Phase {
    pub(super) counts: Option<Counts>,
    pub(super) elapsed: Duration,
    resources: Value,
}

impl Phase {
    pub(super) fn report(&self, actions: usize) -> Value {
        let mut report = json!({
            "completed": actions,
            "elapsed_ns": self.elapsed.as_nanos() as u64,
            "resources": self.resources,
        });
        if let Some(counts) = self.counts {
            let [to_owner, from_owner] = totals(counts);
            report["router_to_owner_tcp_bytes"] = json!(to_owner);
            report["owner_to_router_tcp_bytes"] = json!(from_owner);
            report["owners"] = json!(counts.map(|(opened, up, down)| json!({
                "opened": opened,
                "router_to_owner_tcp_bytes": up,
                "owner_to_router_tcp_bytes": down,
            })));
        }
        report
    }
}

pub(super) fn totals(counts: Counts) -> [u64; 2] {
    counts
        .into_iter()
        .fold([0, 0], |[up, down], (_, transmit, receive)| {
            [up + transmit, down + receive]
        })
}

pub(super) async fn measure(
    relays: Option<&[Relay; 3]>,
    pids: [u32; 4],
    isolated_loopback: bool,
    request: impl Future<Output = Result<()>>,
) -> Result<Phase> {
    let before = if let Some(relays) = relays {
        Some((relays, quiet(relays).await?))
    } else {
        None
    };
    let resources = Sample::capture(pids, isolated_loopback)?;
    let start = Instant::now();
    request.await?;
    let elapsed = start.elapsed();
    let counts = if let Some((relays, before)) = before {
        Some(difference(before, quiet(relays).await?)?)
    } else {
        None
    };
    Ok(Phase {
        counts,
        elapsed,
        resources: Sample::capture(pids, isolated_loopback)?.since(&resources)?,
    })
}

fn owner_ports(ports: [u16; 3], relays: Option<&[Relay; 3]>) -> String {
    relays
        .map_or(ports, |relays| relays.each_ref().map(Relay::port))
        .map(|port| port.to_string())
        .join(",")
}

async fn trial(
    binary: &Path,
    blob: &Blob,
    pair: usize,
    local_verify: bool,
    lookups: usize,
    isolated_loopback: bool,
    controls: Controls,
) -> Result<()> {
    let root = Arc::new(TrialDir::new()?);
    let paths: [_; 3] = std::array::from_fn(|slot| root.0.join(format!("owner-{slot}")));
    let mut owners = Vec::new();
    let mut ports = [0; 3];
    for (path, port) in paths.iter().zip(&mut ports) {
        fs::create_dir(path)?;
        let mut child = command(binary, &root.0, local_verify);
        child.env("FORGE_LARGE_BLOBS", "1").arg(path).arg("0");
        let (server, address, _) = Server::start(child, &root, None).await?;
        owners.push(server);
        *port = address.port();
    }
    let relays = if controls.no_tcp_proxy {
        None
    } else {
        Some([
            Relay::start_nodelay(ports[0], ports[1])?,
            Relay::start_nodelay(ports[1], ports[2])?,
            Relay::start_nodelay(ports[2], ports[0])?,
        ])
    };
    let endpoints = owner_ports(ports, relays.as_ref());
    let authority = root.0.join("authority");
    let spool = root.0.join("router-spool");
    fs::create_dir(&authority)?;
    fs::create_dir(&spool)?;
    let child = router_command(
        binary,
        &root.0,
        endpoints,
        local_verify,
        controls.parallel_owners,
    );
    let (mut router, address, _) = Server::start(child, &root, None).await?;
    let pids = [
        router.pid(),
        owners[0].pid(),
        owners[1].pid(),
        owners[2].pid(),
    ];
    let mut actions = traffic::connect(address).await?;
    let channel = timeout(
        RPC_LIMIT,
        Endpoint::from_shared(format!("http://{address}"))?.connect(),
    )
    .await??;
    let mut stream = blob::Client::new(channel.clone()).max_decoding_message_size((128 << 10) + 32);
    let caps = timeout(
        RPC_LIMIT,
        api::capabilities_client::CapabilitiesClient::new(channel)
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??
    .into_inner();
    if caps.cache_capabilities.map(|c| c.max_cas_blob_size_bytes) != Some(LARGE_OBJECT_LIMIT as i64)
    {
        return Err("expected the dedicated large router profile".into());
    }
    let action = Action::large_file(&blob.digest);
    let bytes = blob.digest.size_bytes as u64;
    let relay_refs = relays.as_ref();
    let upload = measure(
        relay_refs,
        pids,
        isolated_loopback,
        blob.upload(&mut stream),
    )
    .await?;
    let publish = measure(relay_refs, pids, isolated_loopback, async {
        Op::Publish
            .check_with_timeout(&mut actions, &action, RPC_LIMIT)
            .await?;
        Ok(())
    })
    .await?;
    let lookup = measure(relay_refs, pids, isolated_loopback, async {
        for _ in 0..lookups {
            Op::Lookup
                .check_with_timeout(&mut actions, &action, RPC_LIMIT)
                .await?;
        }
        Ok(())
    })
    .await?;
    let download = measure(
        relay_refs,
        pids,
        isolated_loopback,
        blob.download(&mut stream),
    )
    .await?;

    if !controls.no_tcp_proxy {
        let [Some(upload), Some(publish), Some(lookup), Some(download)] =
            [&upload, &publish, &lookup, &download].map(|phase| phase.counts)
        else {
            return Err("missing owner relay counts".into());
        };
        if upload.iter().any(|&(_, sent, _)| sent < bytes)
            || publish.iter().any(|&(_, _, got)| got < bytes)
            || totals(download)[1] < bytes
            || !lookup_matches(totals(lookup)[1], bytes, lookups, local_verify)
        {
            return Err(format!(
                "directional accounting mismatch: pair {pair}, local={local_verify}, upload={upload:?}, publication={publish:?}, lookup={lookup:?}, download={download:?}",
            )
            .into());
        }
    }

    router.running()?;
    router.stop().await?;
    drop(relays);
    for mut owner in owners {
        owner.running()?;
        owner.stop().await?;
    }
    for (slot, path) in paths.iter().enumerate() {
        let store = Store::open_large(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS, true)?;
        if !store.verify(blob.key, bytes)? {
            return Err(format!("owner {slot} lost the verified payload after reopen").into());
        }
    }
    println!(
        "{}",
        json!({
            "type": "large-trial", "pair": pair, "local_verify_requested": local_verify,
            "upload": upload.report(1), "publish": publish.report(1),
            "lookup": lookup.report(lookups), "download": download.report(1),
            "verified_owner_copies_after_reopen": 3,
        })
    );
    Ok(())
}

pub(super) fn lookup_matches(
    owner_tcp_bytes: u64,
    fixture: u64,
    completed: usize,
    local_verify: bool,
) -> bool {
    let overhead = COMPACT_MAX * completed as u64;
    if local_verify {
        (1..=overhead).contains(&owner_tcp_bytes)
    } else {
        let payload = fixture * completed as u64;
        (payload..=payload + overhead).contains(&owner_tcp_bytes)
    }
}

pub async fn run(
    binary: &Path,
    bytes: usize,
    quick: bool,
    loopback: bool,
    controls: Controls,
) -> Result<()> {
    let (pairs, lookups) = if quick { (1, 1) } else { (2, 3) };
    let isolated_loopback = loopback && procfs::loopback().is_some();
    let blob = Blob::new(bytes);
    let mut workload = json!({
        "type": "workload", "version": controls.version(), "pairs": pairs,
        "lookups_per_arm": lookups, "file_bytes": bytes, "file_sha256": blob.digest.hash,
        "binary_sha256": local::binary_hash(binary)?, "host": local::machine(),
        "acks": 3, "clients": 1, "isolated_loopback_available": isolated_loopback,
    });
    workload["owner_transport"] = json!(if controls.no_tcp_proxy {
        "direct"
    } else {
        "relay_nodelay"
    });
    if controls.parallel_owners {
        workload["parallel_owners_requested"] = json!(true);
    }
    println!("{workload}");
    for pair in 0..pairs {
        for local_verify in [pair % 2 != 0, pair % 2 == 0] {
            timeout(
                ARM_LIMIT,
                trial(
                    binary,
                    &blob,
                    pair + 1,
                    local_verify,
                    lookups,
                    isolated_loopback,
                    controls,
                ),
            )
            .await
            .map_err(|_| {
                format!(
                    "large trial deadline: pair {}, local={local_verify}",
                    pair + 1
                )
            })??;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_accounting_rejects_missing_and_streamed_data_for_the_local_arm() {
        let bytes = (OBJECT_LIMIT + 37) as u64;
        assert!(lookup_matches(bytes * 3, bytes, 3, false));
        assert!(!lookup_matches(bytes * 3 - 1, bytes, 3, false));
        assert!(!lookup_matches(bytes * 4, bytes, 3, false));
        assert!(lookup_matches(1024, bytes, 3, true));
        assert!(!lookup_matches(0, bytes, 3, true));
        assert!(!lookup_matches(bytes * 3, bytes, 3, true));
    }

    #[test]
    fn direct_uses_owner_ports_in_placement_order() {
        assert_eq!(
            owner_ports([19003, 19001, 19002], None),
            "19003,19001,19002"
        );
    }

    #[test]
    fn only_counted_phases_report_directional_traffic() {
        let mut phase = Phase {
            counts: None,
            elapsed: Duration::from_nanos(123),
            resources: json!({ "processes": {}, "loopback": null }),
        };
        assert_eq!(
            phase.report(1),
            json!({
                "completed": 1, "elapsed_ns": 123,
                "resources": { "processes": {}, "loopback": null },
            })
        );
        phase.counts = Some([(1, 3, 5), (2, 7, 11), (3, 13, 17)]);
        let report = phase.report(1);
        assert_eq!(report["router_to_owner_tcp_bytes"], 23);
        assert_eq!(report["owner_to_router_tcp_bytes"], 33);
        assert_eq!(
            report["owners"][1],
            json!({"opened": 2, "router_to_owner_tcp_bytes": 7, "owner_to_router_tcp_bytes": 11})
        );
    }

    #[test]
    fn parallel_flag_is_router_only_and_keeps_strict_acks() {
        let binary = Path::new("forge-service");
        let root = Path::new("/scratch");
        let endpoints = "19003,19001,19002";
        let owner = command(binary, root, true);
        let serial = router_command(binary, root, endpoints.into(), true, false);
        let parallel = router_command(binary, root, endpoints.into(), true, true);
        for command in [&owner, &serial] {
            assert!(
                command
                    .get_envs()
                    .all(|(key, _)| key != "FORGE_CLUSTER_PARALLEL")
            );
        }
        assert!(parallel.get_envs().any(|(key, value)| {
            key == "FORGE_CLUSTER_PARALLEL" && value == Some(OsStr::new("1"))
        }));
        for command in [&serial, &parallel] {
            assert!(command.get_envs().any(|(key, value)| {
                key == "FORGE_MIRROR_ACKS" && value == Some(OsStr::new("3"))
            }));
            assert_eq!(command.get_args().last(), Some(OsStr::new(endpoints)));
        }
    }

    #[test]
    fn transport_and_parallel_axes_have_distinct_versions() {
        for (no_tcp_proxy, parallel_owners, expected) in [
            (false, false, "verify-load-large-v2"),
            (true, false, "verify-load-large-direct-v1"),
            (false, true, "verify-load-large-parallel-v2"),
            (true, true, "verify-load-large-direct-parallel-v1"),
        ] {
            assert_eq!(
                Controls {
                    no_tcp_proxy,
                    parallel_owners,
                }
                .version(),
                expected
            );
        }
    }
}
