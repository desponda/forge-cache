//! Catalog-audited fresh writes through independently started loopback routers.
use super::{BATCH, BYTES, Blob, MAX_ITEMS, Result, rpc, wave};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinSet;
use tonic::{Code, transport::Channel};

#[allow(dead_code)]
#[path = "../forge-verify/process.rs"]
mod process;

#[path = "receipts/reconcile.rs"]
mod reconcile;

#[cfg(test)]
#[path = "receipts/audit_tests.rs"]
mod audit_tests;

#[cfg(test)]
#[path = "receipts/measurement_tests.rs"]
mod measurement_tests;

const MAX_ROUTERS: usize = 4;
pub(super) const MAX_ARGS: usize = 7 + MAX_ROUTERS;
pub(super) const USAGE: &str = "usage: quorum-load {receipts|singletons} FORGE CONFIG ACKS FIRST COUNT CLIENTS PORT_A PORT_B [PORT_C [PORT_D]]\n\
    Use absolute paths to the trusted service executable and a fresh, isolated catalog.\n\
    ACKS is 2 or 3. CLIENTS is 1, 4 or 16. Each client has its own channel.\n\
    Use a fresh catalog and owner stores for each run. All offered receipts must\n\
    commit and all acknowledged bytes must cross-read for the run to pass.\n\
    singletons sends one object in each BatchUpdateBlobs RPC.";
const PAGE: usize = 64;
const CLI: Duration = Duration::from_secs(12);
const CAPTURE: usize = 32 << 10;

#[derive(Clone, Copy)]
pub(super) enum Mode {
    Batches,
    Singletons,
}

impl Mode {
    fn write_batch(self) -> usize {
        match self {
            Self::Batches => BATCH,
            Self::Singletons => 1,
        }
    }

    fn workload(self) -> &'static str {
        match self {
            Self::Batches => "forge-quorum-receipts-v1",
            Self::Singletons => "forge-quorum-singletons-v1",
        }
    }
}

struct Options {
    forge: PathBuf,
    config: PathBuf,
    acks: u64,
    first: u64,
    count: usize,
    clients: usize,
    ports: Vec<u16>,
}

impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let [forge, config, acks, first, count, clients, ports @ ..] = args else {
            return Err(USAGE.into());
        };
        let (forge, config) = (PathBuf::from(forge), PathBuf::from(config));
        let (acks, first, count, clients): (u64, u64, usize, usize) = (
            acks.parse()?,
            first.parse()?,
            count.parse()?,
            clients.parse()?,
        );
        let ports: Vec<u16> = ports
            .iter()
            .map(|port| port.parse())
            .collect::<std::result::Result<_, _>>()?;
        if !forge.is_absolute()
            || !config.is_absolute()
            || !matches!(acks, 2 | 3)
            || !matches!(clients, 1 | 4 | 16)
            || !(clients..=MAX_ITEMS).contains(&count)
            || first.checked_add(count as u64 - 1).is_none()
            || !(2..=MAX_ROUTERS).contains(&ports.len())
            || ports.contains(&0)
            || ports.iter().collect::<BTreeSet<_>>().len() != ports.len()
        {
            return Err(USAGE.into());
        }
        Ok(Self {
            forge,
            config,
            acks,
            first,
            count,
            clients,
            ports,
        })
    }

    fn indices(&self) -> Vec<Vec<usize>> {
        (0..self.clients)
            .map(|lane| {
                (self.count * lane / self.clients..self.count * (lane + 1) / self.clients).collect()
            })
            .collect()
    }

    fn ids(&self, indices: &BTreeSet<usize>) -> Vec<u64> {
        indices.iter().map(|&i| self.first + i as u64).collect()
    }

    async fn observe(&self, verb: &str, args: &[&str]) -> Result<Value> {
        let mut command = Command::new(&self.forge);
        command
            .env_clear()
            .env("FORGE_MIRROR_ACKS", self.acks.to_string())
            .env("TOKIO_WORKER_THREADS", "2")
            .arg(verb)
            .arg(&self.config)
            .args(args);
        let data = tokio::task::spawn_blocking(move || {
            process::run_with_limit(&mut command, CLI, CAPTURE)
        })
        .await??;
        Ok(serde_json::from_slice(&data)?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cut {
    generation: u64,
    epoch: i64,
    revision: i64,
}

fn positive(value: &Value) -> Result<i64> {
    value
        .as_i64()
        .filter(|&n| n > 0)
        .ok_or_else(|| "invalid catalog revision".into())
}

fn cut(page: &Value) -> Result<Cut> {
    let generation = page["generation"]
        .as_u64()
        .filter(|&n| n > 0)
        .ok_or("invalid catalog generation")?;
    let epoch = positive(&page["placement_revision"])?;
    let revision = positive(&page["revision"])?;
    if page["schema"] != "forge-quorum-inventory-v1"
        || page["kind"] != "receipts"
        || revision < epoch
    {
        return Err("invalid receipt inventory identity".into());
    }
    Ok(Cut {
        generation,
        epoch,
        revision,
    })
}

fn status_ok(status: &Value, own: &Options, cut: &Cut, count: usize) -> bool {
    status["state"] == "active"
        && status["acks"] == own.acks
        && status["generation"] == cut.generation
        && status["revision"] == cut.epoch
        && status["objects"] == count
        && status["actions"] == 0
}

fn next_cursor<'a>(page: &'a Value, remaining: usize, previous: &str) -> Result<Option<&'a str>> {
    match page.get("next_cursor") {
        Some(Value::Null) if remaining == 0 => Ok(None),
        Some(Value::String(next)) if remaining != 0 && !next.is_empty() && next != previous => {
            Ok(Some(next))
        }
        _ => Err("missing or invalid receipt cursor".into()),
    }
}

async fn empty(options: &Options) -> Result<Cut> {
    let status = options.observe("quorum-status", &[]).await?;
    let page = options
        .observe("quorum-inventory", &["receipts", "1", "-"])
        .await?;
    let cut = cut(&page)?;
    next_cursor(&page, 0, "-")?;
    if !status_ok(&status, options, &cut, 0)
        || status["repairs"] != 0
        || page["remaining"] != 0
        || page["entries"] != json!([])
    {
        return Err(
            "receipt run needs an active, empty catalog with the enrolled ACK policy".into(),
        );
    }
    Ok(cut)
}

struct Audit {
    cut: Cut,
    committed: BTreeSet<usize>,
    repairs: u64,
}

async fn audit(
    options: &Options,
    before: &Cut,
    expected: &BTreeMap<&str, usize>,
    mut observe: impl AsyncFnMut(&str, &[&str]) -> Result<Value>,
) -> Result<Audit> {
    let mut cursor = "-".to_owned();
    let mut first = None;
    let mut committed = BTreeSet::new();
    let expected_size = BYTES.to_string();
    let mut last = String::new();
    let mut total = None;
    for _ in 0..options.count.div_ceil(PAGE).max(1) {
        let page = observe("quorum-inventory", &["receipts", "64", &cursor]).await?;
        let now = cut(&page)?;
        if now.epoch != before.epoch
            || now.generation != before.generation
            || now.revision < before.revision
            || first.as_ref().is_some_and(|first| first != &now)
        {
            return Err("receipt inventory changed placement or cut".into());
        }
        first.get_or_insert_with(|| now.clone());
        let rows = page["entries"].as_array().ok_or("missing receipt rows")?;
        let remaining = page["remaining"]
            .as_u64()
            .filter(|&n| n <= options.count as u64)
            .ok_or("invalid remaining receipt count")? as usize;
        let seen = committed.len() + rows.len() + remaining;
        if rows.len() > PAGE
            || seen > options.count
            || *total.get_or_insert(seen) != seen
            || rows.is_empty() && (remaining != 0 || !committed.is_empty())
        {
            return Err("invalid receipt page accounting".into());
        }
        for row in rows {
            let hash = row["sha256"].as_str().ok_or("receipt hash missing")?;
            let index = *expected
                .get(hash)
                .ok_or("unexpected receipt outside the fixture")?;
            let created = row["mod_revision"]
                .as_str()
                .ok_or("receipt revision missing")?
                .parse::<i64>()?;
            if last.as_str() >= hash
                || row["size"].as_str() != Some(expected_size.as_str())
                || !(before.revision < created && created <= now.revision)
                || !committed.insert(index)
            {
                return Err("invalid order, size or revision in receipt inventory".into());
            }
            hash.clone_into(&mut last);
        }
        match next_cursor(&page, remaining, &cursor)? {
            Some(next) => next.clone_into(&mut cursor),
            None => {
                let status = observe("quorum-status", &[]).await?;
                let repairs = status["repairs"].as_u64().ok_or("missing repair counter")?;
                if !status_ok(&status, options, &now, committed.len()) {
                    return Err("receipt inventory and final catalog status disagree".into());
                }
                return Ok(Audit {
                    cut: now,
                    committed,
                    repairs,
                });
            }
        }
    }
    Err("receipt inventory did not finish within the fixture page bound".into())
}

async fn endpoints(ports: &[u16], blobs: Arc<[Blob]>) -> Result<()> {
    let mut tasks: JoinSet<Result<()>> = JoinSet::new();
    for &port in ports {
        let blobs = Arc::clone(&blobs);
        tasks.spawn(async move {
            rpc::require_routed_missing(rpc::connect(port).await?, &blobs)
                .await
                .map_err(|error| format!("router {port} preflight: {error}").into())
        });
    }
    while let Some(probe) = tasks.join_next().await {
        probe??;
    }
    Ok(())
}

struct Phase {
    elapsed: u64,
    lanes: Vec<wave::Lane>,
}

impl Phase {
    fn collect(
        self,
        options: &Options,
        ports: &[u16],
        plan: &[Vec<usize>],
        batch_items: usize,
    ) -> Result<Report> {
        if self.lanes.len() != plan.len() || ports.len() != plan.len() {
            return Err("receipt wave lost a client result".into());
        }
        let elapsed = self.elapsed;
        let calls = plan
            .iter()
            .map(|items| items.len().div_ceil(batch_items))
            .sum();
        let mut timings = wave::Timings::with_capacity(calls);
        let mut confirmed = BTreeSet::new();
        let mut by_lane = Vec::new();
        let mut exhaustion_by_router: BTreeMap<u16, BTreeMap<&'static str, usize>> = options
            .ports
            .iter()
            .map(|&port| (port, BTreeMap::new()))
            .collect();
        let mut bad = false;
        for (client, lane) in self.lanes.into_iter().enumerate() {
            if lane.index != client
                || !lane
                    .slots
                    .iter()
                    .map(|slot| slot.indices.as_slice())
                    .eq(plan[client].chunks(batch_items))
            {
                return Err(format!("client {client} RPC sequence differs from fixture").into());
            }
            // Receipts use one channel per lane, including cross-reads.
            // The selected endpoint is a lane index, even on a shared port.
            if lane.endpoint != client {
                return Err(format!("client {client} used an unassigned RPC endpoint").into());
            }
            let mut endpoint = wave::Endpoint::with_capacity(lane.slots.len());
            let mut accepted = BTreeSet::new();
            for slot in lane.slots {
                if slot.outcome.items.as_ref().is_some_and(|items| {
                    slot.outcome.transport != Code::Ok || items.len() != slot.indices.len()
                }) {
                    return Err(
                        format!("client {client} RPC item evidence contradicts its call").into(),
                    );
                }
                endpoint.record(slot, &mut accepted);
            }
            timings.extend(&endpoint);
            bad |= endpoint.fatal.is_some();
            confirmed.extend(&accepted);
            let port = ports[client];
            let causes = exhaustion_by_router.entry(port).or_default();
            for (&reason, &count) in &endpoint.rpc_resource_exhausted {
                *causes.entry(reason).or_default() += count;
            }
            by_lane.push(json!({
                "client": lane.index,
                "confirmed_ids": options.ids(&accepted),
                "rpc": endpoint.report(port),
            }));
        }
        let timing = timings.report();
        Ok(Report {
            confirmed,
            fatal: bad,
            elapsed,
            value: json!({
                "elapsed_ns": elapsed,
                "rpc_calls": timing["rpc_calls"],
                "rpc_ns": timing["rpc_ns"],
                "successful_rpc_calls": timing["successful_rpc_calls"],
                "successful_rpc_ns": timing["successful_rpc_ns"],
                "rpc_resource_exhausted_by_router": exhaustion_by_router,
                "clients": by_lane,
            }),
        })
    }
}

struct Report {
    confirmed: BTreeSet<usize>,
    fatal: bool,
    elapsed: u64,
    value: Value,
}

fn readback_plan(
    lanes: &[Vec<usize>],
    acknowledged: &BTreeSet<usize>,
    audit: Option<&Audit>,
) -> Vec<Vec<usize>> {
    lanes
        .iter()
        .map(|lane| {
            lane.iter()
                .copied()
                .filter(|index| {
                    acknowledged.contains(index)
                        || audit.is_some_and(|audit| audit.committed.contains(index))
                })
                .collect()
        })
        .collect()
}

fn trial_passed(count: usize, write: &Report, read: &Report, audit: Option<&Audit>) -> bool {
    !write.fatal
        && !read.fatal
        && write.confirmed.len() == count
        && read.confirmed == write.confirmed
        && audit.is_some_and(|audit| audit.committed == write.confirmed && audit.repairs == 0)
}

pub(super) async fn run(args: &[String], mode: Mode) -> Result<Value> {
    let write_batch = mode.write_batch();
    let started = Instant::now();
    let options = Options::parse(args)?;
    let before = empty(&options).await?;
    let blobs: Arc<[Blob]> = (0..options.count)
        .map(|index| Blob::new(options.first + index as u64))
        .collect();
    let expected: BTreeMap<_, _> = blobs
        .iter()
        .enumerate()
        .map(|(index, blob)| (blob.digest.hash.as_str(), index))
        .collect();
    if expected.len() != blobs.len() {
        return Err("fixture generated duplicate digests".into());
    }
    endpoints(&options.ports, Arc::clone(&blobs)).await?;

    let lanes = options.indices();
    let writers: Vec<_> = (0..options.clients)
        .map(|i| options.ports[i % options.ports.len()])
        .collect();
    let readers: Vec<_> = (0..options.clients)
        .map(|i| options.ports[(i + 1) % options.ports.len()])
        .collect();
    let write_channels = connect_clients(&writers).await?;
    let read_channels = connect_clients(&readers).await?;
    let (elapsed, written) = wave::run_lanes(
        &write_channels,
        &blobs,
        &lanes,
        wave::Operation::Write,
        write_batch,
        false,
    )
    .await?;
    let write = Phase {
        elapsed,
        lanes: written,
    }
    .collect(&options, &writers, &lanes, write_batch)?;

    // Audit every receipt, including commits that never returned to the client.
    // There are no retries or writers between the timed wave and this cut.
    let observed = audit(&options, &before, &expected, async |verb, args| {
        options.observe(verb, args).await
    })
    .await;
    let accepted = readback_plan(&lanes, &write.confirmed, observed.as_ref().ok());
    let (elapsed, readback) = wave::run_lanes(
        &read_channels,
        &blobs,
        &accepted,
        wave::Operation::Read,
        BATCH,
        false,
    )
    .await?;
    let read = Phase {
        elapsed,
        lanes: readback,
    }
    .collect(&options, &readers, &accepted, BATCH)?;
    let passed = trial_passed(options.count, &write, &read, observed.as_ref().ok());
    let total_ns = started.elapsed().as_nanos() as u64;
    let reconciliation = reconcile::run(
        &options,
        &blobs,
        &accepted,
        &read.confirmed,
        &read_channels,
        &readers,
        started,
    )
    .await;
    let mut report = json!({
        "workload": mode.workload(),
        "timing_evidence": {"schema": "forge-quorum-rpc-timing-v1"},
        "corpus": super::VERSION,
        "ports": options.ports, "acks": options.acks,
        "first": options.first, "count": options.count, "clients": options.clients,
        "batch_items": write_batch, "blob_bytes": BYTES,
        "wall_ns": total_ns,
        "write": write.value,
        "cross_read": read.value,
        "reconciliation": reconciliation,
        "catalog": observed.as_ref().ok().map(|audit| json!({
            "generation": before.generation, "placement_revision": before.epoch,
            "before_cut": before.revision, "after_cut": audit.cut.revision, "repairs": audit.repairs,
            "committed_items": audit.committed.len(),
            "clients": lanes.iter().enumerate().map(|(client, offered)| json!({
                "client": client, "port": writers[client],
                "first": options.first + offered[0] as u64,
                "offered_items": offered.len(),
                "committed_items": offered.iter().filter(|i| audit.committed.contains(*i)).count(),
                "verified_items": offered.iter().filter(|i| read.confirmed.contains(*i)).count(),
            })).collect::<Vec<_>>(),
            "acknowledged_commit_bytes_per_second": (write.elapsed != 0).then(|| {
                let confirmed = audit.committed.intersection(&write.confirmed).count();
                (confirmed * BYTES) as f64 * 1e9 / write.elapsed as f64
            }),
            "acked_without_receipt": options.ids(&write.confirmed.difference(&audit.committed).copied().collect()),
            "committed_without_ack": options.ids(&audit.committed.difference(&write.confirmed).copied().collect()),
            "committed_without_verified_bytes": options.ids(&audit.committed.difference(&read.confirmed).copied().collect()),
        })),
        "catalog_error": observed.err().map(|error| error.to_string().chars().take(2048).collect::<String>()),
        "acknowledged_items": write.confirmed.len(),
        "verified_items": read.confirmed.len(),
        "passed": passed,
    });
    if matches!(mode, Mode::Singletons) {
        report["write"]["rpc_plan"] = rpc_plan(&lanes, write_batch);
        report["cross_read"]["rpc_plan"] = rpc_plan(&accepted, BATCH);
    }
    Ok(report)
}

fn rpc_plan(lanes: &[Vec<usize>], batch_items: usize) -> Value {
    let per_client: Vec<_> = lanes
        .iter()
        .map(|lane| lane.len().div_ceil(batch_items))
        .collect();
    json!({
        "batch_items": batch_items,
        "expected_calls": per_client.iter().sum::<usize>(),
        "expected_calls_by_client": per_client,
    })
}

async fn connect_clients(ports: &[u16]) -> Result<Vec<Channel>> {
    let mut tasks = JoinSet::new();
    for (index, &port) in ports.iter().enumerate() {
        tasks.spawn(async move { (index, rpc::connect(port).await) });
    }
    let mut channels = Vec::with_capacity(ports.len());
    while let Some(result) = tasks.join_next().await {
        let (index, channel) = result?;
        channels.push((index, channel?));
    }
    channels.sort_unstable_by_key(|(index, _)| *index);
    Ok(channels.into_iter().map(|(_, channel)| channel).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scale_plans_hold_the_fixture_fixed_and_partition_each_item_once() {
        let args = |clients: &str, second: &str| {
            [
                "/forge", "/catalog", "2", "100000", "1027", clients, "19000", second,
            ]
            .map(str::to_owned)
        };
        for clients in ["1", "4", "16"] {
            let options = Options::parse(&args(clients, "19001")).unwrap();
            let lanes = options.indices();
            assert_eq!(lanes.len(), clients.parse::<usize>().unwrap());
            assert!(lanes.iter().all(|lane| !lane.is_empty()));
            assert!(lanes.into_iter().flatten().eq(0..1027));
        }
        assert!(Options::parse(&args("8", "19001")).is_err());
        assert!(Options::parse(&args("16", "19000")).is_err());
    }

    #[test]
    fn singleton_plan_uses_one_rpc_per_object_even_with_uneven_lanes() {
        let lanes: Vec<Vec<_>> = [0..16, 16..33, 33..50, 50..67]
            .into_iter()
            .map(Iterator::collect)
            .collect();
        assert_eq!(
            rpc_plan(&lanes, Mode::Singletons.write_batch()),
            json!({"batch_items": 1, "expected_calls": 67, "expected_calls_by_client": [16, 17, 17, 17]})
        );
        assert_eq!(
            rpc_plan(&lanes, Mode::Batches.write_batch()),
            json!({"batch_items": 16, "expected_calls": 7, "expected_calls_by_client": [1, 2, 2, 2]})
        );
    }

    #[test]
    fn inventory_cut_separates_configuration_from_mutation_revision() {
        let mut page = json!({
            "schema": "forge-quorum-inventory-v1",
            "kind": "receipts",
            "generation": 2,
            "placement_revision": 91,
            "revision": 103,
        });
        assert_eq!(
            cut(&page).unwrap(),
            Cut {
                generation: 2,
                epoch: 91,
                revision: 103
            }
        );
        page["revision"] = json!(90);
        assert!(cut(&page).is_err());
    }
}
