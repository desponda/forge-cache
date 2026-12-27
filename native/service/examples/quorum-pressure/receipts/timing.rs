//! Reconstruct timed RPC outcomes from the lane plan and the original verdicts.
use super::{ROUTERS, Run, require};
use crate::evidence::Result;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const STATUS: [&str; 17] = [
    "OK",
    "CANCELLED",
    "UNKNOWN",
    "INVALID_ARGUMENT",
    "DEADLINE_EXCEEDED",
    "NOT_FOUND",
    "ALREADY_EXISTS",
    "PERMISSION_DENIED",
    "RESOURCE_EXHAUSTED",
    "FAILED_PRECONDITION",
    "ABORTED",
    "OUT_OF_RANGE",
    "UNIMPLEMENTED",
    "INTERNAL",
    "UNAVAILABLE",
    "DATA_LOSS",
    "UNAUTHENTICATED",
];

fn status(value: &Value) -> Result<&'static str> {
    let code = value
        .as_u64()
        .filter(|&n| n < STATUS.len() as u64)
        .ok_or("invalid timed gRPC status")?;
    Ok(STATUS[code as usize])
}

const MAX_LABELS: usize = 64;

fn labels(value: &Value) -> Result<Vec<&str>> {
    let rows = value
        .as_array()
        .filter(|rows| rows.len() <= MAX_LABELS)
        .ok_or("missing or oversized RPC label dictionary")?;
    let mut seen = BTreeSet::new();
    rows.iter()
        .map(|row| {
            row.as_str()
                .filter(|s| !s.is_empty() && s.len() <= 128 && seen.insert(*s))
                .ok_or_else(|| "invalid or duplicate RPC evidence label".into())
        })
        .collect()
}

fn optional_label<'a>(value: &Value, labels: &[&'a str]) -> Result<Option<&'a str>> {
    if value.is_null() {
        return Ok(None);
    }
    let id = value
        .as_u64()
        .filter(|&id| id < labels.len() as u64)
        .ok_or("unknown RPC evidence label index")?;
    Ok(Some(labels[id as usize]))
}

#[derive(Default)]
struct Samples {
    all: Vec<u64>,
    successful: Vec<u64>,
}

impl Samples {
    fn sort(&mut self) {
        self.all.sort_unstable();
        self.successful.sort_unstable();
    }

    fn matches(&self, summary: &Value) -> bool {
        summary["rpc_calls"] == self.all.len()
            && summary["successful_rpc_calls"] == self.successful.len()
            && summary
                .get("rpc_ns")
                .is_some_and(|value| ranks(value, &self.all))
            && summary
                .get("successful_rpc_ns")
                .is_some_and(|value| ranks(value, &self.successful))
    }
}

fn ranks(value: &Value, sorted: &[u64]) -> bool {
    if sorted.is_empty() {
        return value.is_null();
    }
    value.as_object().is_some_and(|object| object.len() == 3)
        && [("p50", 50), ("p95", 95), ("p99", 99)]
            .into_iter()
            .all(|(key, rank)| {
                value[key].as_u64() == Some(sorted[(sorted.len() * rank).div_ceil(100) - 1])
            })
}

#[derive(Default)]
struct Lane<'a> {
    samples: Samples,
    transport: BTreeMap<&'static str, usize>,
    exhaustion: BTreeMap<&'a str, usize>,
    items: BTreeMap<&'static str, usize>,
    confirmed: Vec<u64>,
    unknown: usize,
    partial: usize,
    fatal: Option<&'a str>,
}

impl<'a> Lane<'a> {
    fn record(&mut self, value: &'a Value, ids: &[u64], labels: &[&'a str]) -> Result<()> {
        let [ns, transport, items, fatal, exhaustion] = value
            .as_array()
            .map(Vec::as_slice)
            .ok_or("invalid ordered RPC row")?
        else {
            return Err("invalid ordered RPC row".into());
        };
        let ns = ns.as_u64().ok_or("invalid ordered RPC duration")?;
        let transport = status(transport)?;
        let fatal = optional_label(fatal, labels)?;
        let exhaustion = optional_label(exhaustion, labels)?;
        require(
            exhaustion.is_some() == (transport == "RESOURCE_EXHAUSTED"),
            "RPC exhaustion label contradicts transport status",
        )?;
        self.samples.all.push(ns);
        *self.transport.entry(transport).or_default() += 1;
        if let Some(reason) = exhaustion {
            *self.exhaustion.entry(reason).or_default() += 1;
        }
        self.fatal = self.fatal.or(fatal);
        if items.is_null() {
            require(
                transport != "OK" || fatal.is_some(),
                "missing verdict for clean OK RPC",
            )?;
            self.unknown += ids.len();
            return Ok(());
        }
        let items = items
            .as_array()
            .filter(|items| transport == "OK" && items.len() == ids.len())
            .ok_or("item verdicts contradict the ordered RPC plan")?;
        let before = self.confirmed.len();
        for (&id, item) in ids.iter().zip(items) {
            let item = status(item)?;
            *self.items.entry(item).or_default() += 1;
            if item == "OK" {
                self.confirmed.push(id);
            }
        }
        let confirmed = self.confirmed.len() - before;
        if fatal.is_none() && confirmed == ids.len() {
            self.samples.successful.push(ns);
        }
        self.partial += usize::from(confirmed != 0 && confirmed < ids.len());
        Ok(())
    }
}

pub(super) struct Phase {
    pub(super) elapsed: u64,
    pub(super) confirmed: BTreeSet<u64>,
    pub(super) clean: bool,
}

pub(super) fn phase(
    run: &Run,
    value: &Value,
    write: bool,
    batch: usize,
    plan: &[u64],
) -> Result<Phase> {
    let lanes = value["clients"]
        .as_array()
        .filter(|lanes| lanes.len() == run.clients)
        .ok_or("missing load clients")?;
    let elapsed = value["elapsed_ns"]
        .as_u64()
        .filter(|&n| n > 0)
        .ok_or("invalid load phase duration")?;
    let mut samples = Samples {
        all: Vec::with_capacity(plan.len()),
        successful: Vec::with_capacity(plan.len()),
    };
    let mut exhaustion = BTreeMap::from(ROUTERS.map(|port| (port, BTreeMap::new())));
    let mut confirmed = BTreeSet::new();
    let mut per_client = Vec::with_capacity(run.clients);
    let mut start = 0;
    for (i, client) in lanes.iter().enumerate() {
        let port = ROUTERS[(i + usize::from(!write)) % ROUTERS.len()];
        let rpc = &client["rpc"];
        let end =
            plan.partition_point(|&id| id - run.first < (run.count * (i + 1) / run.clients) as u64);
        let ids = &plan[start..end];
        start = end;
        let calls = ids.len().div_ceil(batch);
        per_client.push(calls);
        require(
            client["client"] == i && rpc["port"] == port,
            "wrong client allocation",
        )?;
        let evidence = &rpc["timing_evidence"];
        let ordered = evidence["ordered_calls"]
            .as_array()
            .filter(|rows| rows.len() == calls)
            .ok_or("ordered RPC rows differ from the planned calls")?;
        let labels = labels(&evidence["call_labels"])?;
        let mut lane = Lane::default();
        for (row, batch_ids) in ordered.iter().zip(ids.chunks(batch)) {
            lane.record(row, batch_ids, &labels)?;
        }
        lane.samples.sort();
        require(
            lane.samples.matches(rpc)
                && rpc["samples_ns_sorted"] == json!(lane.samples.all)
                && lane
                    .samples
                    .all
                    .iter()
                    .try_fold(0u64, |sum, &n| sum.checked_add(n))
                    .is_some_and(|sum| sum <= elapsed)
                && client["confirmed_ids"] == json!(lane.confirmed)
                && rpc["offered_items"] == ids.len()
                && rpc["confirmed_items"] == lane.confirmed.len()
                && rpc["items_without_verdict"] == lane.unknown
                && rpc["partial_rpcs"] == lane.partial
                && rpc["rpc_statuses"] == json!(lane.transport)
                && rpc["item_statuses"] == json!(lane.items)
                && rpc["rpc_resource_exhausted"] == json!(lane.exhaustion)
                && rpc.get("fatal") == Some(&json!(lane.fatal)),
            "per-client timing or RPC evidence differs from the ordered outcomes",
        )?;
        let causes = exhaustion.get_mut(&port).unwrap();
        for (reason, count) in lane.exhaustion {
            *causes.entry(reason).or_insert(0usize) += count;
        }
        confirmed.extend(lane.confirmed);
        samples.all.extend(lane.samples.all);
        samples.successful.extend(lane.samples.successful);
    }
    samples.sort();
    require(
        samples.matches(value) && value["rpc_resource_exhausted_by_router"] == json!(exhaustion),
        "aggregate timing or RPC evidence differs from the ordered outcomes",
    )?;
    if run.mode == "singletons" || value.get("rpc_plan").is_some() {
        require(
            value["rpc_plan"]
                == json!({
                    "batch_items": batch, "expected_calls": samples.all.len(),
                    "expected_calls_by_client": per_client,
                }),
            "singleton RPC plan differs from timed calls",
        )?;
    }
    Ok(Phase {
        elapsed,
        confirmed,
        clean: samples.successful.len() == samples.all.len(),
    })
}
