use super::{BATCH, BYTES, Blob, Result, rpc};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};
use tokio::{sync::Barrier, task::JoinSet};
use tonic::{Code, transport::Channel};

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Write,
    Read,
}

pub(super) struct Slot {
    pub ns: u64,
    pub indices: Vec<usize>,
    pub outcome: rpc::Observation,
}

pub(super) struct Lane {
    pub index: usize,
    pub endpoint: usize,
    pub slots: Vec<Slot>,
}

#[derive(Default)]
pub(super) struct Timings {
    all: Vec<u64>,
    successful: Vec<u64>,
}

impl Timings {
    pub(super) fn with_capacity(calls: usize) -> Self {
        Self {
            all: Vec::with_capacity(calls),
            successful: Vec::with_capacity(calls),
        }
    }

    pub(super) fn extend(&mut self, endpoint: &Endpoint) {
        self.all.extend_from_slice(&endpoint.timings.all);
        self.successful
            .extend_from_slice(&endpoint.timings.successful);
    }

    pub(super) fn report(mut self) -> Value {
        self.all.sort_unstable();
        self.successful.sort_unstable();
        json!({
            "rpc_calls": self.all.len(),
            "rpc_ns": percentiles(&self.all),
            "successful_rpc_calls": self.successful.len(),
            "successful_rpc_ns": percentiles(&self.successful),
        })
    }
}

#[derive(Default)]
pub(super) struct Endpoint {
    timings: Timings,
    calls: Vec<(u64, rpc::Observation)>,
    rpc_statuses: BTreeMap<&'static str, usize>,
    pub(super) rpc_resource_exhausted: BTreeMap<&'static str, usize>,
    item_statuses: BTreeMap<&'static str, usize>,
    offered: usize,
    confirmed: usize,
    unknown: usize,
    partial_rpcs: usize,
    pub fatal: Option<&'static str>,
}

impl Endpoint {
    pub(super) fn with_capacity(calls: usize) -> Self {
        Self {
            timings: Timings::with_capacity(calls),
            calls: Vec::with_capacity(calls),
            ..Self::default()
        }
    }

    pub(super) fn record(&mut self, slot: Slot, confirmed: &mut BTreeSet<usize>) {
        self.timings.all.push(slot.ns);
        self.offered += slot.indices.len();
        *self
            .rpc_statuses
            .entry(code_name(slot.outcome.transport))
            .or_default() += 1;
        if let Some(reason) = slot.outcome.rpc_exhaustion {
            *self.rpc_resource_exhausted.entry(reason).or_default() += 1;
        }
        if let Some(fatal) = slot.outcome.fatal {
            self.fatal.get_or_insert(fatal);
        }
        let Some(items) = &slot.outcome.items else {
            self.unknown += slot.indices.len();
            self.calls.push((slot.ns, slot.outcome));
            return;
        };
        // A successful RPC requires a complete, clean verdict for all its items.
        let complete = !items.is_empty()
            && items.len() == slot.indices.len()
            && slot.outcome.transport == Code::Ok
            && slot.outcome.fatal.is_none();
        let mut just_confirmed = 0;
        for (index, status) in slot.indices.into_iter().zip(items) {
            *self.item_statuses.entry(code_name(*status)).or_default() += 1;
            if *status == Code::Ok {
                let new = confirmed.insert(index);
                debug_assert!(new, "fixture assigned one item to multiple calls");
                just_confirmed += 1;
            }
        }
        if complete && just_confirmed == items.len() {
            self.timings.successful.push(slot.ns);
        }
        self.confirmed += just_confirmed;
        self.partial_rpcs += usize::from(just_confirmed > 0 && just_confirmed < items.len());
        self.calls.push((slot.ns, slot.outcome));
    }

    pub(super) fn report(mut self, port: u16) -> Value {
        self.timings.all.sort_unstable();
        self.timings.successful.sort_unstable();
        // Order is the lane's request plan. Item statuses use request order,
        // including replies that arrived in a different digest order.
        // Intern the fixed diagnostic labels per lane to bound the receipt
        // even when every singleton is refused and needs reconciliation.
        let mut labels = Vec::new();
        let mut label_ids = BTreeMap::new();
        let mut label_id = |label: &'static str| {
            *label_ids.entry(label).or_insert_with(|| {
                let id = labels.len();
                labels.push(label);
                id
            })
        };
        let calls: Vec<_> = self
            .calls
            .into_iter()
            .map(|(ns, outcome)| {
                let items = outcome
                    .items
                    .map(|items| items.into_iter().map(|code| code as u8).collect::<Vec<_>>());
                (
                    ns,
                    outcome.transport as u8,
                    items,
                    outcome.fatal.map(&mut label_id),
                    outcome.rpc_exhaustion.map(&mut label_id),
                )
            })
            .collect();
        json!({
            "port": port,
            "rpc_calls": self.timings.all.len(),
            "rpc_statuses": self.rpc_statuses,
            "rpc_resource_exhausted": self.rpc_resource_exhausted,
            "item_statuses": self.item_statuses,
            "offered_items": self.offered,
            "confirmed_items": self.confirmed,
            "items_without_verdict": self.unknown,
            "partial_rpcs": self.partial_rpcs,
            "fatal": self.fatal,
            "rpc_ns": percentiles(&self.timings.all),
            "samples_ns_sorted": self.timings.all,
            "timing_evidence": {"ordered_calls": calls, "call_labels": labels},
            "successful_rpc_calls": self.timings.successful.len(),
            "successful_rpc_ns": percentiles(&self.timings.successful),
        })
    }
}

fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

pub(super) fn percentiles(sorted: &[u64]) -> Value {
    if sorted.is_empty() {
        return Value::Null;
    }
    let nearest = |p: usize| sorted[(sorted.len() * p).div_ceil(100) - 1];
    json!({"p50": nearest(50), "p95": nearest(95), "p99": nearest(99)})
}

pub(super) struct Phase {
    pub confirmed: BTreeSet<usize>,
    timed_ns: u64,
    routers: [Endpoint; 2],
}

impl Phase {
    pub fn fatal(&self) -> bool {
        self.routers.iter().any(|router| router.fatal.is_some())
    }

    pub fn both_progressed(&self) -> bool {
        self.routers.iter().all(|router| router.confirmed != 0)
    }

    pub fn report(self, ports: [u16; 2], operation: Operation) -> Value {
        let calls = self.routers.iter().map(|r| r.timings.all.len()).sum();
        let mut timings = Timings::with_capacity(calls);
        for router in &self.routers {
            timings.extend(router);
        }
        let timing = timings.report();
        let bytes = self.confirmed.len() * BYTES;
        let offered: usize = self.routers.iter().map(|router| router.offered).sum();
        let mut routes = self.routers.into_iter();
        json!({
            "elapsed_ns": self.timed_ns,
            "rpc_ns": timing["rpc_ns"],
            "rpc_calls": timing["rpc_calls"],
            "successful_rpc_ns": timing["successful_rpc_ns"],
            "successful_rpc_calls": timing["successful_rpc_calls"],
            "offered_items": offered,
            "confirmed_items": self.confirmed.len(),
            "all_confirmed": self.confirmed.len() == offered,
            "acknowledged_bytes": match operation { Operation::Write => Some(bytes), Operation::Read => None },
            "verified_bytes": match operation { Operation::Write => None, Operation::Read => Some(bytes) },
            "confirmed_bytes_per_second": (self.timed_ns != 0)
                .then_some(bytes as f64 * 1e9 / self.timed_ns as f64),
            "routers": ports.map(|port| routes.next().unwrap().report(port)),
        })
    }
}

pub(super) async fn run(
    channels: &[Channel; 2],
    blobs: &Arc<[Blob]>,
    lanes: &[Vec<usize>],
    operation: Operation,
    flip: bool,
) -> Result<Phase> {
    let (timed_ns, completed) = run_lanes(channels, blobs, lanes, operation, BATCH, flip).await?;
    let mut calls = [0; 2];
    for lane in &completed {
        calls[lane.endpoint] += lane.slots.len();
    }
    let mut routers = calls.map(Endpoint::with_capacity);
    let mut confirmed = BTreeSet::new();
    for lane in completed {
        for slot in lane.slots {
            routers[lane.endpoint].record(slot, &mut confirmed);
        }
    }
    Ok(Phase {
        confirmed,
        timed_ns,
        routers,
    })
}

pub(super) async fn run_lanes(
    channels: &[Channel],
    blobs: &Arc<[Blob]>,
    lanes: &[Vec<usize>],
    operation: Operation,
    batch_items: usize,
    flip: bool,
) -> Result<(u64, Vec<Lane>)> {
    let barrier = Arc::new(Barrier::new(lanes.len() + 1));
    let mut tasks = JoinSet::new();
    for (lane, indices) in lanes.iter().enumerate() {
        let indices = indices.clone();
        let endpoint = (lane + usize::from(flip)) % channels.len();
        let channel = channels[endpoint].clone();
        let blobs = Arc::clone(blobs);
        let barrier = Arc::clone(&barrier);
        tasks.spawn(async move {
            let mut slots = Vec::with_capacity(indices.len().div_ceil(batch_items));
            barrier.wait().await;
            for batch in indices.chunks(batch_items) {
                let items: Vec<_> = batch.iter().map(|&index| &blobs[index]).collect();
                let now = Instant::now();
                let outcome = match operation {
                    Operation::Write => rpc::write(channel.clone(), &items).await,
                    Operation::Read => rpc::read(channel.clone(), &items).await,
                };
                slots.push(Slot {
                    ns: now.elapsed().as_nanos() as u64,
                    indices: batch.to_vec(),
                    outcome,
                });
            }
            Lane {
                index: lane,
                endpoint,
                slots,
            }
        });
    }
    let started = Instant::now();
    barrier.wait().await;
    let mut completed = Vec::with_capacity(lanes.len());
    while let Some(joined) = tasks.join_next().await {
        completed.push(joined?);
    }
    let timed_ns = started.elapsed().as_nanos() as u64;
    completed.sort_unstable_by_key(|lane| lane.index);
    Ok((timed_ns, completed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_keep_refused_rpc_items_distinct_from_partial_acknowledgements() {
        let mut endpoint = Endpoint::default();
        let mut confirmed = BTreeSet::new();
        endpoint.record(
            Slot {
                ns: 10,
                indices: vec![0, 1],
                outcome: rpc::Observation {
                    transport: Code::Ok,
                    rpc_exhaustion: None,
                    items: Some(vec![Code::Ok, Code::Aborted]),
                    fatal: None,
                },
            },
            &mut confirmed,
        );
        endpoint.record(
            Slot {
                ns: 30,
                indices: vec![2, 3],
                outcome: rpc::Observation {
                    transport: Code::Unavailable,
                    rpc_exhaustion: None,
                    items: None,
                    fatal: None,
                },
            },
            &mut confirmed,
        );
        assert_eq!(confirmed, BTreeSet::from([0]));
        let report = endpoint.report(80);
        assert_eq!(report["confirmed_items"], 1);
        assert_eq!(report["partial_rpcs"], 1);
        assert_eq!(report["items_without_verdict"], 2);
        assert_eq!(report["rpc_statuses"]["UNAVAILABLE"], 1);
        assert_eq!(report["item_statuses"]["ABORTED"], 1);
        assert_eq!(report["rpc_ns"], json!({"p50":10,"p95":30,"p99":30}));
        assert_eq!(report["successful_rpc_calls"], 0);
        assert!(report["successful_rpc_ns"].is_null());
    }

    #[test]
    fn transport_ok_without_an_item_verdict_does_not_count_as_success() {
        let mut endpoint = Endpoint::with_capacity(1);
        endpoint.record(
            Slot {
                ns: 100,
                indices: vec![0],
                outcome: rpc::Observation {
                    transport: Code::Ok,
                    rpc_exhaustion: None,
                    items: None,
                    fatal: Some("wrong reply shape"),
                },
            },
            &mut BTreeSet::new(),
        );
        let report = endpoint.report(80);
        assert_eq!(report["rpc_statuses"]["OK"], 1);
        assert_eq!(report["items_without_verdict"], 1);
        assert_eq!(
            report["timing_evidence"]["ordered_calls"],
            json!([[100, 0, null, 0, null]])
        );
        assert_eq!(
            report["timing_evidence"]["call_labels"],
            json!(["wrong reply shape"])
        );
        assert_eq!(report["successful_rpc_calls"], 0);
        assert!(report["successful_rpc_ns"].is_null());
    }
}
