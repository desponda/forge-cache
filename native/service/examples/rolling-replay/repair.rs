use super::{
    Result,
    cluster::{self, Cluster},
    elapsed, percentiles, success_rate,
    wire::{Action, Blob, Client, EXHAUSTED, NOT_FOUND, OK, Outcome, RPC, api, transient},
};
use serde_json::{Map, Value, json};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashSet},
    time::{Duration, Instant},
};
use tokio::time::sleep;

#[path = "repair/corpus.rs"]
mod corpus;
use corpus::fixture;

const WARM_MS: u64 = 1250;
const POLL_MS: u64 = 200;
const RECOVERY_MS: u64 = 15_000;
const MIN_RECOVERY_LOAD_MS: u64 = 1000;
const PROBE_RPC_MS: u64 = 1500;
const WRITE_BYTES: usize = 8192;
const MAX_WRITES: usize = 480;
const MAX_READS: usize = 2500;
const RETURNING: usize = 0;
pub(super) const RUN_MS: u64 = 45_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Setup,
    Healthy,
    Stopping,
    Outage,
    Recovery,
    Drain,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Setup => "setup",
            Self::Healthy => "healthy",
            Self::Stopping => "stopping",
            Self::Outage => "outage",
            Self::Recovery => "recovery",
            Self::Drain => "drain",
        }
    }

    const TRAFFIC: [Self; 5] = [
        Self::Healthy,
        Self::Stopping,
        Self::Outage,
        Self::Recovery,
        Self::Drain,
    ];
}

#[derive(Clone, Copy)]
struct Sample {
    phase: Phase,
    completed: Phase,
    issued_ms: f64,
    duration_ms: f64,
    outcome: Outcome,
}

struct Lane {
    name: &'static str,
    delay_ms: u64,
    limit: usize,
    samples: Vec<Sample>,
}

impl Lane {
    fn new(name: &'static str, delay_ms: u64, limit: usize) -> Self {
        Self {
            name,
            delay_ms,
            limit,
            samples: Vec::new(),
        }
    }

    fn progress(&self, phase: Phase) -> bool {
        self.samples.iter().any(|sample| {
            sample.phase == phase && sample.completed == phase && sample.outcome.code == OK
        })
    }

    fn summary(&self, phase: Phase) -> Value {
        let mut all = Vec::new();
        let mut hits = Vec::new();
        let mut errors = BTreeMap::<String, usize>::new();
        for sample in self.samples.iter().filter(|sample| sample.phase == phase) {
            all.push(sample.duration_ms);
            if sample.outcome.code == OK {
                hits.push(sample.duration_ms);
            } else {
                *errors
                    .entry(format!("{}_{}", sample.outcome.source, sample.outcome.code))
                    .or_default() += 1;
            }
        }
        json!({
            "attempted": all.len(), "succeeded": hits.len(),
            "successRate": success_rate(hits.len(), all.len()), "errors": errors,
            "latencyMs": {"all": percentiles(all, true), "succeeded": percentiles(hits, true)},
        })
    }

    fn report(self) -> Value {
        let by_phase: Map<_, _> = Phase::TRAFFIC
            .into_iter()
            .map(|phase| (phase.name().to_owned(), self.summary(phase)))
            .collect();
        json!({
            "name": self.name, "delayMs": self.delay_ms, "byPhase": by_phase,
            "samples": self.samples.into_iter().map(|sample| json!({
                "phase": sample.phase.name(), "completedPhase": sample.completed.name(),
                "issuedMs": sample.issued_ms, "durationMs": sample.duration_ms,
                "code": sample.outcome.code, "source": sample.outcome.source,
            })).collect::<Vec<_>>(),
        })
    }
}

struct Ledger {
    entries: Vec<Blob>,
    ids: HashSet<String>,
    outage_writes: Vec<api::Digest>,
    cohort: Option<HashSet<String>>,
    last_absent: HashSet<String>,
}

impl Ledger {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            ids: HashSet::new(),
            outage_writes: Vec::new(),
            cohort: None,
            last_absent: HashSet::new(),
        }
    }

    fn acknowledge(&mut self, blob: Blob, in_outage: bool) -> Result<()> {
        check!(
            self.entries.len() < 2 + 2 * MAX_WRITES,
            "repair ledger exhausted its write budget"
        );
        check!(
            self.ids.insert(blob.id.hash.clone()),
            "workload repeated an immutable write"
        );
        if in_outage && self.cohort.is_none() {
            self.outage_writes.push(blob.id.clone());
        }
        self.entries.push(blob);
        Ok(())
    }

    fn freeze(&mut self) -> Result<Vec<api::Digest>> {
        let cohort = std::mem::take(&mut self.outage_writes);
        let hashes: HashSet<_> = cohort.iter().map(|key| key.hash.clone()).collect();
        self.last_absent = hashes.clone();
        self.cohort = Some(hashes);
        check!(!cohort.is_empty(), "no degraded acknowledgements to repair");
        Ok(cohort)
    }

    fn observe_missing(&mut self, missing: &HashSet<String>) -> Result<usize> {
        let cohort = self.cohort.as_ref().ok_or("outage cohort was not frozen")?;
        let absent: HashSet<_> = missing.intersection(cohort).cloned().collect();
        check!(
            absent.is_subset(&self.last_absent),
            "a previously present outage copy disappeared"
        );
        self.last_absent = absent;
        Ok(self.last_absent.len())
    }
}

pub(super) struct Run {
    outage_ms: u64,
    phase: Cell<Phase>,
    ledger: RefCell<Ledger>,
    times: RefCell<BTreeMap<&'static str, f64>>,
    probes: RefCell<Vec<Value>>,
    lanes: [RefCell<Lane>; 5],
    survivor_checks: RefCell<Option<Vec<Value>>>,
    verified_copies: Option<[usize; 3]>,
    verified_action: bool,
}

impl Run {
    pub(super) fn new(outage_ms: u64) -> Self {
        Self {
            outage_ms,
            phase: Cell::new(Phase::Setup),
            ledger: RefCell::new(Ledger::new()),
            times: RefCell::new(BTreeMap::new()),
            probes: RefCell::new(Vec::new()),
            lanes: [
                Lane::new("write-0", 50, MAX_WRITES),
                Lane::new("write-1", 50, MAX_WRITES),
                Lane::new("read-file", 12, MAX_READS),
                Lane::new("read-fresh", 12, MAX_READS),
                Lane::new("get-action", 25, MAX_READS),
            ]
            .map(RefCell::new),
            survivor_checks: RefCell::new(None),
            verified_copies: None,
            verified_action: false,
        }
    }

    async fn lane(
        &self,
        index: usize,
        started: Instant,
        mut work: impl AsyncFnMut(usize, Phase) -> Result<Outcome>,
    ) -> Result<()> {
        let (name, delay_ms, limit) = {
            let lane = self.lanes[index].borrow();
            (lane.name, lane.delay_ms, lane.limit)
        };
        for sequence in 0.. {
            let issued = self.phase.get();
            if issued == Phase::Drain {
                return Ok(());
            }
            check!(sequence < limit, "{name} exhausted its request budget");
            let issue = Instant::now();
            let outcome = work(sequence, issued).await?;
            self.lanes[index].borrow_mut().samples.push(Sample {
                phase: issued,
                completed: self.phase.get(),
                issued_ms: super::ms(issue.duration_since(started)),
                duration_ms: elapsed(issue),
                outcome,
            });
            check!(
                outcome.code != tonic::Code::DataLoss as i32,
                "{name} reported data loss"
            );
            check!(
                matches!(outcome.code, OK | NOT_FOUND | EXHAUSTED) || transient(outcome.code),
                "{name} reported unexpected status {}",
                outcome.code
            );
            if self.phase.get() != Phase::Drain {
                sleep(Duration::from_millis(delay_ms)).await;
            }
        }
        unreachable!("the lane always returns within its request budget");
    }

    async fn upload(
        &self,
        client: &Client,
        lane: usize,
        sequence: usize,
        issued: Phase,
        until: Instant,
    ) -> Result<Outcome> {
        let item = fixture(&format!("write/{lane}/{sequence}"));
        let reply = client.write(&item, until).await?;
        if reply.code == OK {
            self.ledger.borrow_mut().acknowledge(
                item,
                issued == Phase::Outage && self.phase.get() == Phase::Outage,
            )?;
        }
        Ok(reply)
    }

    fn progress(&self, phase: Phase) -> Result<()> {
        for lane in &self.lanes {
            let lane = lane.borrow();
            check!(
                lane.progress(phase),
                "{} made no successful progress during {}",
                lane.name,
                phase.name()
            );
        }
        Ok(())
    }

    fn at(&self, name: &'static str, started: Instant) {
        self.times.borrow_mut().insert(name, elapsed(started));
    }

    async fn probe(
        &self,
        client: &Client,
        started: Instant,
        deadline: Instant,
        until: Instant,
    ) -> Result<(Option<usize>, Instant)> {
        let issued = Instant::now();
        let left = deadline.saturating_duration_since(issued);
        check!(
            !left.is_zero(),
            "returning owner did not converge before its deadline"
        );
        let (entries, cohort_size) = {
            let ledger = self.ledger.borrow();
            (
                ledger
                    .entries
                    .iter()
                    .map(|item| item.id.clone())
                    .collect::<Vec<_>>(),
                ledger
                    .cohort
                    .as_ref()
                    .ok_or("outage cohort was not frozen")?
                    .len(),
            )
        };
        let acknowledged = entries.len();
        let (code, missing) = client
            .presence(
                entries,
                Duration::from_millis(PROBE_RPC_MS).min(left),
                until,
            )
            .await?;
        let observed = Instant::now();
        let observed_ms = super::ms(observed.duration_since(started));
        let outstanding = missing.as_ref().map(HashSet::len);
        let phase = self.phase.get();
        let outage_outstanding = if let Some(missing) = missing {
            let missing = self.ledger.borrow_mut().observe_missing(&missing)?;
            if phase == Phase::Recovery && missing == 0 {
                self.times
                    .borrow_mut()
                    .entry("firstOutageZero")
                    .or_insert(observed_ms);
            }
            Some(missing)
        } else {
            None
        };
        self.probes.borrow_mut().push(json!({
            "phase": phase.name(), "issuedMs": super::ms(issued.duration_since(started)),
            "observedMs": observed_ms, "code": code,
            "acknowledged": acknowledged, "outageCohort": cohort_size,
            "outstanding": outstanding, "outageOutstanding": outage_outstanding,
        }));
        check!(
            outstanding.is_some() || transient(code) || code == EXHAUSTED,
            "direct presence failed with status {code}"
        );
        Ok((outstanding, observed))
    }

    async fn converge(
        &self,
        client: &Client,
        started: Instant,
        deadline: Instant,
        minimum: Instant,
        until: Instant,
    ) -> Result<f64> {
        loop {
            let (outstanding, observed) = self.probe(client, started, deadline, until).await?;
            if outstanding == Some(0) && observed >= minimum && observed <= deadline {
                return Ok(super::ms(observed.duration_since(started)));
            }
            let delay = Duration::from_millis(POLL_MS)
                .min(deadline.saturating_duration_since(Instant::now()));
            check!(
                !delay.is_zero(),
                "returning owner did not converge before its deadline"
            );
            sleep(delay).await;
        }
    }

    async fn monitor(
        &self,
        cluster: &mut Cluster,
        owners: &mut [Client; 3],
        started: Instant,
    ) -> Result<Client> {
        let until = cluster.deadline();
        sleep(Duration::from_millis(WARM_MS)).await;
        self.progress(Phase::Healthy)?;
        self.phase.set(Phase::Stopping);
        let port = cluster.port(RETURNING)?;
        cluster.crash(RETURNING).await?;
        self.phase.set(Phase::Outage);
        let stopped = Instant::now();
        self.times
            .borrow_mut()
            .insert("stopped", super::ms(stopped.duration_since(started)));
        let outage_end = stopped + Duration::from_millis(self.outage_ms);
        loop {
            let cohort_size = self.ledger.borrow().outage_writes.len();
            self.probes.borrow_mut().push(json!({
                "phase": "outage", "observedMs": elapsed(started), "outageCohort": cohort_size,
                "outageOutstanding": cohort_size, "evidence": "fresh acknowledgements while the owner was stopped",
            }));
            let delay = Duration::from_millis(POLL_MS)
                .min(outage_end.saturating_duration_since(Instant::now()));
            if delay.is_zero() {
                break;
            }
            sleep(delay).await;
        }
        let cohort = self.ledger.borrow_mut().freeze()?;
        self.at("cohortFrozen", started);
        self.survivor_checks.replace(Some(Vec::new()));
        for survivor in &owners[1..] {
            let (code, missing) = survivor
                .independent()?
                .presence(cohort.clone(), Duration::from_millis(PROBE_RPC_MS), until)
                .await?;
            check!(
                code == OK,
                "survivor presence unavailable with status {code}"
            );
            let missing = missing
                .ok_or("successful presence omitted its result")?
                .len();
            self.survivor_checks
                .borrow_mut()
                .as_mut()
                .expect("survivor checks were initialized")
                .push(json!({"checked": cohort.len(), "missing": missing}));
            check!(
                missing == 0,
                "survivor was missing an acknowledged outage write"
            );
        }
        self.progress(Phase::Outage)?;

        self.phase.set(Phase::Recovery);
        let restart = Instant::now();
        self.times.borrow_mut().extend([
            ("restart", super::ms(restart.duration_since(started))),
            (
                "stoppedDuration",
                super::ms(restart.duration_since(stopped)),
            ),
        ]);
        owners[RETURNING] = cluster.start(RETURNING, port).await?;
        self.at("listening", started);
        let returning = owners[RETURNING].independent()?;
        let converged = self
            .converge(
                &returning,
                started,
                restart + Duration::from_millis(RECOVERY_MS),
                restart + Duration::from_millis(MIN_RECOVERY_LOAD_MS),
                until,
            )
            .await?;
        self.times
            .borrow_mut()
            .insert("convergedUnderLoad", converged);
        self.progress(Phase::Recovery)?;
        Ok(returning)
    }

    pub(super) async fn exercise(&mut self, cluster: &mut Cluster, started: Instant) -> Result<()> {
        let until = cluster.deadline();
        let (mut owners, router) = cluster.start_all().await?;
        let file = fixture("file");
        let log = fixture("stdout");
        let action = Action::new(b"forge-repair-load-v1 compile", &file, Some(&log), 0);
        let seed = [file.clone(), log];
        for blob in &seed {
            router
                .write(blob, until)
                .await?
                .expect("stable output write")?;
            self.ledger.get_mut().acknowledge(blob.clone(), false)?;
        }
        router
            .action(&action, true, until)
            .await?
            .expect("stable action update")?;
        for owner in &owners {
            check!(
                owner
                    .read(&seed, RPC, until)
                    .await?
                    .iter()
                    .all(|reply| reply.code == OK),
                "stable seed missing on owner"
            );
        }
        let [writer_zero, writer_one, hot, fresh] = [
            router.independent()?,
            router.independent()?,
            router.independent()?,
            router.independent()?,
        ];
        self.phase.set(Phase::Healthy);
        self.at("loadStart", started);
        let returning = {
            let run: &Run = self;
            let lanes = async {
                tokio::try_join!(
                    run.lane(0, started, async |sequence, issued| run
                        .upload(&writer_zero, 0, sequence, issued, until)
                        .await),
                    run.lane(1, started, async |sequence, issued| run
                        .upload(&writer_one, 1, sequence, issued, until)
                        .await),
                    run.lane(2, started, async |_, _| Ok(hot
                        .read(std::slice::from_ref(&file), RPC, until)
                        .await?[0])),
                    run.lane(3, started, async |_, _| {
                        // The last successful write wins. Before any write
                        // acknowledges, the stable file is the read target.
                        let latest = {
                            let ledger = run.ledger.borrow();
                            if ledger.entries.len() > seed.len() {
                                ledger
                                    .entries
                                    .last()
                                    .expect("nonempty write ledger")
                                    .clone()
                            } else {
                                file.clone()
                            }
                        };
                        Ok(fresh.read(&[latest], RPC, until).await?[0])
                    }),
                    run.lane(4, started, async |_, _| router
                        .action(&action, false, until)
                        .await),
                )?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            };
            tokio::pin!(lanes);
            let returning = tokio::select! {
                result = &mut lanes => {
                    result?;
                    return Err("foreground lanes stopped before convergence".into());
                }
                result = run.monitor(cluster, &mut owners, started) => result?,
            };
            run.phase.set(Phase::Drain);
            // In-flight replies remain part of the final acknowledged ledger.
            lanes.await?;
            returning
        };
        let drained = self
            .converge(
                &returning,
                started,
                Instant::now() + Duration::from_secs(5),
                started,
                until,
            )
            .await?;
        self.times.get_mut().insert("finalPresence", drained);
        let verified = self.verified_copies.insert([0; 3]);
        for (index, owner) in owners.iter().enumerate() {
            cluster::verify_copies(
                owner,
                &self.ledger.get_mut().entries,
                until,
                &mut verified[index],
            )
            .await?;
        }
        router
            .action(&action, false, until)
            .await?
            .expect("final action lookup")?;
        self.verified_action = true;
        self.at("verified", started);
        Ok(())
    }

    pub(super) fn report(self, row: &mut Value, elapsed: f64) {
        let ledger = self.ledger.into_inner();
        row["config"] = json!({
            "owner": RETURNING, "outageMs": self.outage_ms, "warmMs": WARM_MS, "pollMs": POLL_MS,
            "probeRpcMs": PROBE_RPC_MS, "recoveryMs": RECOVERY_MS, "minRecoveryLoadMs": MIN_RECOVERY_LOAD_MS,
            "runMs": RUN_MS, "writeBytes": WRITE_BYTES, "maxWritesPerLane": MAX_WRITES, "maxReadsPerLane": MAX_READS,
        });
        row["timesMs"] = json!(self.times.into_inner());
        row["missingCopies"] = json!(self.probes.into_inner());
        row["lanes"] = if self.phase.get() == Phase::Setup {
            json!([])
        } else {
            json!(
                self.lanes
                    .into_iter()
                    .map(|lane| lane.into_inner().report())
                    .collect::<Vec<_>>()
            )
        };
        if let Some(checks) = self.survivor_checks.into_inner() {
            row["survivorPresenceChecks"] = json!(checks);
        }
        if let Some(copies) = self.verified_copies {
            row["verifiedCopies"] = json!(copies);
        }
        if self.verified_action {
            row["verifiedAction"] = json!(true);
        }
        row["acknowledged"] = json!(ledger.entries.len());
        row["outageCohort"] = json!(ledger.cohort.as_ref().map(HashSet::len));
        row["totalMs"] = json!(elapsed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outage_cohort_does_not_grow_and_copies_cannot_disappear_again() {
        let mut ledger = Ledger::new();
        let first = fixture("write/0/0");
        let second = fixture("write/1/0");
        ledger.acknowledge(first.clone(), true).unwrap();
        assert!(ledger.acknowledge(first.clone(), true).is_err());
        assert_eq!(ledger.freeze().unwrap(), [first.id.clone()]);
        ledger.acknowledge(second.clone(), true).unwrap();
        assert_eq!(
            ledger
                .observe_missing(&HashSet::from([first.id.hash.clone(), second.id.hash]))
                .unwrap(),
            1
        );
        assert_eq!(ledger.observe_missing(&HashSet::new()).unwrap(), 0);
        assert!(
            ledger
                .observe_missing(&HashSet::from([first.id.hash]))
                .is_err()
        );
    }

    #[test]
    fn progress_requires_success_wholly_inside_the_phase() {
        let mut lane = Lane::new("read-file", 12, MAX_READS);
        let sample = Sample {
            phase: Phase::Outage,
            completed: Phase::Recovery,
            issued_ms: 1.0,
            duration_ms: 2.0,
            outcome: Outcome {
                code: OK,
                source: "item",
            },
        };
        lane.samples.push(sample);
        assert!(!lane.progress(Phase::Outage));
        assert!(!lane.progress(Phase::Recovery));
        lane.samples.push(Sample {
            phase: Phase::Recovery,
            ..sample
        });
        assert!(lane.progress(Phase::Recovery));
        assert_eq!(lane.summary(Phase::Outage)["attempted"], 1);
    }
}
