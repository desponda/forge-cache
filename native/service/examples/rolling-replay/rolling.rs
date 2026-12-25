use super::{
    Result,
    cluster::{self, Cluster},
    elapsed, percentiles, success_rate,
    wire::{AUDIT_BATCH, Action, Blob, Client, NOT_FOUND, OK, Outcome, transient},
};
use serde_json::{Value, json};
use std::{
    future::Future,
    time::{Duration, Instant},
};
use tokio::time::sleep;

const WAVES: usize = 40;
const PAYLOAD_BYTES: usize = 4096;
const POLL_MS: u64 = 150;
const RECOVERY_MS: u64 = 20_000;
const OWNERS: [usize; 3] = [0, 1, 2];
const KINDS: [&str; 3] = ["hotRead", "freshWrite", "actionGet"];
pub(super) const RUN_MS: u64 = 120_000;

fn fixture(sequence: u32) -> Blob {
    let mut bytes = vec![0; PAYLOAD_BYTES];
    for (word, destination) in bytes.as_chunks_mut::<4>().0.iter_mut().enumerate() {
        let value = (sequence + 4 * word as u32).wrapping_mul(0x9e37_79b1);
        destination.copy_from_slice(&value.to_le_bytes());
    }
    Blob::new(bytes)
}

struct Sample {
    outcome: Outcome,
    ms: f64,
}

fn stats(samples: &[Sample]) -> Value {
    let all = samples.iter().map(|sample| sample.ms).collect();
    let hits: Vec<_> = samples
        .iter()
        .filter(|sample| sample.outcome.code == OK)
        .map(|sample| sample.ms)
        .collect();
    json!({
        "attempted": samples.len(), "succeeded": hits.len(),
        "successRate": success_rate(hits.len(), samples.len()),
        "latencyMs": {"all": percentiles(all, false), "successful": percentiles(hits, false)},
        "samples": samples.iter().map(|sample| json!({
            "code": sample.outcome.code, "source": sample.outcome.source, "ms": sample.ms,
        })).collect::<Vec<_>>(),
    })
}

struct Phase {
    name: &'static str,
    owner: Option<usize>,
    started: Instant,
    duration: Option<f64>,
    samples: [Vec<Sample>; 3],
}

impl Phase {
    fn new(name: &'static str, owner: Option<usize>) -> Self {
        Self {
            name,
            owner,
            started: Instant::now(),
            duration: None,
            samples: std::array::from_fn(|_| Vec::with_capacity(WAVES)),
        }
    }

    fn successes(&self, kind: usize) -> usize {
        self.samples[kind]
            .iter()
            .filter(|sample| sample.outcome.code == OK)
            .count()
    }

    fn report(self) -> Value {
        let mut row = json!({
            "name": self.name, "owner": self.owner,
            "durationMs": self.duration.unwrap_or_else(|| elapsed(self.started)),
        });
        for (name, samples) in KINDS.into_iter().zip(self.samples) {
            row[name] = stats(&samples);
        }
        row
    }

    async fn run(
        &mut self,
        router: &Client,
        hot: &Blob,
        action: &Action,
        ledger: &mut Vec<Blob>,
        sequence: &mut u32,
        until: Instant,
    ) -> Result<()> {
        let result = async {
            let [reads, writes, gets] = &mut self.samples;
            for _ in 0..WAVES {
                *sequence += 1;
                let item = fixture(*sequence);
                // Every wave awaits all three replies, including on a failure.
                let (read, write, get) = tokio::join!(
                    sample(reads, KINDS[0], true, async {
                        Ok(router
                            .read(std::slice::from_ref(hot), super::wire::RPC, until)
                            .await?[0])
                    }),
                    sample(writes, KINDS[1], false, async {
                        let reply = router.write(&item, until).await?;
                        if reply.code == OK {
                            ledger.push(item);
                        }
                        Ok(reply)
                    }),
                    sample(gets, KINDS[2], true, router.action(action, false, until)),
                );
                read?;
                write?;
                get?;
            }
            Ok(())
        }
        .await;
        self.duration = Some(elapsed(self.started));
        result
    }
}

async fn sample(
    samples: &mut Vec<Sample>,
    kind: &str,
    allow_missing: bool,
    work: impl Future<Output = Result<Outcome>>,
) -> Result<()> {
    let started = Instant::now();
    let outcome = work.await?;
    if outcome.source == "rpc" {
        check!(
            outcome.code == OK || outcome.code == NOT_FOUND || transient(outcome.code),
            "{kind} returned unexpected RPC status {}",
            outcome.code
        );
    }
    samples.push(Sample {
        outcome,
        ms: elapsed(started),
    });
    check!(
        outcome.code == OK
            || transient(outcome.code)
            || (allow_missing && outcome.code == NOT_FOUND),
        "{kind} returned unexpected status {}",
        outcome.code
    );
    Ok(())
}

async fn observe(
    owner: &Client,
    entries: &[Blob],
    started: Instant,
    deadline: Instant,
    until: Instant,
) -> Result<Value> {
    let mut pending: Vec<_> = entries.to_vec();
    let mut passes = 0;
    while !pending.is_empty() && Instant::now() < deadline {
        let mut missing = Vec::new();
        for batch in pending.chunks(AUDIT_BATCH) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                missing.extend_from_slice(batch);
                continue;
            }
            let replies = owner.read(batch, left, until).await?;
            for (item, reply) in batch.iter().zip(replies) {
                if reply.code != OK {
                    check!(
                        reply.code == NOT_FOUND || transient(reply.code),
                        "unexpected replica audit status {}",
                        reply.code
                    );
                    missing.push(item.clone());
                }
            }
        }
        passes += 1;
        pending = missing;
        if !pending.is_empty() {
            sleep(
                Duration::from_millis(POLL_MS)
                    .min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
    }
    Ok(json!({
        "expected": entries.len(), "unverified": pending.len(), "passes": passes,
        "observedMs": pending.is_empty().then(|| elapsed(started)),
    }))
}

pub(super) struct Run {
    acks: u8,
    ledger: Vec<Blob>,
    sequence: u32,
    phases: Vec<Phase>,
    restarts: Vec<Value>,
    verified: bool,
}

impl Run {
    pub(super) fn new(acks: u8) -> Self {
        Self {
            acks,
            ledger: Vec::with_capacity(1 + 7 * WAVES),
            sequence: 0,
            phases: Vec::with_capacity(7),
            restarts: Vec::with_capacity(3),
            verified: false,
        }
    }

    pub(super) async fn exercise(&mut self, cluster: &mut Cluster) -> Result<()> {
        let until = cluster.deadline();
        let (mut owners, router) = cluster.start_all().await?;
        let hot = fixture(0);
        let action = Action::new(b"rolling-load-v1 compile", &hot, None, 7);
        router.write(&hot, until).await?.expect("hot seed")?;
        self.ledger.push(hot.clone());
        let seed = Instant::now();
        let seed_deadline = seed + Duration::from_millis(RECOVERY_MS);
        for owner in &owners {
            let observed = observe(owner, &self.ledger, seed, seed_deadline, until).await?;
            check!(
                observed["unverified"] == 0,
                "hot seed did not reach all owners before warmup"
            );
        }
        router
            .action(&action, true, until)
            .await?
            .expect("hot action update")?;

        self.phases.push(Phase::new("healthy", None));
        let healthy = self.phases.last_mut().expect("healthy phase was inserted");
        healthy
            .run(
                &router,
                &hot,
                &action,
                &mut self.ledger,
                &mut self.sequence,
                until,
            )
            .await?;
        for (kind, name) in KINDS.iter().enumerate() {
            check!(
                healthy.successes(kind) == WAVES,
                "healthy control failed: {name}"
            );
        }
        for index in OWNERS {
            let port = cluster.port(index)?;
            cluster.crash(index).await?;
            self.phases.push(Phase::new("down", Some(index)));
            let down = self.phases.last_mut().expect("outage phase was inserted");
            down.run(
                &router,
                &hot,
                &action,
                &mut self.ledger,
                &mut self.sequence,
                until,
            )
            .await?;
            let degraded_writes = down.successes(1);
            let checkpoint = self.ledger.clone();

            let restart_start = Instant::now();
            let deadline = restart_start + Duration::from_millis(RECOVERY_MS);
            self.restarts
                .push(json!({"owner": index, "checkpoint": null, "throughReturningPhase": null}));
            let restart = self.restarts.last_mut().expect("restart was inserted");
            self.phases.push(Phase::new("returning", Some(index)));
            let returning = self.phases.last_mut().expect("return phase was inserted");
            let (traffic, recovery) = tokio::join!(
                returning.run(
                    &router,
                    &hot,
                    &action,
                    &mut self.ledger,
                    &mut self.sequence,
                    until
                ),
                async {
                    owners[index] = cluster.start(index, port).await?;
                    restart["listenMs"] = json!(elapsed(restart_start));
                    restart["checkpoint"] =
                        observe(&owners[index], &checkpoint, restart_start, deadline, until)
                            .await?;
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
                },
            );
            traffic?;
            recovery?;
            check!(
                restart["checkpoint"]["unverified"] == 0,
                "returning owner did not converge within its recovery budget"
            );
            restart["throughReturningPhase"] =
                observe(&owners[index], &self.ledger, restart_start, deadline, until).await?;
            check!(
                restart["throughReturningPhase"]["unverified"] == 0,
                "new acknowledgements did not converge before the next stop"
            );
            if self.acks == 3 {
                check!(
                    degraded_writes == 0,
                    "strict control acknowledged a degraded write"
                );
            } else {
                check!(
                    degraded_writes > 0,
                    "two-ack candidate acknowledged no writes during this outage"
                );
            }
        }
        for owner in &owners {
            let mut verified = 0;
            cluster::verify_copies(owner, &self.ledger, until, &mut verified).await?;
        }
        router
            .action(&action, false, until)
            .await?
            .expect("final action lookup")?;
        self.verified = true;
        Ok(())
    }

    pub(super) fn finish_traffic(&mut self) {
        if let Some(phase) = self.phases.last_mut() {
            phase.duration.get_or_insert_with(|| elapsed(phase.started));
        }
    }

    pub(super) fn report(self, row: &mut Value, total_ms: f64) {
        row["wavesPerPhase"] = json!(WAVES);
        row["payloadBytes"] = json!(PAYLOAD_BYTES);
        row["ownerOrder"] = json!(OWNERS);
        row["runBudgetMs"] = json!(RUN_MS);
        row["recoveryBudgetMs"] = json!(RECOVERY_MS);
        row["recoveryPollIntervalMs"] = json!(POLL_MS);
        row["phases"] = json!(
            self.phases
                .into_iter()
                .map(Phase::report)
                .collect::<Vec<_>>()
        );
        row["restarts"] = json!(self.restarts);
        row["acknowledgedBlobs"] = json!(self.ledger.len());
        row["durationMs"] = json!(total_ms);
        if self.verified {
            row["finalVerifiedOwners"] = json!(OWNERS.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_rolling_fixture_digests() {
        for (sequence, expected) in [
            (
                0,
                "b565d223b0dddcc689f971703faddc4d8eabdbc18c46f483c40c6a7f84c7db02",
            ),
            (
                1,
                "61935d6853bb02395fcc4d6abb23462806195d1d4538edd51f3dbd65dfa517f8",
            ),
            (
                280,
                "6455b9ac9261719f699f66559e52c013d8adccc0d9f0c24eedfc46f5980c3971",
            ),
        ] {
            let blob = fixture(sequence);
            assert_eq!(blob.id.size_bytes, 4096);
            assert_eq!(blob.id.hash, expected);
        }
    }
}
