use crate::{
    Result,
    workload::{self, Client, ITEMS, Trace},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};
use tonic::Code;

struct Sample {
    elapsed: Duration,
    code: Code,
}

pub async fn run(clients: Vec<Client>, trace: &Arc<Trace>, calls: usize) -> Result<Value> {
    let lanes = clients.len();
    let start_gate = Arc::new(Barrier::new(lanes + 1));
    let mut workers = JoinSet::new();
    for (lane, mut client) in clients.into_iter().enumerate() {
        let gate = start_gate.clone();
        let trace = trace.clone();
        workers.spawn(async move {
            let mut samples = Vec::with_capacity(calls.div_ceil(lanes));
            gate.wait().await;
            for index in (lane..calls).step_by(lanes) {
                let query = &trace.queries[index % trace.queries.len()];
                let start = Instant::now();
                let code = query
                    .call(&mut client)
                    .await
                    .map_or_else(|e| e.code(), |_| Code::Ok);
                samples.push(Sample {
                    elapsed: start.elapsed(),
                    code,
                });
            }
            samples
        });
    }

    let started = Instant::now();
    start_gate.wait().await;
    let mut samples = Vec::with_capacity(calls);
    while let Some(worker) = workers.join_next().await {
        samples.extend(worker?);
    }
    Ok(report(&samples, started.elapsed(), calls))
}

pub async fn warm(clients: &mut [Client], trace: &Trace) -> Result<()> {
    for (lane, client) in clients.iter_mut().enumerate() {
        for index in 0..8 {
            trace.queries[(lane * 8 + index) % workload::TRACE_ROWS]
                .call(client)
                .await?;
        }
    }
    Ok(())
}

fn report(samples: &[Sample], elapsed: Duration, expected: usize) -> Value {
    let mut statuses = BTreeMap::new();
    for sample in samples {
        *statuses
            .entry(format!("{:?}", sample.code))
            .or_insert(0usize) += 1;
    }
    let count = |code| samples.iter().filter(|sample| sample.code == code).count();
    let verified = count(Code::Ok);
    let refused = count(Code::ResourceExhausted);
    let other = samples.len() - verified - refused;
    let seconds = elapsed.as_secs_f64();
    json!({
        "completed": samples.len() == expected,
        "passed": samples.len() == expected && verified > 0 && other == 0,
        "expected": expected, "attempted": samples.len(), "verified": verified,
        "admissionRefusals": refused, "otherErrors": other, "dataLoss": count(Code::DataLoss),
        "codes": statuses, "seconds": seconds, "attemptsPerSecond": samples.len() as f64 / seconds,
        "verifiedPerSecond": verified as f64 / seconds,
        "verifiedDigestsPerSecond": (verified * ITEMS) as f64 / seconds,
        "attemptLatencyMs": percentile(samples.iter().map(|s| s.elapsed)),
        "verifiedLatencyMs": percentile(samples.iter().filter(|s| s.code == Code::Ok).map(|s| s.elapsed)),
    })
}

fn percentile(values: impl Iterator<Item = Duration>) -> Value {
    let mut values: Vec<_> = values.collect();
    values.sort_unstable();
    let p = |percent: usize| {
        (values.len() * percent)
            .div_ceil(100)
            .checked_sub(1)
            .and_then(|index| values.get(index))
            .map(|value| value.as_secs_f64() * 1000.0)
    };
    json!({"p50": p(50), "p95": p(95), "p99": p(99)})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_refusals_separately_and_fails_on_bad_replies() {
        let sample = |code, ms| Sample {
            code,
            elapsed: Duration::from_millis(ms),
        };
        let mut samples = vec![sample(Code::Ok, 5), sample(Code::ResourceExhausted, 1)];
        let result = report(&samples, Duration::from_secs(1), 2);
        assert_eq!(result["passed"], true);
        assert_eq!(result["admissionRefusals"], 1);
        assert_eq!(result["attemptLatencyMs"]["p50"], 1.0);
        assert_eq!(result["verifiedLatencyMs"]["p50"], 5.0);

        samples.push(sample(Code::DataLoss, 9));
        let result = report(&samples, Duration::from_secs(1), 3);
        assert_eq!(result["passed"], false);
        assert_eq!(result["otherErrors"], 1);
        assert_eq!(result["dataLoss"], 1);
    }
}
