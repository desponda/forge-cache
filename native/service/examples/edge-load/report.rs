//! Per-operation timing and simultaneous process RSS snapshots.
use crate::{
    Result,
    workload::{OBJECT_BYTES, Op, Sample},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, time::Duration};

pub struct Rss {
    labels: Vec<(String, u32)>,
    processes: Vec<Series>,
    total: Series,
    samples: u64,
}

#[derive(Default)]
struct Series {
    first: u64,
    peak: u64,
    last: u64,
}

impl Series {
    fn observe(&mut self, value: u64, first: bool) {
        if first {
            self.first = value;
        }
        self.last = value;
        self.peak = self.peak.max(value);
    }

    fn report(&self) -> Value {
        json!({"firstKiB": self.first, "peakSampledKiB": self.peak, "lastKiB": self.last})
    }
}

impl Rss {
    pub fn new(labels: Vec<(String, u32)>) -> Self {
        Self {
            processes: (0..labels.len()).map(|_| Series::default()).collect(),
            labels,
            total: Series::default(),
            samples: 0,
        }
    }

    pub fn sample(&mut self) -> Result<()> {
        if cfg!(target_os = "linux") {
            let values: Result<Vec<_>> = self
                .labels
                .iter()
                .map(|(role, pid)| {
                    let status = fs::read_to_string(format!("/proc/{pid}/status"))
                        .map_err(|error| format!("sample {role} PID {pid}: {error}"))?;
                    parse_rss(&status)
                        .ok_or_else(|| format!("missing VmRSS for {role} PID {pid}").into())
                })
                .collect();
            self.observe(&values?);
        }
        Ok(())
    }

    fn observe(&mut self, values: &[u64]) {
        let first = self.samples == 0;
        for (series, value) in self.processes.iter_mut().zip(values) {
            series.observe(*value, first);
        }
        self.total.observe(values.iter().sum(), first);
        self.samples += 1;
    }

    pub fn report(&self) -> Value {
        if self.samples == 0 {
            return Value::Null;
        }
        let processes: Vec<_> = self
            .labels
            .iter()
            .zip(&self.processes)
            .map(|((role, pid), series)| json!({"role": role, "pid": pid, "rss": series.report()}))
            .collect();
        json!({
            "source": "Linux procfs VmRSS",
            "samples": self.samples,
            "processes": processes,
            "total": self.total.report(),
        })
    }
}

fn parse_rss(status: &str) -> Option<u64> {
    let mut fields = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?
        .split_whitespace();
    let value = fields.next()?.parse().ok()?;
    (fields.next()? == "kB" && fields.next().is_none()).then_some(value)
}

pub fn traffic(samples: &[Sample], elapsed: Duration, endpoints: &[String]) -> Value {
    let mut combined = summarize(&samples.iter().collect::<Vec<_>>(), elapsed);
    let by_endpoint: BTreeMap<_, _> = endpoints
        .iter()
        .enumerate()
        .map(|(index, role)| {
            let matched: Vec<_> = samples
                .iter()
                .filter(|sample| sample.endpoint == index)
                .collect();
            (role, summarize(&matched, elapsed))
        })
        .collect();
    combined["endpoints"] = json!(by_endpoint);
    combined
}

fn summarize(samples: &[&Sample], elapsed: Duration) -> Value {
    let seconds = elapsed.as_secs_f64();
    let verified = samples
        .iter()
        .filter(|sample| sample.error.is_none())
        .count();
    let bytes = samples
        .iter()
        .filter(|sample| sample.error.is_none() && !matches!(sample.op, Op::ActionLookup))
        .count()
        * OBJECT_BYTES;
    let operations: BTreeMap<_, _> = Op::ALL.into_iter().map(|op| {
        let these: Vec<_> = samples.iter().filter(|sample| sample.op.name() == op.name()).collect();
        let successes = these.iter().filter(|sample| sample.error.is_none()).count();
        (op.name(), json!({
            "attempted": these.len(), "verified": successes, "errors": these.len() - successes,
            "verifiedPerSecond": successes as f64 / seconds,
            "latencyMs": latency(these.iter().map(|sample| sample.elapsed)),
        }))
    }).collect();
    let mut codes = BTreeMap::new();
    let mut first_errors = Vec::new();
    for sample in samples {
        if let Some((code, message)) = &sample.error {
            *codes.entry(code).or_insert(0usize) += 1;
            if first_errors.len() < 8 {
                first_errors
                    .push(json!({"operation":sample.op.name(), "code":code, "message": message}));
            }
        }
    }
    json!({
        "seconds": seconds, "attempted": samples.len(), "verified": verified, "errors": samples.len() - verified,
        "errorsByCode": codes, "firstErrors": first_errors,
        "verifiedPerSecond": verified as f64 / seconds,
        "verifiedCasMiBPerSecond": bytes as f64 / (1 << 20) as f64 / seconds,
        "latencyMs": latency(samples.iter().map(|sample| sample.elapsed)),
        "operations": operations,
    })
}

fn latency(elapsed: impl Iterator<Item = Duration>) -> Value {
    let mut sorted: Vec<_> = elapsed.collect();
    sorted.sort_unstable();
    let p = |percent| {
        sorted
            .len()
            .checked_mul(percent)
            .and_then(|rank| rank.div_ceil(100).checked_sub(1))
            .and_then(|i| sorted.get(i))
            .map(|value| value.as_secs_f64() * 1000.0)
    };
    json!({"p50": p(50), "p95": p(95), "p99": p(99)})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn total_peak_uses_simultaneous_samples() {
        let mut rss = Rss::new(vec![("a".into(), 1), ("b".into(), 2)]);
        rss.observe(&[85, 10]);
        rss.observe(&[35, 62]);
        let report = rss.report();
        assert_eq!(report["total"]["peakSampledKiB"], 97);
        assert_eq!(report["processes"][0]["rss"]["peakSampledKiB"], 85);
        assert_eq!(report["processes"][1]["rss"]["peakSampledKiB"], 62);
        assert_eq!(parse_rss("Name: forge-service\nVmRSS: 123 kB\n"), Some(123));
        assert_eq!(parse_rss("VmHWM: 200 kB\n"), None);
        assert_eq!(parse_rss("VmRSS: 123 MB\n"), None);
    }

    #[test]
    fn percentiles_and_failures_use_all_attempts() {
        let samples = [
            Sample {
                endpoint: 0,
                op: Op::Write,
                elapsed: Duration::from_millis(2),
                error: None,
            },
            Sample {
                endpoint: 1,
                op: Op::Write,
                elapsed: Duration::from_millis(8),
                error: Some(("DataLoss".into(), "bad response".into())),
            },
        ];
        let report = traffic(&samples, Duration::from_secs(2), &["a".into(), "b".into()]);
        assert_eq!(report["operations"]["write"]["latencyMs"]["p99"], 8.0);
        assert_eq!(report["latencyMs"]["p50"], 2.0);
        assert_eq!(report["verifiedPerSecond"], 0.5);
        assert_eq!(report["errorsByCode"]["DataLoss"], 1);
        assert_eq!(report["endpoints"]["a"]["verifiedPerSecond"], 0.5);
        assert_eq!(report["endpoints"]["b"]["errors"], 1);
    }
}
