//! Keep sampled RSS distinct from the kernel's process-lifetime high-water marks.
use crate::{Result, traffic::Sample};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, time::Duration};

#[derive(Clone, Copy)]
struct Usage {
    rss: u64,
    hwm: u64,
}

struct Series {
    before: Usage,
    after: Usage,
    rss_peak: u64,
}

pub struct Memory {
    labels: Vec<(String, u32)>,
    values: Vec<Series>,
    total_peak: u64,
    samples: usize,
}

impl Memory {
    pub fn new(labels: Vec<(String, u32)>) -> Self {
        Self {
            labels,
            values: Vec::new(),
            total_peak: 0,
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
                    usage(&status).ok_or_else(|| {
                        format!("missing Linux RSS or HWM for {role} PID {pid}").into()
                    })
                })
                .collect();
            self.observe(&values?);
        }
        Ok(())
    }

    fn observe(&mut self, values: &[Usage]) {
        if self.samples == 0 {
            self.values = values
                .iter()
                .map(|&value| Series {
                    before: value,
                    after: value,
                    rss_peak: value.rss,
                })
                .collect();
        } else {
            for (series, value) in self.values.iter_mut().zip(values) {
                series.after = *value;
                series.rss_peak = series.rss_peak.max(value.rss);
            }
        }
        self.total_peak = self
            .total_peak
            .max(values.iter().map(|value| value.rss).sum());
        self.samples += 1;
    }

    pub fn report(&self) -> Value {
        if self.samples == 0 {
            return Value::Null;
        }
        let processes: BTreeMap<_, _> = self
            .labels
            .iter()
            .zip(&self.values)
            .map(|((role, pid), series)| {
                (
                    role,
                    json!({
                        "pid": pid,
                        "rssBeforeKiB": series.before.rss, "rssAfterKiB": series.after.rss,
                        "peakSampledRssKiB": series.rss_peak,
                        "sampledRiseKiB": series.rss_peak.saturating_sub(series.before.rss),
                        "hwmBeforeKiB": series.before.hwm, "hwmAfterKiB": series.after.hwm,
                        "hwmIncreaseKiB": series.after.hwm.saturating_sub(series.before.hwm),
                    }),
                )
            })
            .collect();
        json!({ "source": "Linux procfs VmRSS and VmHWM", "samples": self.samples,
            "processes": processes, "peakSampledTotalRssKiB": self.total_peak })
    }
}

fn usage(status: &str) -> Option<Usage> {
    let parse = |field| {
        let mut fields = status
            .lines()
            .find_map(|line| line.strip_prefix(field))?
            .split_whitespace();
        let number = fields.next()?.parse().ok()?;
        (fields.next()? == "kB" && fields.next().is_none()).then_some(number)
    };
    Some(Usage {
        rss: parse("VmRSS:")?,
        hwm: parse("VmHWM:")?,
    })
}

pub fn traffic(samples: &[Sample], elapsed: Duration) -> Value {
    let mut times: Vec<_> = samples.iter().map(|sample| sample.elapsed).collect();
    times.sort_unstable();
    let rank = |percent: usize| {
        let rank = (times.len() * percent).div_ceil(100);
        rank.checked_sub(1)
            .and_then(|index| times.get(index))
            .map(|time| time.as_secs_f64() * 1000.0)
    };
    let errors: Vec<_> = samples
        .iter()
        .filter_map(|sample| {
            sample
                .error
                .as_ref()
                .map(|(code, message)| json!({"lane":sample.lane, "code":code, "message":message}))
        })
        .collect();
    let verified = samples.len() - errors.len();
    json!({
        "seconds": elapsed.as_secs_f64(), "attempted": samples.len(), "verified": verified,
        "errors": errors, "verifiedPerSecond": verified as f64 / elapsed.as_secs_f64(),
        "latencyMs": {"p50":rank(50), "p95":rank(95), "p99":rank(99)},
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_high_water_is_separate_from_sampled_peaks() {
        let parse = |rss, hwm| usage(&format!("VmRSS: {rss} kB\nVmHWM: {hwm} kB\n")).unwrap();
        let mut memory = Memory::new(vec![("router".into(), 1), ("owner".into(), 2)]);
        memory.observe(&[parse(60, 100), parse(50, 50)]);
        memory.observe(&[parse(90, 110), parse(30, 50)]);
        memory.observe(&[parse(40, 140), parse(65, 65)]);
        let result = memory.report();
        assert_eq!(result["processes"]["router"]["peakSampledRssKiB"], 90);
        assert_eq!(result["processes"]["router"]["hwmIncreaseKiB"], 40);
        assert_eq!(result["peakSampledTotalRssKiB"], 120);
        assert!(usage("VmRSS: 9 kB\n").is_none());
    }
}
