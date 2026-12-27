//! Owner-side read counters for a quiet paired workload.
use super::{Result, metrics};

const SERIES: [&str; 4] = [
    r#"forge_cache_bytestream_reads_total{role="origin"}"#,
    r#"forge_cache_bytestream_reads_total{role="joined"}"#,
    r#"forge_cache_batch_read_blobs_calls_total{outcome="ok"}"#,
    r#"forge_cache_batch_read_blobs_calls_total{outcome="error"}"#,
];

#[derive(Clone, Copy)]
pub(super) struct Counts {
    origin: u64,
    joined: u64,
    batch_ok: u64,
    batch_error: u64,
}

pub(super) async fn sample(port: u16) -> Result<Counts> {
    Counts::parse(&metrics(port).await?)
}

impl Counts {
    fn parse(body: &str) -> Result<Self> {
        let mut values = [None; SERIES.len()];
        for line in body.lines() {
            let mut words = line.split_ascii_whitespace();
            let Some(metric) = words.next() else { continue };
            let Some(slot) = SERIES.iter().position(|&name| name == metric) else {
                continue;
            };
            let value = words.next().unwrap_or_default();
            if value.is_empty()
                || (value.starts_with('0') && value != "0")
                || !value.bytes().all(|byte| byte.is_ascii_digit())
                || words.next().is_some()
            {
                return Err(format!("invalid owner counter {metric}").into());
            }
            let count = value
                .parse()
                .map_err(|_| format!("owner counter {metric} exceeds u64"))?;
            if values[slot].replace(count).is_some() {
                return Err(format!("duplicate owner counter {metric}").into());
            }
        }
        let [
            Some(origin),
            Some(joined),
            Some(batch_ok),
            Some(batch_error),
        ] = values
        else {
            return Err("owner metrics omitted a required read counter".into());
        };
        Ok(Self {
            origin,
            joined,
            batch_ok,
            batch_error,
        })
    }

    pub(super) fn delta(self, before: Self) -> Result<Self> {
        let difference = |after: u64, before, name| {
            after
                .checked_sub(before)
                .ok_or_else(|| format!("owner {name} counter reset"))
        };
        Ok(Self {
            origin: difference(self.origin, before.origin, "origin")?,
            joined: difference(self.joined, before.joined, "joined")?,
            batch_ok: difference(self.batch_ok, before.batch_ok, "batch_ok")?,
            batch_error: difference(self.batch_error, before.batch_error, "batch_error")?,
        })
    }

    pub(super) fn verify(&self, stream: u64, batch: u64) -> Result<()> {
        // Joined owner calls still represent traffic to the owner.
        if self.origin.checked_add(self.joined) != Some(stream)
            || self.batch_ok != batch
            || self.batch_error != 0
        {
            return Err(format!(
                "owner read counters differ from expected stream={stream}, batch={batch}: {}",
                self.json()
            )
            .into());
        }
        Ok(())
    }

    pub(super) fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "origin": self.origin,
            "joined": self.joined,
            "batch_ok": self.batch_ok,
            "batch_error": self.batch_error,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ZERO: &str = concat!(
        "forge_cache_batch_read_blobs_calls_total{outcome=\"error\"} 0\n",
        "# TYPE forge_cache_bytestream_reads_total counter\n",
        "forge_cache_bytestream_reads_total{role=\"joined\"} 0\n",
        "forge_cache_batch_read_blobs_items_total{outcome=\"hit\"} 120\n",
        "forge_cache_bytestream_reads_total{role=\"origin\"} 0\n",
        "forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"} 0\n",
    );
    const ACTIVE: &str = concat!(
        "forge_cache_bytestream_reads_total{role=\"origin\"} 7\n",
        "forge_cache_bytestream_reads_total{role=\"joined\"} 3\n",
        "forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"} 4\n",
        "forge_cache_batch_read_blobs_calls_total{outcome=\"error\"} 0\n",
    );

    #[test]
    fn disabled_ram_arm_requires_exact_owner_traffic() {
        let zero = Counts::parse(ZERO).unwrap();
        zero.verify(0, 0).unwrap();
        assert!(zero.verify(10, 4).is_err());
        let delta = Counts::parse(ACTIVE).unwrap().delta(zero).unwrap();
        delta.verify(10, 4).unwrap();
        assert_eq!(
            delta.json(),
            json!({"origin": 7, "joined": 3, "batch_ok": 4, "batch_error": 0})
        );
        for (stream, batch) in [(7, 4), (11, 4), (10, 0), (0, 0)] {
            assert!(delta.verify(stream, batch).is_err());
        }
        assert!(
            Counts {
                batch_error: 1,
                ..delta
            }
            .verify(10, 4)
            .is_err()
        );
        assert!(
            Counts {
                origin: u64::MAX,
                ..delta
            }
            .verify(2, 4)
            .is_err()
        );
    }

    #[test]
    fn counters_must_be_present_once_and_canonical_even_if_zero() {
        let lines: Vec<_> = ACTIVE.lines().collect();
        assert!(Counts::parse(&lines[..3].join("\n")).is_err());
        for line in &lines {
            assert!(Counts::parse(&format!("{ACTIVE}{line}\n")).is_err());
        }
        for invalid in [
            "",
            "00",
            "+0",
            "-0",
            "1.0",
            "1e0",
            "٠",
            "18446744073709551616",
            "0 1",
        ] {
            assert!(
                Counts::parse(&ACTIVE.replace("\"error\"} 0", &format!("\"error\"}} {invalid}")))
                    .is_err(),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn every_counter_rejects_a_reset() {
        let after = Counts {
            origin: 11,
            joined: 14,
            batch_ok: 12,
            batch_error: 13,
        };
        let before = Counts {
            origin: 5,
            joined: 7,
            batch_ok: 8,
            batch_error: 13,
        };
        after.delta(before).unwrap().verify(13, 4).unwrap();
        for reset in [
            Counts { origin: 4, ..after },
            Counts { joined: 6, ..after },
            Counts {
                batch_ok: 7,
                ..after
            },
            Counts {
                batch_error: 12,
                ..after
            },
        ] {
            assert!(reset.delta(before).is_err());
        }
    }
}
