use crate::{Result, procfs};
use serde_json::{Value, json};
use std::fs;

#[derive(Clone, Copy, Default)]
struct Ticks([u64; 2]);

impl Ticks {
    fn read(pid: u32) -> Result<Self> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        Ok(Self(
            parse_cpu(&stat).ok_or("invalid process CPU counters")?,
        ))
    }

    fn since(self, before: Self) -> Result<Self> {
        Ok(Self(
            delta(before.0, self.0).ok_or("process CPU counters regressed")?,
        ))
    }

    fn report(self) -> Value {
        json!({"user_ticks": self.0[0], "system_ticks": self.0[1]})
    }
}

fn parse_cpu(stat: &str) -> Option<[u64; 2]> {
    // The comm field can contain closing parentheses. The suffix begins at
    // field 3, and the CPU accounting values are fields 14 and 15.
    let mut fields = stat.rsplit_once(')')?.1.split_ascii_whitespace().skip(11);
    Some([fields.next()?.parse().ok()?, fields.next()?.parse().ok()?])
}

fn delta<const N: usize>(before: [u64; N], after: [u64; N]) -> Option<[u64; N]> {
    let mut out = [0; N];
    for ((value, a), b) in out.iter_mut().zip(before).zip(after) {
        *value = b.checked_sub(a)?;
    }
    Some(out)
}

pub struct Snapshot {
    authority: Ticks,
    owners: [Ticks; 3],
    net: Option<[u64; 4]>,
}

impl Snapshot {
    pub fn capture(
        authority: Option<u32>,
        owners: [u32; 3],
        isolated_loopback: bool,
    ) -> Result<Self> {
        let [a, b, c] = owners;
        Ok(Self {
            authority: authority.map(Ticks::read).transpose()?.unwrap_or_default(),
            owners: [Ticks::read(a)?, Ticks::read(b)?, Ticks::read(c)?],
            net: isolated_loopback.then(procfs::loopback).flatten(),
        })
    }

    pub fn since(&self, before: &Self) -> Result<Value> {
        let mut owners = Vec::new();
        let mut total = [0; 2];
        for (end, start) in self.owners.into_iter().zip(before.owners) {
            let cpu = end.since(start)?;
            total[0] += cpu.0[0];
            total[1] += cpu.0[1];
            owners.push(cpu.report());
        }
        let loopback = before.net.zip(self.net).and_then(|(a, b)| delta(a, b)).map(
            |[rx_bytes, rx_packets, tx_bytes, tx_packets]| {
                json!({
                    "rx_bytes": rx_bytes, "rx_packets": rx_packets,
                    "tx_bytes": tx_bytes, "tx_packets": tx_packets,
                })
            },
        );
        Ok(json!({
            "authority_cpu": self.authority.since(before.authority)?.report(),
            "owners_cpu": owners, "owners_cpu_sum": Ticks(total).report(), "loopback": loopback,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_cpu_and_delta_are_exact() {
        assert_eq!(
            parse_cpu("77 (foo ) bar) R 1 2 3 4 5 6 7 8 9 10 184 23 92 3"),
            Some([184, 23])
        );
        assert_eq!(parse_cpu("77 (foo) R 1 2"), None);
        assert_eq!(delta([9, 7], [15, 9]), Some([6, 2]));
        assert_eq!(delta([9, 7], [15, 6]), None);
    }
}
