use crate::Result;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, io::Read as _};

pub const ROLES: [&str; 4] = ["router", "owner_0", "owner_1", "owner_2"];
const IO: [&str; 7] = [
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
];
const NET: [&str; 4] = ["rx_bytes", "rx_packets", "tx_bytes", "tx_packets"];

#[derive(Clone, Copy)]
struct Process {
    pid: u32,
    started: u64,
    cpu: [u64; 2],
    io: [u64; IO.len()],
    rss: u64,
    hwm: u64,
}

impl Process {
    fn read(pid: u32) -> Result<Self> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let (cpu, started) = stat_fields(&stat).ok_or("invalid process stat")?;
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        let io = fs::read_to_string(format!("/proc/{pid}/io"))?;
        let mut counters = [0; IO.len()];
        for (output, name) in counters.iter_mut().zip(IO) {
            *output = field(&io, name)?.parse()?;
        }
        let stat_after = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        if stat_fields(&stat_after).map(|(_, value)| value) != Some(started) {
            return Err("process identity changed during sampling".into());
        }
        Ok(Self {
            pid,
            started,
            cpu,
            io: counters,
            rss: kib(&status, "VmRSS")?,
            hwm: kib(&status, "VmHWM")?,
        })
    }

    fn since(self, before: Self) -> Result<Value> {
        if self.pid != before.pid || self.started != before.started {
            return Err("process identity changed between samples".into());
        }
        let [user, system] = delta(before.cpu, self.cpu).ok_or("process CPU ticks regressed")?;
        let io: BTreeMap<_, _> = IO
            .into_iter()
            .zip(delta(before.io, self.io).ok_or("process I/O counters regressed")?)
            .collect();
        Ok(json!({
            "user_ticks": user, "system_ticks": system,
            "rss_before_kib": before.rss, "rss_after_kib": self.rss,
            "lifetime_hwm_before_kib": before.hwm, "lifetime_hwm_after_kib": self.hwm,
            "io": io,
        }))
    }
}

pub struct Sample {
    processes: BTreeMap<&'static str, Process>,
    net: Option<[u64; NET.len()]>,
}

impl Sample {
    pub fn capture(pids: [u32; ROLES.len()], isolated_loopback: bool) -> Result<Self> {
        let roles = std::array::from_fn::<_, 4, _>(|i| (ROLES[i], pids[i]));
        Self::capture_roles(&roles, isolated_loopback)
    }

    pub fn capture_roles(pids: &[(&'static str, u32)], isolated_loopback: bool) -> Result<Self> {
        let mut processes = BTreeMap::new();
        for &(role, pid) in pids {
            processes.insert(role, Process::read(pid)?);
        }
        let net = isolated_loopback.then(loopback).flatten();
        Ok(Self { processes, net })
    }

    pub fn rx_since(&self, before: &Self) -> Result<u64> {
        let (start, end) = before.net.zip(self.net).ok_or("missing loopback sample")?;
        Ok(delta(start, end).ok_or("loopback counters regressed")?[0])
    }

    pub fn since(&self, before: &Self) -> Result<Value> {
        if self.processes.keys().ne(before.processes.keys()) {
            return Err("process roles changed between samples".into());
        }
        let by_process = self
            .processes
            .iter()
            .map(|(&role, &end)| Ok((role, end.since(before.processes[role])?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let loopback = before
            .net
            .zip(self.net)
            .and_then(|(a, b)| delta(a, b))
            .map(|counts| NET.into_iter().zip(counts).collect::<BTreeMap<_, _>>());
        Ok(json!({ "processes": by_process, "loopback": loopback }))
    }
}

fn delta<const N: usize>(before: [u64; N], after: [u64; N]) -> Option<[u64; N]> {
    let mut out = [0; N];
    for ((value, start), end) in out.iter_mut().zip(before).zip(after) {
        *value = end.checked_sub(start)?;
    }
    Some(out)
}

fn field<'a>(text: &'a str, name: &str) -> Result<&'a str> {
    text.lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value.trim())
        .ok_or_else(|| format!("missing procfs field {name}").into())
}

fn kib(status: &str, name: &str) -> Result<u64> {
    let mut words = field(status, name)?.split_ascii_whitespace();
    let value = words.next().ok_or("missing procfs RSS value")?.parse()?;
    if words.next() != Some("kB") || words.next().is_some() || value == 0 {
        return Err("invalid procfs RSS KiB".into());
    }
    Ok(value)
}

fn stat_fields(stat: &str) -> Option<([u64; 2], u64)> {
    // comm, field 2, can contain spaces and parentheses. Suffix starts at field 3.
    let mut suffix = stat.rsplit_once(')')?.1.split_ascii_whitespace().skip(11);
    let cpu = [suffix.next()?.parse().ok()?, suffix.next()?.parse().ok()?];
    Some((cpu, suffix.nth(6)?.parse().ok()?))
}

pub(super) fn clock_ticks() -> Result<u64> {
    // Linux publishes the unit used by /proc/PID/stat as AT_CLKTCK.
    const LIMIT: u64 = 8192;
    let mut bytes = Vec::new();
    fs::File::open("/proc/self/auxv")?
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > LIMIT {
        return Err("Linux auxiliary vector exceeds capture bound".into());
    }
    parse_clock_ticks(&bytes)
}

fn parse_clock_ticks(bytes: &[u8]) -> Result<u64> {
    const WORD: usize = size_of::<usize>();
    const AT_CLKTCK: usize = 17;
    let (pairs, trailing) = bytes.as_chunks::<{ 2 * WORD }>();
    if !trailing.is_empty() {
        return Err("truncated Linux auxiliary vector".into());
    }
    let mut ticks = None;
    for pair in pairs {
        let tag = usize::from_ne_bytes(pair[..WORD].try_into()?);
        let value = usize::from_ne_bytes(pair[WORD..].try_into()?);
        if tag == 0 {
            return ticks.ok_or_else(|| "missing Linux clock tick frequency".into());
        }
        if tag == AT_CLKTCK && (value == 0 || ticks.replace(value as u64).is_some()) {
            return Err("invalid Linux clock tick frequency".into());
        }
    }
    Err("missing end of Linux auxiliary vector".into())
}

pub fn loopback() -> Option<[u64; NET.len()]> {
    parse_loopback(&fs::read_to_string("/proc/net/dev").ok()?)
}

fn parse_loopback(text: &str) -> Option<[u64; NET.len()]> {
    let mut devices = text.lines().skip(2).filter(|line| !line.trim().is_empty());
    let (device, values) = devices.next()?.split_once(':')?;
    if device.trim() != "lo" || devices.next().is_some() {
        return None;
    }
    let mut columns = values.split_ascii_whitespace();
    let mut counters = [0; 16];
    for counter in &mut counters {
        *counter = columns.next()?.parse().ok()?;
    }
    columns
        .next()
        .is_none()
        .then_some([counters[0], counters[1], counters[8], counters[9]])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_tick_rate_requires_one_positive_native_width_entry_and_end() {
        let bytes = |words: &[usize]| {
            words
                .iter()
                .flat_map(|v| v.to_ne_bytes())
                .collect::<Vec<_>>()
        };
        assert_eq!(parse_clock_ticks(&bytes(&[17, 250, 0, 0])).unwrap(), 250);
        for words in [
            &[17, 0, 0, 0][..],
            &[17, 250, 17, 250, 0, 0],
            &[1, 100, 0, 0],
            &[17, 250],
            &[17],
        ] {
            assert!(parse_clock_ticks(&bytes(words)).is_err());
        }
    }

    #[test]
    fn stat_parser_handles_parentheses_in_comm() {
        assert_eq!(
            stat_fields("77 (foo ) bar) R 1 2 3 4 5 6 7 8 9 10 184 23 92 3 4 5 6 7 888"),
            Some(([184, 23], 888))
        );
        assert_eq!(stat_fields("77 (x) R 0"), None);
    }

    #[test]
    fn distinct_process_or_regressed_counters_cannot_form_a_delta() {
        let before = Process {
            pid: 17,
            started: 9,
            cpu: [10, 2],
            io: [1; IO.len()],
            rss: 3,
            hwm: 4,
        };
        assert!(
            Process {
                started: 10,
                ..before
            }
            .since(before)
            .is_err()
        );
        assert!(Process { pid: 18, ..before }.since(before).is_err());
        assert!(
            Process {
                cpu: [9, 3],
                ..before
            }
            .since(before)
            .is_err()
        );
        assert!(
            Process {
                cpu: [12, 3],
                ..before
            }
            .since(before)
            .is_ok()
        );
        let before = Sample {
            processes: BTreeMap::new(),
            net: Some([100, 2, 100, 2]),
        };
        let after = Sample {
            processes: BTreeMap::new(),
            net: Some([200, 3, 200, 1]),
        };
        assert!(after.rx_since(&before).is_err());
    }

    #[test]
    fn net_sample_requires_an_exclusive_loopback_interface() {
        let sample = "format header\ncolumn header\n lo: 100 3 0 0 0 0 0 0 101 4 0 0 0 0 0 0\n";
        assert_eq!(parse_loopback(sample), Some([100, 3, 101, 4]));
        assert_eq!(parse_loopback(&format!("{sample}eth0: 0\n")), None);
        assert_eq!(
            parse_loopback("format header\ncolumn header\n lo: 1 0\n"),
            None
        );
        assert_eq!(delta([10, 2], [12, 3]), Some([2, 1]));
        assert_eq!(delta([10, 2], [12, 1]), None);
    }
}
