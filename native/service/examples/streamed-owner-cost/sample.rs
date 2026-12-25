//! Samples are scoped to one live child. Neither procfs nor file length is
//! physical device accounting.
use crate::Result;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

const FILE_LIMIT: u64 = 64 << 10;
pub(super) const IO: [&str; 7] = [
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
];

pub struct Sample {
    pub segment: u64,
    rss: u64,
    hwm: u64,
    io: Option<[u64; IO.len()]>,
}

impl Sample {
    pub fn capture(pid: u32, store: &Path) -> Result<Self> {
        let status = bounded(&format!("/proc/{pid}/status"))?;
        let counters = match bounded(&format!("/proc/{pid}/io")) {
            Ok(text) => Some(counters(&text)?),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::PermissionDenied
                        | io::ErrorKind::Unsupported
                ) =>
            {
                None
            }
            Err(error) => return Err(error.into()),
        };
        let rss = kib(&status, "VmRSS")?;
        let hwm = kib(&status, "VmHWM")?;
        Ok(Self {
            segment: fs::metadata(store.join("payload.v1.seg"))?.len(),
            rss,
            hwm,
            io: counters,
        })
    }

    pub fn since(&self, previous: &Self) -> Result<Value> {
        if self.hwm < previous.hwm {
            return Err("owner lifetime RSS high-water mark regressed".into());
        }
        let io = self
            .io
            .zip(previous.io)
            .map(|(after, before)| delta(before, after))
            .transpose()?;
        Ok(json!({
            "segment_before_bytes": previous.segment,
            "segment_after_bytes": self.segment,
            "rss_before_kib": previous.rss,
            "rss_after_kib": self.rss,
            "lifetime_hwm_before_kib": previous.hwm,
            "lifetime_hwm_after_kib": self.hwm,
            "proc_io_delta": io,
        }))
    }
}

pub(super) fn bounded(path: &str) -> io::Result<String> {
    let mut text = String::new();
    File::open(path)?
        .take(FILE_LIMIT + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > FILE_LIMIT {
        return Err(io::Error::other("procfs sample exceeds 64 KiB"));
    }
    Ok(text)
}

fn field<'a>(text: &'a str, name: &str) -> Result<&'a str> {
    let mut values = text
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter(|(key, _)| *key == name)
        .map(|(_, value)| value.trim());
    let value = values
        .next()
        .ok_or_else(|| format!("missing procfs {name}"))?;
    if values.next().is_some() {
        return Err(format!("duplicate procfs {name}").into());
    }
    Ok(value)
}

fn kib(text: &str, name: &str) -> Result<u64> {
    let mut parts = field(text, name)?.split_ascii_whitespace();
    let value = parts.next().ok_or("missing memory value")?.parse()?;
    if parts.next() != Some("kB") || parts.next().is_some() || value == 0 {
        return Err(format!("invalid procfs {name}").into());
    }
    Ok(value)
}

pub(super) fn counters(text: &str) -> Result<[u64; IO.len()]> {
    let mut counters = [0; IO.len()];
    for (slot, key) in counters.iter_mut().zip(IO) {
        *slot = field(text, key)?.parse()?;
    }
    Ok(counters)
}

pub(super) fn delta(
    before: [u64; IO.len()],
    after: [u64; IO.len()],
) -> Result<BTreeMap<&'static str, u64>> {
    IO.into_iter()
        .zip(before.into_iter().zip(after))
        .map(|(name, (start, end))| {
            Ok((
                name,
                end.checked_sub(start)
                    .ok_or_else(|| format!("procfs {name} regressed"))?,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_deltas_keep_zero_distinct_from_unavailable() {
        let a = Sample {
            segment: 0,
            rss: 2,
            hwm: 3,
            io: Some([6; IO.len()]),
        };
        let b = Sample {
            segment: 1,
            rss: 2,
            hwm: 4,
            io: Some([6; IO.len()]),
        };
        let missing = Sample { io: None, ..b };
        assert_eq!(b.since(&a).unwrap()["proc_io_delta"]["write_bytes"], 0);
        assert!(missing.since(&a).unwrap()["proc_io_delta"].is_null());
        assert!(a.since(&b).is_err());
        assert!(delta([9; IO.len()], [8; IO.len()]).is_err());
        assert_eq!(kib("VmRSS:\t128 kB\n", "VmRSS").unwrap(), 128);
        assert!(kib("VmRSS: 128 B\n", "VmRSS").is_err());
        assert!(field("VmHWM: 13 kB\nVmHWM: 17 kB\n", "VmHWM").is_err());
    }
}
