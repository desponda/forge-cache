//! Optional whole-device observations over the same interval as the builds.
//! Charge all device work, including failed attempts, to completed builds.

use super::{Fields, Report, ratio, ratio_text};
use forge_service::io_window::IoCounts;
use serde_json::{Value, json};
use std::io::{self, Write};

const DEVICE_LIMIT: usize = 24;

pub(super) struct Devices {
    pub(super) rows: Vec<(u64, IoCounts)>,
    pub(super) total: IoCounts,
    elapsed_ms: u64,
}

fn counters(fields: &Fields<'_>, name: &str) -> Result<[u64; 17], String> {
    let values = fields
        .0
        .get(name)
        .and_then(Value::as_array)
        .filter(|values| values.len() == 17)
        .ok_or_else(|| format!("device_io {name} requires 17 Linux block counters"))?;
    let mut counters = [0; 17];
    for (index, value) in values.iter().enumerate() {
        counters[index] = value.as_u64().ok_or_else(|| {
            format!("expected unsigned device_io {name} counter at index {index}")
        })?;
    }
    Ok(counters)
}

impl Devices {
    pub(super) fn parse(value: &Value, seconds: u64, written: Option<u64>) -> Result<Self, String> {
        let elapsed_ms = seconds
            .checked_mul(1000)
            .ok_or("device_io duration overflows milliseconds")?;
        let devices = value
            .as_array()
            .filter(|rows| (1..=DEVICE_LIMIT).contains(&rows.len()))
            .ok_or("device_io requires 1 to 24 whole devices")?;
        let mut rows = Vec::with_capacity(devices.len());
        let mut total = IoCounts::default();
        for row in devices {
            let fields = Fields::read(Some(row), "device_io row", &["slot", "before", "after"])?;
            let slot = fields.integer("slot")?;
            if slot >= DEVICE_LIMIT as u64 || rows.iter().any(|(id, _)| *id == slot) {
                return Err("each device_io slot must be unique and between 0 and 23".into());
            }
            let sample =
                IoCounts::between(counters(&fields, "before")?, counters(&fields, "after")?)
                    .map_err(|e| format!("device_io slot {slot}: {e}"))?;
            total = total.checked_add(sample)?;
            rows.push((slot, sample));
        }
        if written.is_some_and(|n| n != total.write_bytes) {
            return Err("device_io write bytes differ from bytes.device_written".into());
        }
        rows.sort_unstable_by_key(|&(slot, _)| slot);
        Ok(Self {
            rows,
            total,
            elapsed_ms,
        })
    }

    pub(super) fn json(&self, report: &Report) -> Value {
        let seconds = Some(report.duration_seconds);
        let successes = Some(report.successes);
        let values = |n: IoCounts| {
            json!({
                "reads": n.reads, "writes": n.writes, "flushes": n.flushes,
                "read_bytes": n.read_bytes, "write_bytes": n.write_bytes,
                "read_ms": n.read_ms, "write_ms": n.write_ms,
                "busy_ms": n.busy_ms, "weighted_ms": n.weighted_ms,
                "data_iops": ratio(Some(n.reads + n.writes), seconds),
                "read_iops": ratio(Some(n.reads), seconds),
                "write_iops": ratio(Some(n.writes), seconds),
                "reads_per_success": ratio(Some(n.reads), successes),
                "writes_per_success": ratio(Some(n.writes), successes),
                "flushes_per_success": ratio(Some(n.flushes), successes),
                "read_await_ms": ratio(Some(n.read_ms), Some(n.reads)),
                "write_await_ms": ratio(Some(n.write_ms), Some(n.writes)),
                "mean_in_flight": ratio(Some(n.weighted_ms), Some(self.elapsed_ms)),
            })
        };
        let devices: Vec<_> = self
            .rows
            .iter()
            .map(|&(slot, n)| {
                let mut row = values(n);
                row["slot"] = json!(slot);
                row["busy_fraction"] = json!(ratio(Some(n.busy_ms), Some(self.elapsed_ms)));
                row
            })
            .collect();
        json!({"devices": devices, "total": values(self.total)})
    }

    pub(super) fn busy_warning(&self) -> Option<&'static str> {
        self.rows.iter().any(|(_, n)| n.busy_ms > self.elapsed_ms).then_some(
            "Busy time exceeds the sampled duration on at least one device. Check the counters and timing before interpreting utilization.",
        )
    }

    pub(super) fn write_text(&self, report: &Report, out: &mut impl Write) -> io::Result<()> {
        let n = self.total;
        let per_build = |v| ratio_text(Some(v), Some(report.successes));
        let seconds = Some(report.duration_seconds);
        writeln!(out, "Device I/O across {} sampled devices", self.rows.len())?;
        writeln!(
            out,
            "  Reads per success {}   Writes per success {}   Flushes per success {}",
            per_build(n.reads),
            per_build(n.writes),
            per_build(n.flushes)
        )?;
        writeln!(
            out,
            "  Data IOPS {}   Read IOPS {}   Write IOPS {}   Mean in flight {}",
            ratio_text(Some(n.reads + n.writes), seconds),
            ratio_text(Some(n.reads), seconds),
            ratio_text(Some(n.writes), seconds),
            ratio_text(Some(n.weighted_ms), Some(self.elapsed_ms))
        )?;
        if let Some(warning) = self.busy_warning() {
            writeln!(out, "  {warning}")?;
        }
        for &(slot, n) in &self.rows {
            writeln!(
                out,
                "  Slot {slot}   {} reads   {} writes   {} flushes   Read await {} ms   Write await {} ms   Mean in flight {}   Busy fraction {}",
                n.reads,
                n.writes,
                n.flushes,
                ratio_text(Some(n.read_ms), Some(n.reads)),
                ratio_text(Some(n.write_ms), Some(n.writes)),
                ratio_text(Some(n.weighted_ms), Some(self.elapsed_ms)),
                ratio_text(Some(n.busy_ms), Some(self.elapsed_ms))
            )?;
        }
        Ok(())
    }
}
