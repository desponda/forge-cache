//! Deltas for two Linux whole-device block statistics snapshots.
//! Index 8 is a gauge. Every other field must be cumulative over the window.
//! A consistent device, a continuous boot and a common sampling interval
//! are collection requirements and cannot be inferred from the counters.

/// Completed operations and elapsed request time. Discards and flushes are
/// separate from data I/O. A millisecond of busy time may cover many requests.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub struct IoCounts {
    pub reads: u64,
    pub writes: u64,
    pub flushes: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub read_ms: u64,
    pub write_ms: u64,
    pub busy_ms: u64,
    pub weighted_ms: u64,
}

impl IoCounts {
    pub fn between(before: [u64; 17], after: [u64; 17]) -> Result<Self, &'static str> {
        let mut delta = [0; 17];
        for (index, value) in delta.iter_mut().enumerate() {
            if index != 8 {
                *value = after[index]
                    .checked_sub(before[index])
                    .ok_or("cumulative block counter decreased")?;
            }
        }
        // Linux reports sectors in 512-byte units even on 4 KiB devices.
        let bytes = |sectors: u64| {
            sectors
                .checked_mul(512)
                .ok_or("block byte delta overflows u64")
        };
        Self {
            reads: delta[0],
            writes: delta[4],
            flushes: delta[15],
            read_bytes: bytes(delta[2])?,
            write_bytes: bytes(delta[6])?,
            read_ms: delta[3],
            write_ms: delta[7],
            busy_ms: delta[9],
            weighted_ms: delta[10],
        }
        .checked()
    }

    /// Sum distinct devices observed in parallel. Busy time is additive
    /// device time, so dividing its sum by wall time is not utilization.
    pub fn checked_add(self, other: Self) -> Result<Self, &'static str> {
        let add = |a: u64, b: u64| a.checked_add(b).ok_or("device I/O total overflows u64");
        Self {
            reads: add(self.reads, other.reads)?,
            writes: add(self.writes, other.writes)?,
            flushes: add(self.flushes, other.flushes)?,
            read_bytes: add(self.read_bytes, other.read_bytes)?,
            write_bytes: add(self.write_bytes, other.write_bytes)?,
            read_ms: add(self.read_ms, other.read_ms)?,
            write_ms: add(self.write_ms, other.write_ms)?,
            busy_ms: add(self.busy_ms, other.busy_ms)?,
            weighted_ms: add(self.weighted_ms, other.weighted_ms)?,
        }
        .checked()
    }

    fn checked(self) -> Result<Self, &'static str> {
        self.reads
            .checked_add(self.writes)
            .ok_or("data I/O count overflows u64")?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests;
