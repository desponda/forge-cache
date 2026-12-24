//! One optional timing record before a direct owner starts serving.
use serde_json::json;
use std::{
    ffi::OsStr,
    io::{self, Write},
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    VolumeOpen,
    Identity,
    OwnershipAudit,
    InventoryScan,
    RetentionPrepare,
    GrpcBind,
    InventoryBind,
}

pub(crate) struct Phases {
    started: Option<Instant>,
    nanos: [Option<u64>; 7],
}

fn elapsed(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl Phases {
    pub(crate) fn new(value: Option<&OsStr>) -> io::Result<Self> {
        let started = match value.map(OsStr::to_str) {
            None | Some(Some("0")) => None,
            Some(Some("1")) => Some(Instant::now()),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "FORGE_OWNER_STARTUP_PHASES must be 0 or 1",
                ));
            }
        };
        Ok(Self {
            started,
            nanos: [None; 7],
        })
    }

    pub(crate) fn point(&self) -> Option<Instant> {
        self.started.map(|_| Instant::now())
    }

    pub(crate) fn finish(&mut self, phase: Phase, started: Option<Instant>) {
        if let Some(started) = started {
            self.nanos[phase as usize] = Some(elapsed(started.elapsed()));
        }
    }

    pub(crate) fn measure<T>(&mut self, phase: Phase, work: impl FnOnce() -> T) -> T {
        let started = self.point();
        let result = work();
        self.finish(phase, started);
        result
    }

    pub(crate) fn emit(self) {
        if self.started.is_some() {
            // Diagnostics are best-effort when the log sink is closed.
            let _ = self.write(io::stderr().lock());
        }
    }

    fn write(self, mut out: impl Write) -> io::Result<()> {
        let Some(started) = self.started else {
            return Ok(());
        };
        let [
            volume,
            identity,
            audit,
            occupancy,
            retention,
            grpc,
            inventory,
        ] = self.nanos;
        let record = json!({
            "event": "forge_owner_startup",
            "version": 1,
            "total_ns": elapsed(started.elapsed()),
            "volume_open_ns": volume,
            "identity_ns": identity,
            "ownership_audit_ns": audit,
            "inventory_scan_ns": occupancy,
            "retention_prepare_ns": retention,
            "grpc_bind_ns": grpc,
            "inventory_bind_ns": inventory,
        });
        writeln!(out, "{record}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_startup_phases_are_opt_in_and_validate_config() {
        for disabled in [None, Some(OsStr::new("0"))] {
            let mut phases = Phases::new(disabled).unwrap();
            assert!(phases.point().is_none());
            assert_eq!(phases.measure(Phase::VolumeOpen, || 42), 42);
            let mut output = Vec::new();
            phases.write(&mut output).unwrap();
            assert!(output.is_empty());
        }
        for invalid in ["", "2", "yes", "01"] {
            assert!(Phases::new(Some(OsStr::new(invalid))).is_err());
        }
    }

    #[test]
    fn owner_startup_report_is_one_bounded_record_with_nullable_phases() {
        let mut phases = Phases::new(Some(OsStr::new("1"))).unwrap();
        phases.measure(Phase::VolumeOpen, || {});
        phases.measure(Phase::OwnershipAudit, || {});
        phases.measure(Phase::RetentionPrepare, || {});
        phases.measure(Phase::GrpcBind, || {});
        let mut output = Vec::new();
        phases.write(&mut output).unwrap();
        assert!(output.len() <= 512);
        let line = std::str::from_utf8(&output).unwrap();
        assert_eq!(line.lines().count(), 1);
        assert!(line.ends_with('\n'));
        let record: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(record["event"], "forge_owner_startup");
        assert_eq!(record["version"], 1);
        assert_eq!(record.as_object().unwrap().len(), 10);
        let sum: u64 = [
            "volume_open_ns",
            "ownership_audit_ns",
            "retention_prepare_ns",
            "grpc_bind_ns",
        ]
        .into_iter()
        .map(|phase| record[phase].as_u64().unwrap())
        .sum();
        assert!(record["total_ns"].as_u64().unwrap() >= sum);
        for phase in ["identity_ns", "inventory_scan_ns", "inventory_bind_ns"] {
            assert!(record.as_object().unwrap().get(phase).unwrap().is_null());
        }
        let mut widest = Phases::new(Some(OsStr::new("1"))).unwrap();
        widest.nanos.fill(Some(u64::MAX));
        output.clear();
        widest.write(&mut output).unwrap();
        assert!(output.len() <= 512);
    }
}
