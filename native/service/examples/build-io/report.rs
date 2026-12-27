//! Aggregate the validated device windows from one disposable-owner trial.

use super::{PHASES, Window};
use forge_service::io_window::IoCounts;
use serde_json::{Map, Value, json};

#[derive(Clone, Copy, Default)]
struct Totals {
    io: IoCounts,
    device_ms: u64,
    busy_overruns: u64,
}

impl Totals {
    // Keep anomalous intervals visible even when a longer quiet interval
    // brings the aggregate back below one. Equal uptime ticks have no rate.
    fn interval(io: IoCounts, device_ms: u64) -> Self {
        Self {
            busy_overruns: u64::from(device_ms != 0 && io.busy_ms > device_ms),
            io,
            device_ms,
        }
    }

    fn checked_add(self, other: Self) -> Result<Self, &'static str> {
        Ok(Self {
            io: self.io.checked_add(other.io)?,
            busy_overruns: self
                .busy_overruns
                .checked_add(other.busy_overruns)
                .ok_or("interval count overflow")?,
            device_ms: self
                .device_ms
                .checked_add(other.device_ms)
                .ok_or("elapsed device milliseconds overflow u64")?,
        })
    }

    fn fields(self, builds: u64) -> Result<Map<String, Value>, &'static str> {
        let io = self.io;
        let data_ops = io
            .reads
            .checked_add(io.writes)
            .ok_or("data I/O count overflows u64")?;
        Ok([
            ("reads", Value::from(io.reads)),
            ("writes", Value::from(io.writes)),
            ("flushes", Value::from(io.flushes)),
            ("read_bytes", Value::from(io.read_bytes)),
            ("write_bytes", Value::from(io.write_bytes)),
            ("read_ms", Value::from(io.read_ms)),
            ("write_ms", Value::from(io.write_ms)),
            ("busy_ms", Value::from(io.busy_ms)),
            ("busy_overruns", Value::from(self.busy_overruns)),
            ("weighted_ms", Value::from(io.weighted_ms)),
            ("device_ms", Value::from(self.device_ms)),
            ("data_ops_per_build", ratio(data_ops, builds)),
            ("busy_fraction", ratio(io.busy_ms, self.device_ms)),
            ("mean_in_flight", ratio(io.weighted_ms, self.device_ms)),
            ("mean_read_ms", ratio(io.read_ms, io.reads)),
            ("mean_write_ms", ratio(io.write_ms, io.writes)),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect())
    }
}

fn ratio(numerator: u64, denominator: u64) -> Value {
    if denominator == 0 {
        Value::Null
    } else {
        Value::from(numerator as f64 / denominator as f64)
    }
}

#[derive(Clone, Copy, Default)]
struct Slot<'a> {
    device: Option<&'a str>,
    builds: u64,
    totals: Totals,
    between: Totals,
    last: Option<(u64, [u64; 17])>,
}

impl Slot<'_> {
    // Each volume has its own observation span. Do not extend a missing
    // owner with zeroes across the unobserved portion of the drill.
    fn advance(&mut self, window: &Window) -> Result<(), &'static str> {
        if let Some((end, counters)) = self.last {
            self.between = self.between.checked_add(Totals::interval(
                IoCounts::between(counters, window.before)?,
                window
                    .begin_ms
                    .checked_sub(end)
                    .ok_or("device intervals overlap")?,
            ))?;
        }
        self.last = Some((window.end_ms, window.after));
        Ok(())
    }
}

pub(super) fn report(windows: &[Window]) -> Result<Value, String> {
    let mut owners = Totals::default();
    let mut stable = Totals::default();
    let mut slots = [Slot::default(); 5];
    let mut phases = Vec::with_capacity(PHASES.len());

    for phase in PHASES {
        let mut phase_owners = Totals::default();
        let mut phase_stable = Totals::default();
        for window in windows.iter().filter(|window| window.phase == phase) {
            let context = |why| format!("{phase} slot {}: {why}", window.slot);
            let delta = Totals::interval(
                IoCounts::between(window.before, window.after).map_err(context)?,
                window
                    .end_ms
                    .checked_sub(window.begin_ms)
                    .ok_or_else(|| context("elapsed time regressed"))?,
            );
            let slot = slots
                .get_mut(usize::from(window.slot))
                .ok_or_else(|| context("unexpected device slot"))?;
            slot.advance(window).map_err(context)?;
            slot.device = Some(&window.device);
            slot.builds += 1;
            slot.totals = slot.totals.checked_add(delta).map_err(context)?;

            let role = if window.slot == 0 {
                &mut phase_stable
            } else {
                &mut phase_owners
            };
            *role = role.checked_add(delta).map_err(context)?;
        }

        stable = stable.checked_add(phase_stable)?;
        owners = owners.checked_add(phase_owners)?;
        // Multiple device windows contribute elapsed device time to one build.
        phases.push(json!({
            "phase": phase,
            "owners": phase_owners.fields(1)?,
            "stable": phase_stable.fields(1)?,
        }));
    }

    let between_stable = slots[0].between;
    let between_owners = slots[1..]
        .iter()
        .try_fold(Totals::default(), |sum, slot| sum.checked_add(slot.between))?;
    let slots = slots
        .into_iter()
        .enumerate()
        .map(|(index, slot)| {
            let mut fields = slot.totals.fields(slot.builds)?;
            let device = slot.device.ok_or("missing observed device slot")?;
            fields.insert(
                "between".into(),
                Value::Object(slot.between.fields(slot.builds)?),
            );
            fields.insert(
                "observed".into(),
                Value::Object(slot.totals.checked_add(slot.between)?.fields(slot.builds)?),
            );
            fields.insert("slot".to_owned(), Value::from(index as u64));
            fields.insert("device".to_owned(), Value::from(device));
            fields.insert("builds".to_owned(), Value::from(slot.builds));
            Ok::<_, &'static str>(Value::Object(fields))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let builds = PHASES.len() as u64;
    Ok(json!({
        "schema": "forge-build-io-v1",
        "successful_builds": builds,
        "owners": owners.fields(builds)?,
        "stable": stable.fields(builds)?,
        "between": {
            "owners": between_owners.fields(builds)?,
            "stable": between_stable.fields(builds)?,
        },
        "observed": {
            "owners": owners.checked_add(between_owners)?.fields(builds)?,
            "stable": stable.checked_add(between_stable)?.fields(builds)?,
        },
        "slots": slots,
        "phases": phases,
    }))
}
