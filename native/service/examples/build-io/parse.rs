//! Parse complete disposable-owner device windows. The caller reads at most
//! the input cap plus one byte and interprets counters after parsing.

use super::{PHASES, Window};

const MAX_BYTES: usize = 128 * 1024;
const COMPLETE: &str = "FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0";
const ORIGINAL: [usize; 5] = [0, 1, 2, 3, 4];
const SURVIVING: [usize; 4] = [0, 1, 3, 4];
const IN_FLIGHT: usize = 8;

#[derive(Clone, Copy)]
struct Sample<'a> {
    device: &'a str,
    ms: u64,
    counters: [u64; 17],
}

pub(super) fn parse(bytes: &[u8]) -> Result<Vec<Window>, String> {
    if bytes.len() > MAX_BYTES {
        return Err("build I/O evidence exceeds 128 KiB".into());
    }
    let bytes = bytes
        .strip_suffix(b"\n")
        .filter(|bytes| bytes.is_ascii())
        .ok_or("build I/O evidence needs ASCII and a final LF")?;
    let mut lines = std::str::from_utf8(bytes)
        .expect("ASCII is UTF-8")
        .split('\n')
        .enumerate();
    let mut latest = [None::<Sample>; ORIGINAL.len()];
    let mut latest_ms = 0;
    let mut boundary = |phase, edge, slots: &[usize]| {
        let mut samples = [None; ORIGINAL.len()];
        for _ in slots {
            let (line_number, line) = lines
                .next()
                .ok_or_else(|| format!("missing {phase} {edge} sample"))?;
            let bad = |why| format!("build I/O line {}: {why}", line_number + 1);
            let (slot, sample) = row(line, phase, edge).map_err(bad)?;
            if !slots.contains(&slot) || samples[slot].is_some() {
                return Err(bad("unexpected or duplicate slot"));
            }
            if sample.ms < latest_ms {
                return Err(bad("uptime regressed"));
            }
            if latest.iter().enumerate().any(|(other, prior)| {
                other != slot && prior.is_some_and(|p| p.device == sample.device)
            }) {
                return Err(bad("block device is shared by different slots"));
            }
            if let Some(prior) = latest[slot] {
                if prior.device != sample.device {
                    return Err(bad("slot block device changed"));
                }
                if prior
                    .counters
                    .iter()
                    .zip(sample.counters)
                    .enumerate()
                    .any(|(i, (&before, after))| i != IN_FLIGHT && after < before)
                {
                    return Err(bad("device counter regressed"));
                }
            }
            latest_ms = sample.ms;
            latest[slot] = Some(sample);
            samples[slot] = Some(sample);
        }
        Ok(samples)
    };

    let mut windows = Vec::with_capacity(2 * ORIGINAL.len() + (PHASES.len() - 2) * SURVIVING.len());
    for (i, phase) in PHASES.into_iter().enumerate() {
        let slots: &[usize] = if i < 2 { &ORIGINAL } else { &SURVIVING };
        let before = boundary(phase, "before", slots)?;
        let after = boundary(phase, "after", slots)?;
        for &slot in slots {
            // Unique membership and an exact row count guarantee both samples.
            let first = before[slot].expect("checked before slot roster");
            let last = after[slot].expect("checked after slot roster");
            if last.ms <= first.ms {
                return Err(format!(
                    "{phase} slot {slot}: window must have positive elapsed time"
                ));
            }
            windows.push(Window {
                phase,
                slot: slot as u8,
                device: first.device.to_owned(),
                begin_ms: first.ms,
                end_ms: last.ms,
                before: first.counters,
                after: last.counters,
            });
        }
    }
    if lines.next().map(|(_, line)| line) != Some(COMPLETE) || lines.next().is_some() {
        return Err("expected the exact terminal disposable-owner PASS receipt".into());
    }
    Ok(windows)
}

fn row<'a>(line: &'a str, phase: &str, edge: &str) -> Result<(usize, Sample<'a>), &'static str> {
    let mut fields = line.split(' ');
    if fields.next() != Some(phase) || fields.next() != Some(edge) {
        return Err("unexpected phase or boundary");
    }
    let slot = fields
        .next()
        .and_then(decimal)
        .filter(|&slot| slot < ORIGINAL.len() as u64)
        .ok_or("invalid slot")? as usize;
    let device = fields.next().ok_or("missing device")?;
    let (major, minor) = device.split_once(':').ok_or("invalid block device")?;
    if decimal(major).is_none() || decimal(minor).is_none() {
        return Err("invalid block device");
    }
    let ms = fields.next().and_then(uptime_ms).ok_or("invalid uptime")?;
    let mut counters = [0; 17];
    for counter in &mut counters {
        *counter = fields
            .next()
            .and_then(decimal)
            .ok_or("invalid or missing counter")?;
    }
    if fields.next().is_some() {
        return Err("unexpected trailing field");
    }
    Ok((
        slot,
        Sample {
            device,
            ms,
            counters,
        },
    ))
}

fn decimal(field: &str) -> Option<u64> {
    let bytes = field.as_bytes();
    if bytes.is_empty() || matches!(bytes, [b'0', _, ..]) || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    field.parse().ok()
}

fn uptime_ms(field: &str) -> Option<u64> {
    let (seconds, fraction) = field.split_once('.')?;
    let [tens, ones] = fraction.as_bytes() else {
        return None;
    };
    if !tens.is_ascii_digit() || !ones.is_ascii_digit() {
        return None;
    }
    let millis = u64::from((tens - b'0') * 10 + (ones - b'0')) * 10;
    decimal(seconds)?.checked_mul(1000)?.checked_add(millis)
}
