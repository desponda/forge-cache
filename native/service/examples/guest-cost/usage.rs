use super::{guest_evidence::valid_boot_id, number, require, text};
use serde_json::Value;

pub(super) fn boot_id(delta: &Value) -> std::io::Result<&str> {
    require(
        delta.as_object().is_some_and(|fields| fields.len() == 14)
            && delta["schema"] == "forge-guest-usage-delta-v1",
        "expected a complete guest-usage delta",
    )?;
    let boot = text(delta, "boot_id")?;
    require(valid_boot_id(boot), "invalid guest-usage boot ID")?;
    require(
        (1..=i32::MAX as u64).contains(&number(delta, "pid")?),
        "invalid guest-usage PID",
    )?;
    for key in [
        "start_ticks",
        "user_ticks",
        "system_ticks",
        "read_bytes",
        "write_bytes",
    ] {
        number(delta, key)?;
    }
    let before_hwm = number(delta, "before_hwm_kib")?;
    let after_hwm = number(delta, "after_hwm_kib")?;
    let before_rss = number(delta, "before_rss_kib")?;
    let after_rss = number(delta, "after_rss_kib")?;
    require(
        before_rss <= before_hwm
            && after_rss <= after_hwm
            && after_hwm <= i64::MAX as u64
            && after_hwm.checked_sub(before_hwm) == Some(number(delta, "hwm_growth_kib")?)
            && delta["rss_delta_kib"].as_i64() == Some(after_rss as i64 - before_rss as i64),
        "guest-usage memory counters disagree",
    )?;
    Ok(boot)
}
