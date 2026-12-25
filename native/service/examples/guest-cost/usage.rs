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
    let growth_matches = match after_hwm.checked_sub(before_hwm) {
        Some(growth) => delta["hwm_growth_kib"].as_u64() == Some(growth),
        None => delta.get("hwm_growth_kib") == Some(&Value::Null),
    };
    require(
        before_rss <= before_hwm
            && after_rss <= after_hwm
            && before_hwm <= i64::MAX as u64
            && after_hwm <= i64::MAX as u64
            && growth_matches
            && delta["rss_delta_kib"].as_i64() == Some(after_rss as i64 - before_rss as i64),
        "guest-usage memory counters disagree",
    )?;
    Ok(boot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn delta() -> Value {
        json!({
            "schema": "forge-guest-usage-delta-v1",
            "boot_id": "62f8cc50-75a7-49a0-8338-c68901a587d3",
            "pid": 612, "start_ticks": 7801, "user_ticks": 2, "system_ticks": 1,
            "read_bytes": 4096, "write_bytes": 8192,
            "before_hwm_kib": 16384, "after_hwm_kib": 8192, "hwm_growth_kib": null,
            "before_rss_kib": 8192, "after_rss_kib": 4096, "rss_delta_kib": -4096,
        })
    }

    #[test]
    fn requires_explicit_null_only_for_regressing_hwm() {
        let mut record = delta();
        assert_eq!(
            boot_id(&record).unwrap(),
            "62f8cc50-75a7-49a0-8338-c68901a587d3"
        );
        for value in [json!(0), json!(-8192), json!("unknown")] {
            record["hwm_growth_kib"] = value;
            assert!(boot_id(&record).is_err());
        }
        record.as_object_mut().unwrap().remove("hwm_growth_kib");
        record["extra"] = Value::Null;
        assert!(boot_id(&record).is_err());
        record.as_object_mut().unwrap().remove("extra");
        for (after, growth) in [(16384, 0), (16385, 1)] {
            record["after_hwm_kib"] = json!(after);
            record["hwm_growth_kib"] = Value::Null;
            assert!(boot_id(&record).is_err());
            record["hwm_growth_kib"] = json!(growth + 1);
            assert!(boot_id(&record).is_err());
            record["hwm_growth_kib"] = json!(growth);
            assert!(boot_id(&record).is_ok());
        }
    }

    #[test]
    fn regressing_hwm_does_not_relax_other_fields() {
        for (field, value) in [
            ("before_hwm_kib", json!(i64::MAX as u64 + 1)),
            ("rss_delta_kib", json!(4096)),
            ("user_ticks", json!(-1)),
            ("system_ticks", json!(-1)),
            ("read_bytes", json!(-1)),
            ("write_bytes", json!(-1)),
            ("pid", json!(0)),
            ("start_ticks", Value::Null),
            ("boot_id", json!("invalid")),
        ] {
            let mut record = delta();
            record[field] = value;
            assert!(boot_id(&record).is_err(), "{field}");
        }
        for (field, rss, difference) in [
            ("before_rss_kib", 16385, -12289),
            ("after_rss_kib", 8193, 1),
        ] {
            let mut record = delta();
            record[field] = json!(rss);
            record["rss_delta_kib"] = json!(difference);
            assert!(boot_id(&record).is_err(), "{field}");
        }
    }

    #[test]
    fn reports_unavailable_peak_without_losing_device_boot_binding() {
        let usage = delta();
        let mut device = json!({
            "guest": 1, "role": "router", "device": "vda",
            "boot_id": usage["boot_id"], "usage": usage,
            "disk": {
                "read_bytes": 512, "write_bytes": 1024, "flushes": 1,
                "logical_bytes": 0, "write_amplification": null,
            },
        });
        let report = crate::device_report(&crate::parse_device(&device).unwrap());
        assert_eq!(report["usage"], usage);
        assert_eq!(report["write_bytes"], 1024);
        device["boot_id"] = json!("92f8cc50-75a7-49a0-8338-c68901a587d3");
        assert!(crate::parse_device(&device).is_err());
    }
}
